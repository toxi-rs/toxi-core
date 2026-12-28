//! gRPC over Toxi's HTTP/2.
//!
//! gRPC is HTTP/2 POST with a length-prefixed protobuf body and the call
//! status carried in trailers. Toxi already serves h2c and h2-over-TLS, so
//! this module only adds the framing and the trailer half.
//!
//! ```rust
//! use toxi_core::{Result, Router, grpc};
//!
//! #[derive(Clone, PartialEq, prost::Message)]
//! struct SumRequest {
//!     #[prost(uint64, tag = "1")]
//!     a: u64,
//!     #[prost(uint64, tag = "2")]
//!     b: u64,
//! }
//!
//! #[derive(Clone, PartialEq, prost::Message)]
//! struct SumReply {
//!     #[prost(uint64, tag = "1")]
//!     result: u64,
//! }
//!
//! let mut router = Router::new();
//! router.post(
//!     "/benchmark.BenchmarkService/GetSum",
//!     grpc::unary(|r: SumRequest| async move {
//!         Result::Ok(SumReply { result: r.a + r.b })
//!     }),
//! );
//! ```
//!
//! The listener has to speak h2, so that is `HttpVersion::Auto` on a
//! `Server` or a `SecureServer`.
//!
//! [`unary`] is one message each way. [`server_stream`], [`client_stream`]
//! and [`bidi_stream`] are the other three shapes, [`GrpcClient`] is the
//! calling half of all of them, and [`ServerReflection`] is what lets a
//! client find the method set without being handed the `.proto`.
//!
//! The crate's full gRPC reference is `docs/grpc.md`: the status mappings
//! both ways, the three different deadline outcomes, reflection and
//! health.

use bytes::{Bytes, BytesMut, BufMut};
use http::{HeaderMap, HeaderValue};
use http_body_util::{BodyExt, StreamBody};

use crate::error::{Error, Result};
use crate::types::{Body, ToxiRequest, ToxiResponse};

mod client;
mod context;
mod frames;
pub mod health;
pub mod reflection;
mod stream;

pub use client::{GrpcClient, GrpcSink, GrpcStatus};
pub use context::{GrpcContext, PROPAGATED};
pub use frames::GrpcStream;
pub use reflection::ServerReflection;
pub use stream::{bidi_stream, client_stream, server_stream};
pub use crate::deadline::{encode_timeout, parse_timeout};

/// gRPC status codes, the ones a server actually returns.
pub mod code {
    pub const OK: u16 = 0;
    pub const CANCELLED: u16 = 1;
    pub const INVALID_ARGUMENT: u16 = 3;
    pub const DEADLINE_EXCEEDED: u16 = 4;
    pub const NOT_FOUND: u16 = 5;
    pub const PERMISSION_DENIED: u16 = 7;
    pub const RESOURCE_EXHAUSTED: u16 = 8;
    pub const UNIMPLEMENTED: u16 = 12;
    pub const INTERNAL: u16 = 13;
    pub const UNAVAILABLE: u16 = 14;
    pub const UNAUTHENTICATED: u16 = 16;
}

pub(crate) const CONTENT_TYPE: HeaderValue = HeaderValue::from_static("application/grpc");

/// Max length a single length-prefixed message may declare. gRPC's own
/// default receive limit.
pub const MAX_MESSAGE: usize = 4 * 1024 * 1024;

/// Pull one length-prefixed message out of a unary request body.
///
/// Wire format is a 1-byte compression flag, a 4-byte big-endian length and
/// then the protobuf. A set compression flag is refused: nothing here
/// negotiates an encoding, so honouring it would mean handing the decoder
/// compressed bytes.
pub async fn decode<T: prost::Message + Default>(req: ToxiRequest) -> Result<T> {
    let body = req.into_body();
    let buf = body
        .collect()
        .await
        .map_err(|e| Error::BadRequest(format!("grpc: body: {e}")))?
        .to_bytes();

    decode_frame(&buf)
}

/// The framing half of [`decode`], split out so it can be tested without a
/// live body.
pub fn decode_frame<T: prost::Message + Default>(buf: &[u8]) -> Result<T> {
    if buf.len() < 5 {
        return Err(Error::BadRequest(format!(
            "grpc: frame is {} bytes, needs at least 5",
            buf.len()
        )));
    }
    if buf[0] != 0 {
        return Err(Error::BadRequest(
            "grpc: compressed frame, no encoding negotiated".into(),
        ));
    }

    let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
    if len > MAX_MESSAGE {
        return Err(Error::BadRequest(format!("grpc: message of {len} bytes over limit")));
    }
    let msg = &buf[5..];
    if msg.len() < len {
        return Err(Error::BadRequest(format!(
            "grpc: declared {len} bytes, got {}",
            msg.len()
        )));
    }

    T::decode(&msg[..len]).map_err(|e| Error::BadRequest(format!("grpc: decode: {e}")))
}

/// Length-prefix an encoded message.
pub fn encode_frame<T: prost::Message>(msg: &T) -> Bytes {
    let len = msg.encoded_len();
    let mut buf = BytesMut::with_capacity(len + 5);
    buf.put_u8(0);
    buf.put_u32(len as u32);
    // encode cannot fail into a BytesMut with the capacity reserved
    msg.encode(&mut buf).expect("grpc: encode into reserved buffer");
    buf.freeze()
}

/// A successful unary reply: one message, then `grpc-status: 0` in trailers.
pub fn reply<T: prost::Message>(msg: &T) -> ToxiResponse {
    frame_response(encode_frame(msg), code::OK, None)
}

/// A call that failed. gRPC puts the status in trailers even when there is
/// no message, so this still answers HTTP 200.
pub fn status(code: u16, message: &str) -> ToxiResponse {
    frame_response(Bytes::new(), code, Some(message))
}

fn frame_response(payload: Bytes, code: u16, message: Option<&str>) -> ToxiResponse {
    let frames = futures_util::stream::iter(vec![
        Ok::<_, hyper::Error>(http_body::Frame::data(payload)),
        Ok(http_body::Frame::trailers(trailers(code, message))),
    ]);
    response_with_body(Body::new(StreamBody::new(frames)))
}

/// The response head every gRPC reply shares, around whatever body.
pub(crate) fn response_with_body(body: Body) -> ToxiResponse {
    let res = http::Response::builder()
        .status(http::StatusCode::OK)
        .header(http::header::CONTENT_TYPE, CONTENT_TYPE)
        .header("grpc-encoding", "identity")
        .header("grpc-accept-encoding", "identity")
        .body(body)
        .expect("grpc: static response parts are valid");

    ToxiResponse::new(res)
}

/// The trailers that carry a call's outcome.
pub(crate) fn trailers(code: u16, message: Option<&str>) -> HeaderMap {
    let mut trailers = HeaderMap::new();
    trailers.insert(
        "grpc-status",
        HeaderValue::from_str(&code.to_string()).unwrap_or(HeaderValue::from_static("13")),
    );
    if let Some(m) = message {
        if let Ok(v) = HeaderValue::from_str(&percent_escape(m)) {
            trailers.insert("grpc-message", v);
        }
    }
    trailers
}

// grpc-message is percent-encoded ASCII on the wire. Anything outside the
// printable range, and the percent itself, has to go.
fn percent_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b >= 0x20 && b <= 0x7e && b != b'%' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Turn an async `fn(Req) -> Result<Res>` into something `router.post` takes.
///
/// The handler only ever sees decoded messages. Framing, trailers and the
/// `content-type` check stay here.
pub fn unary<Req, Res, F, Fut>(f: F) -> impl Fn(ToxiRequest) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ToxiResponse>> + Send>>
    + Clone
    + Send
    + Sync
    + 'static
where
    Req: prost::Message + Default + 'static,
    Res: prost::Message + 'static,
    F: Fn(Req) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Res>> + Send + 'static,
{
    unary_ctx(move |_ctx, msg| f(msg))
}

/// The same, for a handler that has to call something itself.
///
/// The [`GrpcContext`] carries the metadata the call arrived with and what
/// is left of the caller's deadline. `ctx.outgoing()` is the metadata for
/// the next hop, deadline included, so a timeout at the edge reaches the
/// service three hops in instead of leaving it working on an answer nobody
/// is waiting for.
///
/// ```rust
/// use std::sync::Arc;
/// use toxi_core::grpc::{self, GrpcClient, GrpcContext};
/// use toxi_core::{Result, Router};
///
/// # const GET_ORDER: &str = "/shop.Orders/GetOrder";
/// # const GET_ITEM: &str = "/shop.Catalog/GetItem";
/// #[derive(Clone, PartialEq, prost::Message)]
/// struct OrderRequest {
///     #[prost(string, tag = "1")]
///     sku: String,
/// }
///
/// #[derive(Clone, PartialEq, prost::Message)]
/// struct Item {
///     #[prost(string, tag = "1")]
///     sku: String,
/// }
///
/// #[derive(Clone, PartialEq, prost::Message)]
/// struct Order {
///     #[prost(message, optional, tag = "1")]
///     item: Option<Item>,
/// }
///
/// # fn example(catalog: Arc<GrpcClient>, router: &mut Router) {
/// router.post(GET_ORDER, grpc::unary_ctx(move |ctx: GrpcContext, req: OrderRequest| {
///     let catalog = catalog.clone();
///     async move {
///         let item: Item = catalog.unary_with(GET_ITEM, &req, &ctx.outgoing()).await?;
///         Result::Ok(Order { item: Some(item) })
///     }
/// }));
/// # }
/// ```
pub fn unary_ctx<Req, Res, F, Fut>(f: F) -> impl Fn(ToxiRequest) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ToxiResponse>> + Send>>
    + Clone
    + Send
    + Sync
    + 'static
where
    Req: prost::Message + Default + 'static,
    Res: prost::Message + 'static,
    F: Fn(GrpcContext, Req) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Res>> + Send + 'static,
{
    move |req: ToxiRequest| {
        let f = f.clone();
        Box::pin(async move {
            if !is_grpc(&req) {
                // what a browser gets when it GETs a gRPC path
                return Ok(unsupported_media_type());
            }
            let ctx = GrpcContext::from_headers(req.headers());
            let deadline = ctx.deadline();

            let work = async move {
                match decode::<Req>(req).await {
                    Ok(msg) => match f(ctx, msg).await {
                        Ok(out) => reply(&out),
                        Err(e) => status_for(&e),
                    },
                    Err(e) => status(code::INVALID_ARGUMENT, &e.to_string()),
                }
            };

            // The caller's deadline bounds the handler, so work stops when
            // the caller stops waiting rather than running on unwatched.
            match deadline {
                Some(at) => match tokio::time::timeout_at(at.into(), work).await {
                    Ok(res) => Ok(res),
                    Err(_) => Ok(status(code::DEADLINE_EXCEEDED, "deadline exceeded")),
                },
                None => Ok(work.await),
            }
        })
    }
}

/// A handler error as a gRPC status.
///
/// The code comes from the error. The message does not, unless the error is
/// one the caller caused: an internal failure's text is for the log, and a
/// caller who gets it back learns about the inside of the process.
fn status_for(e: &Error) -> ToxiResponse {
    let (code, message) = error_status(e);
    status(code, &message)
}

/// The status a handler error becomes.
pub(crate) fn error_status(e: &Error) -> (u16, String) {
    match e {
        Error::NotFound(m) => (code::NOT_FOUND, m.clone()),
        Error::BadRequest(m) => (code::INVALID_ARGUMENT, m.clone()),
        Error::ServiceUnavailable(m) => (code::UNAVAILABLE, m.clone()),
        Error::Unauthorized(_) => (code::UNAUTHENTICATED, "unauthenticated".into()),
        Error::Forbidden(_) => (code::PERMISSION_DENIED, "permission denied".into()),
        other => {
            log::error!("grpc handler failed: {other}");
            (code::INTERNAL, "internal error".into())
        }
    }
}

pub(crate) fn is_grpc(req: &ToxiRequest) -> bool {
    req.headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.starts_with("application/grpc"))
        .unwrap_or(false)
}

pub(crate) fn unsupported_media_type() -> ToxiResponse {
    let res = http::Response::builder()
        .status(http::StatusCode::UNSUPPORTED_MEDIA_TYPE)
        .body(Body::empty())
        .expect("static parts are valid");
    ToxiResponse::new(res)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    struct Sum {
        #[prost(int32, tag = "1")]
        a: i32,
        #[prost(int32, tag = "2")]
        b: i32,
    }

    #[test]
    fn roundtrip() {
        let framed = encode_frame(&Sum { a: 7, b: 9 });
        assert_eq!(framed[0], 0);
        let back: Sum = decode_frame(&framed).unwrap();
        assert_eq!(back, Sum { a: 7, b: 9 });
    }

    #[test]
    fn rejects_compressed_and_short() {
        let mut framed = encode_frame(&Sum { a: 1, b: 2 }).to_vec();
        framed[0] = 1;
        assert!(decode_frame::<Sum>(&framed).is_err());
        assert!(decode_frame::<Sum>(&[0, 0, 0]).is_err());
    }

    #[test]
    fn rejects_short_payload() {
        // declares 40 bytes, carries 4
        let buf = [0u8, 0, 0, 0, 40, 8, 1, 16, 2];
        assert!(decode_frame::<Sum>(&buf).is_err());
    }

    #[tokio::test]
    async fn a_handler_error_keeps_its_code_and_loses_its_guts() {
        use http_body_util::BodyExt;

        let not_found = status_for(&Error::NotFound("widget 7".into()));
        let trailers = not_found
            .into_inner()
            .into_body()
            .collect()
            .await
            .unwrap()
            .trailers()
            .cloned()
            .unwrap();
        assert_eq!(trailers.get("grpc-status").unwrap(), "5");
        assert_eq!(trailers.get("grpc-message").unwrap(), "widget 7");

        // An internal failure says nothing about the inside of the process.
        let boom = status_for(&Error::InternalServerError(
            "pool timed out connecting to postgres://user:pw@db:5432".into(),
        ));
        let trailers = boom
            .into_inner()
            .into_body()
            .collect()
            .await
            .unwrap()
            .trailers()
            .cloned()
            .unwrap();
        assert_eq!(trailers.get("grpc-status").unwrap(), "13");
        assert_eq!(trailers.get("grpc-message").unwrap(), "internal error");
    }

    #[tokio::test]
    async fn a_handler_is_cut_off_at_the_caller_s_deadline() {
        use http_body_util::BodyExt;

        let handler = unary_ctx(|_ctx: GrpcContext, _req: Sum| async move {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            Result::Ok(Sum { a: 1, b: 2 })
        });

        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("/x.Y/Z")
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("grpc-timeout", "80m")
            .body(Body::Full(Some(encode_frame(&Sum { a: 1, b: 2 }))))
            .unwrap();

        let started = std::time::Instant::now();
        let res = handler(req).await.unwrap();
        let trailers = res
            .into_inner()
            .into_body()
            .collect()
            .await
            .unwrap()
            .trailers()
            .cloned()
            .unwrap();

        assert_eq!(
            trailers.get("grpc-status").unwrap(),
            code::DEADLINE_EXCEEDED.to_string().as_str()
        );
        assert!(
            started.elapsed() < std::time::Duration::from_millis(800),
            "the handler ran for {:?} past a 80ms deadline",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn a_handler_with_no_deadline_on_the_call_runs_to_completion() {
        use http_body_util::BodyExt;

        let handler = unary_ctx(|ctx: GrpcContext, req: Sum| async move {
            assert!(ctx.deadline().is_none());
            Result::Ok(Sum {
                a: req.a + req.b,
                b: 0,
            })
        });

        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("/x.Y/Z")
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .body(Body::Full(Some(encode_frame(&Sum { a: 7, b: 9 }))))
            .unwrap();

        let collected = handler(req)
            .await
            .unwrap()
            .into_inner()
            .into_body()
            .collect()
            .await
            .unwrap();
        assert_eq!(collected.trailers().unwrap().get("grpc-status").unwrap(), "0");
        let out: Sum = decode_frame(&collected.to_bytes()).unwrap();
        assert_eq!(out.a, 16);
    }

    #[test]
    fn escapes_message() {
        assert_eq!(percent_escape("a b"), "a b");
        assert_eq!(percent_escape("a\nb"), "a%0Ab");
        assert_eq!(percent_escape("100%"), "100%25");
    }
}
