//! Streaming gRPC handlers.
//!
//! Unary is one message each way. The other three shapes are the same wire
//! format with more than one message on one side or the other, and the
//! status still arrives last, in the trailers.
//!
//! ```rust
//! use toxi_core::grpc::{self, GrpcContext};
//! use toxi_core::{Result, Router};
//!
//! #[derive(Clone, PartialEq, prost::Message)]
//! struct Watch {
//!     #[prost(string, tag = "1")]
//!     sku: String,
//! }
//!
//! #[derive(Clone, PartialEq, prost::Message)]
//! struct Price {
//!     #[prost(uint32, tag = "1")]
//!     cents: u32,
//! }
//!
//! fn prices(_sku: &str) -> impl Iterator<Item = Price> {
//!     (0..3).map(|cents| Price { cents })
//! }
//!
//! let mut router = Router::new();
//! router.post("/shop.Catalog/Watch", grpc::server_stream(|_ctx: GrpcContext, req: Watch| {
//!     futures_util::stream::iter(prices(&req.sku).map(Result::Ok))
//! }));
//! ```

use std::pin::Pin;
use std::time::Instant;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http_body::Frame;
use http_body_util::StreamBody;

use super::frames::{message_stream, GrpcStream};
use super::{
    code, decode, encode_frame, error_status, is_grpc, reply, response_with_body, status,
    status_for, trailers, unsupported_media_type, GrpcContext,
};
use crate::error::Result;
use crate::types::{Body, ToxiRequest, ToxiResponse};

/// One request message, many replies.
pub fn server_stream<Req, Res, F, S>(
    f: F,
) -> impl Fn(ToxiRequest) -> Pin<Box<dyn std::future::Future<Output = Result<ToxiResponse>> + Send>>
       + Clone
       + Send
       + Sync
       + 'static
where
    Req: prost::Message + Default + 'static,
    Res: prost::Message + 'static,
    F: Fn(GrpcContext, Req) -> S + Clone + Send + Sync + 'static,
    S: Stream<Item = Result<Res>> + Send + 'static,
{
    move |req: ToxiRequest| {
        let f = f.clone();
        Box::pin(async move {
            if !is_grpc(&req) {
                return Ok(unsupported_media_type());
            }
            let ctx = GrpcContext::from_headers(req.headers());
            let deadline = ctx.deadline();
            let msg = match decode::<Req>(req).await {
                Ok(msg) => msg,
                Err(e) => return Ok(status(code::INVALID_ARGUMENT, &e.to_string())),
            };
            Ok(response_with_body(frames_body(reply_frames(
                f(ctx, msg),
                deadline,
            ))))
        })
    }
}

/// Many request messages, one reply.
pub fn client_stream<Req, Res, F, Fut>(
    f: F,
) -> impl Fn(ToxiRequest) -> Pin<Box<dyn std::future::Future<Output = Result<ToxiResponse>> + Send>>
       + Clone
       + Send
       + Sync
       + 'static
where
    Req: prost::Message + Default + Send + 'static,
    Res: prost::Message + 'static,
    F: Fn(GrpcContext, GrpcStream<Req>) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Res>> + Send + 'static,
{
    move |req: ToxiRequest| {
        let f = f.clone();
        Box::pin(async move {
            if !is_grpc(&req) {
                return Ok(unsupported_media_type());
            }
            let ctx = GrpcContext::from_headers(req.headers());
            let deadline = ctx.deadline();
            let requests = GrpcStream::new(message_stream::<Req, _>(req.into_body(), false));

            let work = async move {
                match f(ctx, requests).await {
                    Ok(out) => reply(&out),
                    Err(e) => status_for(&e),
                }
            };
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

/// Many each way, neither side waiting for the other to finish.
pub fn bidi_stream<Req, Res, F, S>(
    f: F,
) -> impl Fn(ToxiRequest) -> Pin<Box<dyn std::future::Future<Output = Result<ToxiResponse>> + Send>>
       + Clone
       + Send
       + Sync
       + 'static
where
    Req: prost::Message + Default + Send + 'static,
    Res: prost::Message + 'static,
    F: Fn(GrpcContext, GrpcStream<Req>) -> S + Clone + Send + Sync + 'static,
    S: Stream<Item = Result<Res>> + Send + 'static,
{
    move |req: ToxiRequest| {
        let f = f.clone();
        Box::pin(async move {
            if !is_grpc(&req) {
                return Ok(unsupported_media_type());
            }
            let ctx = GrpcContext::from_headers(req.headers());
            let deadline = ctx.deadline();
            let requests = GrpcStream::new(message_stream::<Req, _>(req.into_body(), false));
            Ok(response_with_body(frames_body(reply_frames(
                f(ctx, requests),
                deadline,
            ))))
        })
    }
}

/// Replies, then the trailers that say how the call ended.
fn reply_frames<Res, S>(stream: S, deadline: Option<Instant>) -> impl Stream<Item = Frame<Bytes>> + Send
where
    Res: prost::Message,
    S: Stream<Item = Result<Res>> + Send + 'static,
{
    enum Step<S> {
        Items(Pin<Box<S>>),
        Done,
    }

    futures_util::stream::unfold(Step::Items(Box::pin(stream)), move |step| async move {
        let Step::Items(mut stream) = step else {
            return None;
        };

        let next = match deadline {
            Some(at) => match tokio::time::timeout_at(at.into(), stream.next()).await {
                Ok(next) => next,
                Err(_) => {
                    let t = trailers(code::DEADLINE_EXCEEDED, Some("deadline exceeded"));
                    return Some((Frame::trailers(t), Step::Done));
                }
            },
            None => stream.next().await,
        };

        match next {
            Some(Ok(msg)) => Some((Frame::data(encode_frame(&msg)), Step::Items(stream))),
            // A stream that fails halfway has already sent messages, so the
            // failure can only be said in the trailers.
            Some(Err(e)) => {
                let (code, message) = error_status(&e);
                Some((Frame::trailers(trailers(code, Some(&message))), Step::Done))
            }
            None => Some((Frame::trailers(trailers(code::OK, None)), Step::Done)),
        }
    })
}

/// A response body fed by a stream of frames.
///
/// The frames go through a bounded channel rather than straight into the
/// body, because `Body` asks for `Sync` and a handler's stream usually is
/// not. The bound is what keeps a producer from running ahead of a reader.
pub(crate) fn frames_body<S>(frames: S) -> Body
where
    S: Stream<Item = Frame<Bytes>> + Send + 'static,
{
    type Chunk = std::result::Result<Frame<Bytes>, crate::types::BodyError>;
    let (tx, rx) = tokio::sync::mpsc::channel::<Chunk>(8);

    tokio::spawn(async move {
        futures_util::pin_mut!(frames);
        while let Some(frame) = frames.next().await {
            if tx.send(Ok(frame)).await.is_err() {
                break;
            }
        }
    });

    let out = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (chunk, rx))
    });
    Body::new(StreamBody::new(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc::decode_frame;
    use http_body_util::BodyExt;

    #[derive(Clone, PartialEq, prost::Message)]
    struct N {
        #[prost(int32, tag = "1")]
        n: i32,
    }

    fn request(body: Bytes) -> ToxiRequest {
        http::Request::builder()
            .method(http::Method::POST)
            .uri("/x.Y/Z")
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .body(Body::Full(Some(body)))
            .unwrap()
    }

    #[tokio::test]
    async fn a_server_stream_sends_every_message_then_an_ok_status() {
        let handler = server_stream(|_ctx, req: N| {
            futures_util::stream::iter((0..req.n).map(|i| Ok(N { n: i })))
        });

        let collected = handler(request(encode_frame(&N { n: 5 })))
            .await
            .unwrap()
            .into_inner()
            .into_body()
            .collect()
            .await
            .unwrap();
        let trailers = collected.trailers().cloned().unwrap();
        assert_eq!(trailers.get("grpc-status").unwrap(), "0");

        let mut dec = super::super::frames::FrameDecoder::new();
        dec.push(collected.to_bytes());
        let mut seen = Vec::new();
        while let Some(msg) = dec.next::<N>().unwrap() {
            seen.push(msg.n);
        }
        assert_eq!(seen, vec![0, 1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn a_stream_that_fails_halfway_says_so_in_the_trailers() {
        let handler = server_stream(|_ctx, _req: N| {
            futures_util::stream::iter(vec![
                Ok(N { n: 1 }),
                Err(crate::error::Error::NotFound("gone".into())),
            ])
        });

        let collected = handler(request(encode_frame(&N { n: 1 })))
            .await
            .unwrap()
            .into_inner()
            .into_body()
            .collect()
            .await
            .unwrap();
        let trailers = collected.trailers().cloned().unwrap();
        assert_eq!(trailers.get("grpc-status").unwrap(), "5");
        // the message that did go out is still there, ahead of the failure
        let first: N = decode_frame(&collected.to_bytes()).unwrap();
        assert_eq!(first.n, 1);
    }

    #[tokio::test]
    async fn a_client_stream_sees_every_message_the_caller_sent() {
        let handler = client_stream(|_ctx, mut reqs: GrpcStream<N>| async move {
            let mut total = 0;
            while let Some(msg) = reqs.next().await {
                total += msg?.n;
            }
            Result::Ok(N { n: total })
        });

        let mut body = bytes::BytesMut::new();
        for n in 1..=4 {
            body.extend_from_slice(&encode_frame(&N { n }));
        }

        let collected = handler(request(body.freeze()))
            .await
            .unwrap()
            .into_inner()
            .into_body()
            .collect()
            .await
            .unwrap();
        assert_eq!(collected.trailers().unwrap().get("grpc-status").unwrap(), "0");
        let out: N = decode_frame(&collected.to_bytes()).unwrap();
        assert_eq!(out.n, 10);
    }
}
