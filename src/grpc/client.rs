//! Unary gRPC client.
//!
//! The server half of this module makes a service answer gRPC. This half
//! makes it call one, which is the shape a microservice is actually in: a
//! server to its callers and a client to everything behind it.
//!
//! Plaintext HTTP/2 only, which is what service-to-service inside a cluster
//! looks like. One connection is kept and multiplexed, because h2 is built
//! for that and a new handshake per call is the usual way a service ends up
//! slower than the HTTP/1.1 it replaced.

use std::sync::Arc;
use std::time::Duration;

use http::{HeaderMap, HeaderName, Request};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

use crate::deadline::{encode_timeout, parse_timeout};
use super::{code, decode_frame, encode_frame};
use crate::error::{Error, Result};

type Sender = hyper::client::conn::http2::SendRequest<Full<Bytes>>;

/// A gRPC call that reached the server and came back not-OK.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrpcStatus {
    pub code: u16,
    pub message: String,
}

impl std::fmt::Display for GrpcStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "grpc status {} ({})", self.code, self.message)
    }
}

impl From<GrpcStatus> for Error {
    fn from(s: GrpcStatus) -> Self {
        match s.code {
            code::NOT_FOUND => Error::NotFound(s.message),
            code::INVALID_ARGUMENT => Error::BadRequest(s.message),
            code::UNAVAILABLE => Error::ServiceUnavailable(s.message),
            // The callee gave up on the deadline this call carried. That is
            // the dependency being too slow, not this process breaking.
            code::DEADLINE_EXCEEDED => Error::ServiceUnavailable(s.message),
            code::RESOURCE_EXHAUSTED => Error::RateLimited(s.message),
            code::UNAUTHENTICATED => Error::Unauthorized(s.message),
            code::PERMISSION_DENIED => Error::Forbidden(s.message),
            _ => Error::InternalServerError(s.to_string()),
        }
    }
}

/// A client for one gRPC server.
///
/// Cheap to clone: clones share the connection.
#[derive(Clone)]
pub struct GrpcClient {
    authority: Arc<str>,
    timeout: Duration,
    conn: Arc<Mutex<Option<Sender>>>,
}

impl GrpcClient {
    /// `authority` is `host:port`. An `http://` prefix is accepted and
    /// dropped; `https://` is not, because nothing here speaks TLS.
    pub fn new(authority: impl AsRef<str>) -> Result<Self> {
        let raw = authority.as_ref().trim();
        let stripped = raw.strip_prefix("http://").unwrap_or(raw);
        if stripped.starts_with("https://") {
            return Err(Error::InternalServerError(
                "grpc client: https is not supported, give a host:port".into(),
            ));
        }
        let authority = stripped.trim_end_matches('/');
        if authority.is_empty() {
            return Err(Error::InternalServerError(
                "grpc client: empty authority".into(),
            ));
        }
        Ok(Self {
            authority: Arc::from(authority),
            // A call with no deadline is a call that can hang a request
            // thread until the socket notices, which can be minutes.
            timeout: Duration::from_secs(10),
            conn: Arc::new(Mutex::new(None)),
        })
    }

    /// How long one call may take, handshake included. Ten seconds unless
    /// told otherwise.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn authority(&self) -> &str {
        &self.authority
    }

    async fn sender(&self) -> Result<Sender> {
        let mut guard = self.conn.lock().await;
        if let Some(sender) = guard.as_ref() {
            if !sender.is_closed() {
                return Ok(sender.clone());
            }
        }

        let stream = TcpStream::connect(&*self.authority).await.map_err(|e| {
            Error::ServiceUnavailable(format!("grpc client: connect {}: {e}", self.authority))
        })?;
        let _ = stream.set_nodelay(true);

        let (sender, conn) = hyper::client::conn::http2::handshake(
            TokioExecutor::new(),
            TokioIo::new(stream),
        )
        .await
        .map_err(|e| {
            Error::ServiceUnavailable(format!("grpc client: handshake {}: {e}", self.authority))
        })?;

        let authority = self.authority.clone();
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                log::debug!("grpc connection to {authority} ended: {e}");
            }
        });

        *guard = Some(sender.clone());
        Ok(sender)
    }

    /// One unary call. `path` is `/package.Service/Method`.
    pub async fn unary<Req, Res>(&self, path: &str, msg: &Req) -> Result<Res>
    where
        Req: prost::Message,
        Res: prost::Message + Default,
    {
        self.unary_with(path, msg, &HeaderMap::new()).await
    }

    /// The same call, with metadata. This is how a request id crosses a hop:
    /// put `x-request-id` in here and the next service logs the same one.
    ///
    /// A `grpc-timeout` in the metadata is a deadline inherited from
    /// whoever is waiting on this service, which is what
    /// `GrpcContext::outgoing` puts there. The call takes the shorter of
    /// that and this client's own, so a deadline only ever tightens as it
    /// travels and no hop can extend one set in front of it.
    pub async fn unary_with<Req, Res>(
        &self,
        path: &str,
        msg: &Req,
        metadata: &HeaderMap,
    ) -> Result<Res>
    where
        Req: prost::Message,
        Res: prost::Message + Default,
    {
        let deadline = self.effective_timeout(metadata);
        let call = self.call_inner::<Req, Res>(path, msg, metadata, deadline);
        match tokio::time::timeout(deadline, call).await {
            Ok(result) => result,
            Err(_) => Err(Error::ServiceUnavailable(format!(
                "grpc client: {} {} timed out after {:?}",
                self.authority, path, deadline
            ))),
        }
    }

    /// Ask `grpc.health.v1.Health/Check` about a service. An empty name
    /// asks about the process.
    pub async fn health_check(&self, service: &str) -> Result<super::health::ServingStatus> {
        let reply: super::health::HealthCheckResponse = self
            .unary(
                super::health::CHECK,
                &super::health::HealthCheckRequest {
                    service: service.to_string(),
                },
            )
            .await?;
        Ok(super::health::ServingStatus::try_from(reply.status)
            .unwrap_or(super::health::ServingStatus::Unknown))
    }

    /// This client's deadline, or the caller's, whichever runs out first.
    fn effective_timeout(&self, metadata: &HeaderMap) -> Duration {
        metadata
            .get("grpc-timeout")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_timeout)
            .map_or(self.timeout, |inherited| inherited.min(self.timeout))
    }

    async fn call_inner<Req, Res>(
        &self,
        path: &str,
        msg: &Req,
        metadata: &HeaderMap,
        deadline: Duration,
    ) -> Result<Res>
    where
        Req: prost::Message,
        Res: prost::Message + Default,
    {
        if !path.starts_with('/') {
            return Err(Error::BadRequest(format!(
                "grpc client: path {path:?} must start with /"
            )));
        }

        let body = encode_frame(msg);
        let uri = format!("http://{}{}", self.authority, path);

        let mut builder = Request::builder()
            .method(http::Method::POST)
            .uri(&uri)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .header("grpc-accept-encoding", "identity")
            // The callee gets the deadline, not just this process. Without
            // it a timeout here leaves the work behind it running.
            .header("grpc-timeout", encode_timeout(deadline));

        if let Some(headers) = builder.headers_mut() {
            for (name, value) in metadata {
                // The caller does not get to rewrite the framing headers.
                if is_reserved(name) {
                    continue;
                }
                headers.append(name.clone(), value.clone());
            }
        }

        let request = builder
            .body(Full::new(body))
            .map_err(|e| Error::BadRequest(format!("grpc client: bad request: {e}")))?;

        let mut sender = self.sender().await?;
        sender.ready().await.map_err(|e| {
            Error::ServiceUnavailable(format!("grpc client: {} not ready: {e}", self.authority))
        })?;

        let response = sender.send_request(request).await.map_err(|e| {
            Error::ServiceUnavailable(format!("grpc client: {} {path}: {e}", self.authority))
        })?;

        let (parts, body) = response.into_parts();

        // A gRPC server answers 200 and puts the outcome in the trailers.
        // Anything else is a proxy or a wrong path, not a gRPC reply.
        if parts.status != http::StatusCode::OK {
            return Err(Error::ServiceUnavailable(format!(
                "grpc client: {} {path} answered HTTP {}",
                self.authority, parts.status
            )));
        }

        // grpc-status in the headers is a trailers-only reply: the whole
        // call failed before the handler ran.
        if let Some(status) = read_status(&parts.headers) {
            if status.code != code::OK {
                return Err(status.into());
            }
        }

        let collected = body
            .collect()
            .await
            .map_err(|e| Error::ServiceUnavailable(format!("grpc client: body: {e}")))?;
        let trailers = collected.trailers().cloned();
        let bytes = collected.to_bytes();

        if let Some(trailers) = trailers {
            if let Some(status) = read_status(&trailers) {
                if status.code != code::OK {
                    return Err(status.into());
                }
            }
        }

        if bytes.is_empty() {
            return Err(Error::InternalServerError(format!(
                "grpc client: {} {path} returned no message and no status",
                self.authority
            )));
        }

        decode_frame::<Res>(&bytes)
    }
}

fn is_reserved(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "content-type" | "te" | "grpc-encoding" | "grpc-accept-encoding" | "grpc-timeout"
    )
}

fn read_status(headers: &HeaderMap) -> Option<GrpcStatus> {
    let code = headers
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u16>().ok())?;
    let message = headers
        .get("grpc-message")
        .and_then(|v| v.to_str().ok())
        .map(percent_unescape)
        .unwrap_or_default();
    Some(GrpcStatus { code, message })
}

fn percent_unescape(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok();
            if let Some(byte) = hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderValue;

    #[test]
    fn authority_accepts_an_http_prefix_and_refuses_https() {
        assert_eq!(GrpcClient::new("http://a:1").unwrap().authority(), "a:1");
        assert_eq!(GrpcClient::new(" b:2 ").unwrap().authority(), "b:2");
        assert!(GrpcClient::new("https://c:3").is_err());
        assert!(GrpcClient::new("").is_err());
    }

    #[test]
    fn status_round_trips_through_percent_escaping() {
        let mut headers = HeaderMap::new();
        headers.insert("grpc-status", HeaderValue::from_static("5"));
        headers.insert("grpc-message", HeaderValue::from_static("no%20such%0Athing"));
        let status = read_status(&headers).unwrap();
        assert_eq!(status.code, 5);
        assert_eq!(status.message, "no such\nthing");
        assert!(matches!(Error::from(status), Error::NotFound(_)));
    }

    #[tokio::test]
    async fn a_dead_server_is_unavailable_not_a_hang() {
        #[derive(Clone, PartialEq, prost::Message)]
        struct Ping {
            #[prost(int32, tag = "1")]
            n: i32,
        }
        // Port 1 is never listening and connect fails immediately.
        let client = GrpcClient::new("127.0.0.1:1")
            .unwrap()
            .timeout(Duration::from_millis(500));
        let err = client
            .unary::<Ping, Ping>("/x.Y/Z", &Ping { n: 1 })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ServiceUnavailable(_)), "{err:?}");
    }

    #[test]
    fn metadata_cannot_rewrite_the_framing_headers() {
        assert!(is_reserved(&HeaderName::from_static("content-type")));
        assert!(is_reserved(&HeaderName::from_static("te")));
        assert!(!is_reserved(&HeaderName::from_static("x-request-id")));
    }
}
