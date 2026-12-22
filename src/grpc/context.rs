//! What a gRPC handler knows about the call it is serving.
//!
//! A unary handler normally sees only its decoded message, which is fine
//! until it has to call something itself. Then it needs two things: who is
//! asking, and how long is left. [`GrpcContext`] carries both, and
//! [`GrpcContext::outgoing`] turns them into the metadata for the next hop,
//! so a deadline set at the edge still means something three services in.

use std::time::{Duration, Instant};

use http::{HeaderMap, HeaderValue};

use crate::deadline::{encode_timeout, parse_timeout, DEADLINE_HEADER};
use crate::trace::TraceContext;

/// Metadata that follows a request across hops.
///
/// Deliberately short. Anything else a service wants to forward, it forwards
/// on purpose. `traceparent` is in the list but is rewritten rather than
/// copied: see [`GrpcContext::outgoing`].
pub const PROPAGATED: &[&str] = &[
    "x-request-id",
    "x-correlation-id",
    "traceparent",
    "tracestate",
    "baggage",
];

/// The call a handler is serving.
#[derive(Clone, Debug)]
pub struct GrpcContext {
    metadata: HeaderMap,
    deadline: Option<Instant>,
    trace: TraceContext,
}

impl GrpcContext {
    /// Read the context out of a header map.
    ///
    /// `unary_ctx` does this for a gRPC handler. This is for the other
    /// shape: an HTTP handler in front of a gRPC service, which has a
    /// deadline and a request id to pass on and no gRPC request to read
    /// them from.
    pub fn from_headers(headers: &HeaderMap) -> Self {
        let deadline = headers
            .get(DEADLINE_HEADER)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_timeout)
            .map(|d| Instant::now() + d);
        Self {
            trace: TraceContext::from_headers(headers),
            metadata: headers.clone(),
            deadline,
        }
    }

    /// The same, from a request of any kind.
    pub fn from_request<B>(req: &http::Request<B>) -> Self {
        Self::from_headers(req.headers())
    }

    /// A deadline this process is imposing, with no inbound call behind it.
    ///
    /// The edge of a mesh, where the deadline starts.
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            metadata: HeaderMap::new(),
            deadline: Some(Instant::now() + timeout),
            trace: TraceContext::new(),
        }
    }

    /// A context with nothing in it, for tests and for a call that is not
    /// serving anything.
    pub fn empty() -> Self {
        Self {
            metadata: HeaderMap::new(),
            deadline: None,
            trace: TraceContext::new(),
        }
    }

    /// Every header the call arrived with.
    pub fn metadata(&self) -> &HeaderMap {
        &self.metadata
    }

    /// One piece of metadata, as a string.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.metadata.get(name).and_then(|v| v.to_str().ok())
    }

    /// The trace this call is part of, continued from the caller or
    /// started here.
    pub fn trace(&self) -> &TraceContext {
        &self.trace
    }

    /// When the caller stops waiting.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// How long is left. `Some(ZERO)` once it has run out.
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(Instant::now()))
    }

    /// Whether the caller has already given up.
    pub fn expired(&self) -> bool {
        self.remaining().is_some_and(|d| d.is_zero())
    }

    /// The metadata for the next hop.
    ///
    /// The propagation headers that came in, plus what is left of the
    /// deadline, so the service behind this one stops when this one would
    /// have. Hand it straight to `GrpcClient::unary_with` or to the HTTP
    /// client's `headers`.
    ///
    /// `traceparent` names this hop's span rather than the caller's, and
    /// is minted when the inbound call carried none, so the next service
    /// logs the same trace id either way.
    pub fn outgoing(&self) -> HeaderMap {
        let mut out = HeaderMap::new();
        for name in PROPAGATED {
            if let Some(value) = self.metadata.get(*name) {
                out.insert(*name, value.clone());
            }
        }
        if let Some(left) = self.remaining() {
            if let Ok(v) = HeaderValue::from_str(&encode_timeout(left)) {
                out.insert(DEADLINE_HEADER, v);
            }
        }
        // after the loop: the next hop's parent is this span, not whatever
        // the inbound header named
        self.trace.apply(&mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deadline_comes_in_and_a_smaller_one_goes_out() {
        let mut headers = HeaderMap::new();
        headers.insert("grpc-timeout", HeaderValue::from_static("500m"));
        headers.insert("x-request-id", HeaderValue::from_static("abc"));
        headers.insert("authorization", HeaderValue::from_static("Bearer secret"));

        let ctx = GrpcContext::from_headers(&headers);
        let left = ctx.remaining().unwrap();
        assert!(left <= Duration::from_millis(500) && left > Duration::from_millis(400));

        let out = ctx.outgoing();
        assert_eq!(out.get("x-request-id").unwrap(), "abc");
        // The next hop gets what is left, not the original.
        let forwarded = parse_timeout(out.get(DEADLINE_HEADER).unwrap().to_str().unwrap()).unwrap();
        assert!(forwarded <= left);
        // A credential does not follow a request around by accident.
        assert!(out.get("authorization").is_none());
    }

    #[test]
    fn an_http_handler_in_front_of_grpc_can_build_one() {
        let req = http::Request::builder()
            .uri("/shop")
            .header("x-request-id", "abc")
            .header("grpc-timeout", "750m")
            .body(())
            .unwrap();
        let ctx = GrpcContext::from_request(&req);
        assert_eq!(ctx.get("x-request-id"), Some("abc"));
        assert!(ctx.remaining().unwrap() <= Duration::from_millis(750));

        // and the edge, which has no inbound deadline to inherit
        let edge = GrpcContext::with_timeout(Duration::from_millis(300));
        let out = edge.outgoing();
        assert!(parse_timeout(out.get(DEADLINE_HEADER).unwrap().to_str().unwrap()).unwrap()
            <= Duration::from_millis(300));
    }

    #[test]
    fn no_deadline_in_means_no_deadline_out() {
        let ctx = GrpcContext::from_headers(&HeaderMap::new());
        assert!(ctx.deadline().is_none());
        assert!(!ctx.expired());
        assert!(ctx.outgoing().get(DEADLINE_HEADER).is_none());
    }

    #[test]
    fn a_call_with_no_traceparent_still_hands_one_on() {
        let ctx = GrpcContext::from_headers(&HeaderMap::new());
        let out = ctx.outgoing();
        let header = out.get("traceparent").unwrap().to_str().unwrap();
        assert_eq!(header.len(), 55, "{header}");
        assert!(header.contains(&ctx.trace().trace_id()));
        assert!(!ctx.trace().continued());
    }

    #[test]
    fn an_inbound_trace_is_continued_under_a_new_span() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "traceparent",
            HeaderValue::from_static(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            ),
        );
        headers.insert("tracestate", HeaderValue::from_static("acme=1"));

        let ctx = GrpcContext::from_headers(&headers);
        assert_eq!(ctx.trace().trace_id(), "4bf92f3577b34da6a3ce929d0e0e4736");

        let out = ctx.outgoing();
        let header = out.get("traceparent").unwrap().to_str().unwrap();
        assert!(header.starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-"));
        assert!(!header.contains("00f067aa0ba902b7"));
        assert_eq!(out.get("tracestate").unwrap(), "acme=1");
    }

    #[test]
    fn an_expired_deadline_reads_as_expired() {
        let mut headers = HeaderMap::new();
        headers.insert("grpc-timeout", HeaderValue::from_static("1n"));
        let ctx = GrpcContext::from_headers(&headers);
        std::thread::sleep(Duration::from_millis(2));
        assert!(ctx.expired());
    }
}
