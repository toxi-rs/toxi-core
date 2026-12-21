//! What a gRPC handler knows about the call it is serving.
//!
//! A unary handler normally sees only its decoded message, which is fine
//! until it has to call something itself. Then it needs two things: who is
//! asking, and how long is left. [`GrpcContext`] carries both, and
//! [`GrpcContext::outgoing`] turns them into the metadata for the next hop,
//! so a deadline set at the edge still means something three services in.

use std::time::{Duration, Instant};

use http::{HeaderMap, HeaderValue};

use super::timeout::{encode_timeout, parse_timeout};

/// Metadata that follows a request across hops.
///
/// Deliberately short. Anything else a service wants to forward, it forwards
/// on purpose.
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
}

impl GrpcContext {
    pub(crate) fn from_headers(headers: &HeaderMap) -> Self {
        let deadline = headers
            .get("grpc-timeout")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_timeout)
            .map(|d| Instant::now() + d);
        Self {
            metadata: headers.clone(),
            deadline,
        }
    }

    /// A context with nothing in it, for tests and for a call that is not
    /// serving anything.
    pub fn empty() -> Self {
        Self {
            metadata: HeaderMap::new(),
            deadline: None,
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
    pub fn outgoing(&self) -> HeaderMap {
        let mut out = HeaderMap::new();
        for name in PROPAGATED {
            if let Some(value) = self.metadata.get(*name) {
                out.insert(*name, value.clone());
            }
        }
        if let Some(left) = self.remaining() {
            if let Ok(v) = HeaderValue::from_str(&encode_timeout(left)) {
                out.insert("grpc-timeout", v);
            }
        }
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
        let forwarded = parse_timeout(out.get("grpc-timeout").unwrap().to_str().unwrap()).unwrap();
        assert!(forwarded <= left);
        // A credential does not follow a request around by accident.
        assert!(out.get("authorization").is_none());
    }

    #[test]
    fn no_deadline_in_means_no_deadline_out() {
        let ctx = GrpcContext::from_headers(&HeaderMap::new());
        assert!(ctx.deadline().is_none());
        assert!(!ctx.expired());
        assert!(ctx.outgoing().get("grpc-timeout").is_none());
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
