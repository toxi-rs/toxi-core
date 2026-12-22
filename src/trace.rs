//! W3C trace context: the `traceparent` a request carries from hop to hop.
//!
//! A deadline tells the next service when to stop. A trace id tells whoever
//! is reading the logs that the line in the gateway and the line in the
//! database layer belong to the same request. The format is
//! `00-<32 hex trace id>-<16 hex span id>-<2 hex flags>`, and every tracing
//! backend worth having already reads it.
//!
//! This is the propagation half only: reading the header, minting one when
//! there is none, and handing the next hop a correct one. Nothing here
//! records spans or talks to a collector.

use http::{HeaderMap, HeaderValue};

/// The header a trace id travels in.
pub const TRACEPARENT: &str = "traceparent";

/// Vendor state that rides along with it.
pub const TRACESTATE: &str = "tracestate";

/// The sampled bit in the trace flags.
pub const FLAG_SAMPLED: u8 = 0x01;

/// One hop's place in a trace.
///
/// `trace_id` is the whole request. `span_id` is this process's piece of
/// it, and is what the next hop sees as its parent. A context built from a
/// request that carried no `traceparent` is a new trace, which is the
/// common case at the edge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceContext {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_id: Option<[u8; 8]>,
    flags: u8,
    tracestate: Option<HeaderValue>,
}

impl Default for TraceContext {
    fn default() -> Self {
        Self::new()
    }
}

impl TraceContext {
    /// A new trace, sampled.
    pub fn new() -> Self {
        let (hi, lo) = (next_u64(), next_u64());
        let mut trace_id = [0u8; 16];
        trace_id[..8].copy_from_slice(&hi.to_be_bytes());
        trace_id[8..].copy_from_slice(&lo.to_be_bytes());
        Self {
            trace_id: nonzero16(trace_id),
            span_id: new_span(),
            parent_id: None,
            flags: FLAG_SAMPLED,
            tracestate: None,
        }
    }

    /// Continue the trace this request is part of, or start one.
    ///
    /// The span id is always fresh. Reusing the caller's would give two
    /// hops the same id and leave the backend unable to tell which called
    /// which.
    pub fn from_headers(headers: &HeaderMap) -> Self {
        let Some((trace_id, parent_id, flags)) = headers
            .get(TRACEPARENT)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_traceparent)
        else {
            return Self::new();
        };
        Self {
            trace_id,
            span_id: new_span(),
            parent_id: Some(parent_id),
            flags,
            // tracestate without a traceparent is meaningless, so it only
            // comes along on this branch.
            tracestate: headers.get(TRACESTATE).cloned(),
        }
    }

    /// The same, from a request of any kind.
    pub fn from_request<B>(req: &http::Request<B>) -> Self {
        Self::from_headers(req.headers())
    }

    /// Whether this continues a trace someone else started.
    pub fn continued(&self) -> bool {
        self.parent_id.is_some()
    }

    pub fn is_sampled(&self) -> bool {
        self.flags & FLAG_SAMPLED != 0
    }

    /// The trace id, 32 hex characters. The one to put in a log line.
    pub fn trace_id(&self) -> String {
        hex(&self.trace_id)
    }

    /// This hop's span id, 16 hex characters.
    pub fn span_id(&self) -> String {
        hex(&self.span_id)
    }

    /// The span that called this one, if there was one.
    pub fn parent_id(&self) -> Option<String> {
        self.parent_id.as_ref().map(|p| hex(p))
    }

    /// The `traceparent` value for the next hop.
    pub fn traceparent(&self) -> String {
        format!(
            "00-{}-{}-{:02x}",
            hex(&self.trace_id),
            hex(&self.span_id),
            self.flags
        )
    }

    /// Put the trace headers on an outgoing request, replacing whatever is
    /// there.
    pub fn apply(&self, headers: &mut HeaderMap) {
        if let Ok(v) = HeaderValue::from_str(&self.traceparent()) {
            headers.insert(TRACEPARENT, v);
        }
        if let Some(state) = &self.tracestate {
            headers.insert(TRACESTATE, state.clone());
        }
    }
}

/// Put a `traceparent` on a header map that has none.
///
/// What an outbound client does for a call nobody handed a context to: the
/// hop still gets a trace id, so the two sides of it can be lined up later.
pub fn ensure_traceparent(headers: &mut HeaderMap) {
    if !headers.contains_key(TRACEPARENT) {
        TraceContext::new().apply(headers);
    }
}

/// Split a `traceparent` into trace id, parent span id and flags.
///
/// A version past `00` is read as far as the fields this understands, which
/// is what the spec asks for. `ff` is reserved and never valid.
fn parse_traceparent(value: &str) -> Option<([u8; 16], [u8; 8], u8)> {
    let value = value.trim();
    if value.len() < 55 {
        return None;
    }
    let bytes = value.as_bytes();
    if bytes[2] != b'-' || bytes[35] != b'-' || bytes[52] != b'-' {
        return None;
    }
    // Only a version 00 header is exactly 55 characters; a later one may
    // carry more fields, and they are separated from these by a dash.
    if value.len() > 55 && bytes[55] != b'-' {
        return None;
    }

    let version = hex_byte(bytes, 0)?;
    if version == 0xff {
        return None;
    }

    let mut trace_id = [0u8; 16];
    for (i, slot) in trace_id.iter_mut().enumerate() {
        *slot = hex_byte(bytes, 3 + i * 2)?;
    }
    let mut parent_id = [0u8; 8];
    for (i, slot) in parent_id.iter_mut().enumerate() {
        *slot = hex_byte(bytes, 36 + i * 2)?;
    }
    let flags = hex_byte(bytes, 53)?;

    // An all-zero id is the spec's way of spelling "invalid", and a
    // backend given one has nothing to join on.
    if trace_id == [0u8; 16] || parent_id == [0u8; 8] {
        return None;
    }
    Some((trace_id, parent_id, flags))
}

fn hex_byte(bytes: &[u8], at: usize) -> Option<u8> {
    let hi = (bytes[at] as char).to_digit(16)?;
    let lo = (bytes[at + 1] as char).to_digit(16)?;
    // to_digit accepts uppercase; the spec says lowercase only.
    if bytes[at].is_ascii_uppercase() || bytes[at + 1].is_ascii_uppercase() {
        return None;
    }
    Some((hi * 16 + lo) as u8)
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[(b >> 4) as usize] as char);
        out.push(DIGITS[(b & 0x0f) as usize] as char);
    }
    out
}

fn new_span() -> [u8; 8] {
    let mut id = next_u64();
    if id == 0 {
        id = 1;
    }
    id.to_be_bytes()
}

fn nonzero16(id: [u8; 16]) -> [u8; 16] {
    if id == [0u8; 16] {
        let mut id = [0u8; 16];
        id[15] = 1;
        return id;
    }
    id
}

/// Ids, without pulling a random number generator into the tree.
///
/// Seeded once per thread off `RandomState`, which the standard library
/// keys from the OS, then a xorshift from there. Trace ids are identifiers,
/// not secrets, so the bar is that two processes started in the same
/// millisecond do not collide.
fn next_u64() -> u64 {
    use std::cell::Cell;

    thread_local! {
        static STATE: Cell<u64> = Cell::new(seed());
    }

    STATE.with(|state| {
        let mut x = state.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        state.set(x);
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    })
}

fn seed() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let here = 0u8;
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0),
    );
    // the stack address differs between threads, so two threads seeded in
    // the same nanosecond still diverge
    hasher.write_usize(&here as *const u8 as usize);
    match hasher.finish() {
        0 => 0x9e37_79b9_7f4a_7c15,
        n => n,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_with_no_traceparent_gets_one() {
        let ctx = TraceContext::from_headers(&HeaderMap::new());
        assert!(!ctx.continued());
        assert!(ctx.is_sampled());

        let mut out = HeaderMap::new();
        ctx.apply(&mut out);
        let header = out.get(TRACEPARENT).unwrap().to_str().unwrap();
        assert_eq!(header.len(), 55, "{header}");
        assert!(parse_traceparent(header).is_some(), "{header}");
    }

    #[test]
    fn the_trace_id_survives_the_hop_and_the_span_id_does_not() {
        let mut headers = HeaderMap::new();
        headers.insert(
            TRACEPARENT,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        headers.insert(TRACESTATE, HeaderValue::from_static("vendor=xyz"));

        let ctx = TraceContext::from_headers(&headers);
        assert!(ctx.continued());
        assert_eq!(ctx.trace_id(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(ctx.parent_id().unwrap(), "00f067aa0ba902b7");
        assert_ne!(ctx.span_id(), "00f067aa0ba902b7");

        let mut out = HeaderMap::new();
        ctx.apply(&mut out);
        let header = out.get(TRACEPARENT).unwrap().to_str().unwrap();
        assert!(header.starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-"));
        assert!(header.ends_with("-01"));
        assert_eq!(out.get(TRACESTATE).unwrap(), "vendor=xyz");
    }

    #[test]
    fn a_broken_traceparent_starts_a_fresh_trace_rather_than_failing() {
        for bad in [
            "",
            "garbage",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
            // all-zero ids
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            // uppercase hex
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            // reserved version
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            // not a dash where the spec puts one
            "00+4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01x",
        ] {
            assert!(parse_traceparent(bad).is_none(), "{bad:?} parsed");
            let mut headers = HeaderMap::new();
            if let Ok(v) = HeaderValue::from_str(bad) {
                headers.insert(TRACEPARENT, v);
            }
            let ctx = TraceContext::from_headers(&headers);
            assert!(!ctx.continued(), "{bad:?} was treated as a parent");
        }
    }

    #[test]
    fn a_later_version_with_extra_fields_still_joins_the_trace() {
        let header = "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra";
        let (trace, parent, flags) = parse_traceparent(header).unwrap();
        assert_eq!(hex(&trace), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(hex(&parent), "00f067aa0ba902b7");
        assert_eq!(flags, 1);
    }

    #[test]
    fn ids_do_not_repeat() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..10_000 {
            assert!(seen.insert(TraceContext::new().traceparent()));
        }
    }

    #[test]
    fn a_header_that_is_already_there_is_left_alone() {
        let mut headers = HeaderMap::new();
        headers.insert(
            TRACEPARENT,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        ensure_traceparent(&mut headers);
        assert_eq!(
            headers.get(TRACEPARENT).unwrap(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        );

        let mut empty = HeaderMap::new();
        ensure_traceparent(&mut empty);
        assert!(empty.contains_key(TRACEPARENT));
    }
}
