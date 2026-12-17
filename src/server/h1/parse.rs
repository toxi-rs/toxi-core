//! Request parsing and, more importantly, framing.
//!
//! Framing is where HTTP/1.1 gets dangerous. If this file and a proxy in front
//! of us disagree about where one request ends and the next begins, an attacker
//! can hide a second request inside the first - request smuggling. Everything
//! ambiguous is refused rather than guessed at.

use http::{HeaderMap, HeaderName, HeaderValue, Method, Uri, Version};

/// How to find the end of the body.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum Framing {
    /// No body at all.
    None,
    /// Exactly this many bytes.
    Length(usize),
    /// Chunked, read until the zero-length chunk.
    Chunked,
}

/// What a request looked like once we understood it.
#[derive(Debug)]
pub(crate) struct Parsed {
    pub method: Method,
    pub uri: Uri,
    pub version: Version,
    pub headers: HeaderMap,
    pub framing: Framing,
    pub keep_alive: bool,
    pub expects_continue: bool,
    /// Bytes of the buffer the head occupied.
    pub head_len: usize,
}

/// Why a request was refused. Each of these is a 400 and closes the connection.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    Malformed,
    /// Both Content-Length and Transfer-Encoding. RFC 9112 6.1: this is a
    /// smuggling attempt or a broken client, and it is not for us to pick one.
    ConflictingFraming,
    /// Content-Length appeared twice with different values.
    ConflictingLength,
    /// Content-Length that is not a number, or does not fit.
    BadLength,
    /// A Transfer-Encoding we do not implement, or chunked not last.
    UnsupportedEncoding,
    /// The head is larger than we are willing to buffer.
    HeadTooLarge,
    /// No Host on HTTP/1.1, or more than one. RFC 9112 3.2.
    BadHost,
}

impl Refused {
    pub(crate) fn reason(&self) -> &'static str {
        match self {
            Refused::Malformed => "malformed request",
            Refused::ConflictingFraming => "both Content-Length and Transfer-Encoding",
            Refused::ConflictingLength => "conflicting Content-Length headers",
            Refused::BadLength => "invalid Content-Length",
            Refused::UnsupportedEncoding => "unsupported Transfer-Encoding",
            Refused::HeadTooLarge => "request head too large",
            Refused::BadHost => "missing or repeated Host header",
        }
    }
}

/// Most requests have well under this many headers.
const MAX_HEADERS: usize = 96;

/// Parse one request head.
///
/// `Ok(None)` means the head is not all here yet and the caller should read
/// more. It is not an error.
pub(crate) fn parse(buf: &[u8], max_head: usize) -> Result<Option<Parsed>, Refused> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut headers);

    let head_len = match req.parse(buf) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => {
            if buf.len() > max_head {
                return Err(Refused::HeadTooLarge);
            }
            return Ok(None);
        }
        Err(_) => return Err(Refused::Malformed),
    };
    if head_len > max_head {
        return Err(Refused::HeadTooLarge);
    }

    let method = req
        .method
        .and_then(|m| Method::from_bytes(m.as_bytes()).ok())
        .ok_or(Refused::Malformed)?;
    let uri: Uri = req
        .path
        .ok_or(Refused::Malformed)?
        .parse()
        .map_err(|_| Refused::Malformed)?;
    // httparse only ever reports 0 or 1 here, meaning 1.0 or 1.1.
    let version = match req.version {
        Some(0) => Version::HTTP_10,
        Some(1) => Version::HTTP_11,
        _ => return Err(Refused::Malformed),
    };

    let mut map = HeaderMap::with_capacity(req.headers.len());
    for h in req.headers.iter() {
        let name = HeaderName::from_bytes(h.name.as_bytes()).map_err(|_| Refused::Malformed)?;
        let value = HeaderValue::from_bytes(h.value).map_err(|_| Refused::Malformed)?;
        map.append(name, value);
    }

    // RFC 9112 3.2: exactly one Host on HTTP/1.1. Two is a smuggling and
    // cache-poisoning primitive, because a proxy in front may route on the
    // one we did not use.
    let hosts = map.get_all(http::header::HOST).iter().count();
    if hosts > 1 || (hosts == 0 && version == Version::HTTP_11) {
        return Err(Refused::BadHost);
    }

    let framing = framing_of(&map, &method)?;
    let keep_alive = keeps_alive(&map, version);
    let expects_continue = map
        .get(http::header::EXPECT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"));

    Ok(Some(Parsed {
        method,
        uri,
        version,
        headers: map,
        framing,
        keep_alive,
        expects_continue,
        head_len,
    }))
}

/// Decide where the body ends, refusing anything ambiguous.
fn framing_of(headers: &HeaderMap, method: &Method) -> Result<Framing, Refused> {
    let has_te = headers.contains_key(http::header::TRANSFER_ENCODING);
    let mut lengths = headers.get_all(http::header::CONTENT_LENGTH).iter();
    let first_len = lengths.next();

    if has_te && first_len.is_some() {
        return Err(Refused::ConflictingFraming);
    }

    if has_te {
        // Only `chunked`, and only as the last encoding. Anything else and we
        // do not know where the body ends.
        let value = headers
            .get(http::header::TRANSFER_ENCODING)
            .and_then(|v| v.to_str().ok())
            .ok_or(Refused::UnsupportedEncoding)?;
        let last = value
            .rsplit(',')
            .next()
            .map(str::trim)
            .ok_or(Refused::UnsupportedEncoding)?;
        if !last.eq_ignore_ascii_case("chunked") {
            return Err(Refused::UnsupportedEncoding);
        }
        return Ok(Framing::Chunked);
    }

    if let Some(value) = first_len {
        let len = content_length(value)?;
        // Repeated Content-Length is only allowed if every copy agrees.
        for other in lengths {
            if content_length(other)? != len {
                return Err(Refused::ConflictingLength);
            }
        }
        return Ok(Framing::Length(len));
    }

    // No framing headers. GET and friends simply have no body.
    let _ = method;
    Ok(Framing::None)
}

/// RFC 9110 says Content-Length is 1*DIGIT. Rust's integer parser is more
/// generous than that - it takes a leading `+` - and a proxy that refuses
/// `+6` while we read it as 6 is how a smuggled request gets through.
fn content_length(value: &HeaderValue) -> Result<usize, Refused> {
    let text = value.to_str().map_err(|_| Refused::BadLength)?.trim();
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Refused::BadLength);
    }
    text.parse().map_err(|_| Refused::BadLength)
}

fn keeps_alive(headers: &HeaderMap, version: Version) -> bool {
    let connection = headers
        .get(http::header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let says = |token: &str| {
        connection
            .split(',')
            .any(|part| part.trim().eq_ignore_ascii_case(token))
    };
    if says("close") {
        return false;
    }
    match version {
        Version::HTTP_10 => says("keep-alive"),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(raw: &str) -> Result<Option<Parsed>, Refused> {
        parse(raw.as_bytes(), 64 * 1024)
    }

    #[test]
    fn a_plain_get_parses() {
        let got = p("GET /hello?a=1 HTTP/1.1\r\nHost: x\r\n\r\n").unwrap().unwrap();
        assert_eq!(got.method, Method::GET);
        assert_eq!(got.uri.path(), "/hello");
        assert_eq!(got.uri.query(), Some("a=1"));
        assert_eq!(got.framing, Framing::None);
        assert!(got.keep_alive);
    }

    #[test]
    fn half_a_request_is_not_an_error() {
        assert!(p("GET /hel").unwrap().is_none());
        assert!(p("GET / HTTP/1.1\r\nHost: x\r\n").unwrap().is_none());
    }

    #[test]
    fn content_length_frames_the_body() {
        let got = p("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 11\r\n\r\n")
            .unwrap()
            .unwrap();
        assert_eq!(got.framing, Framing::Length(11));
    }

    #[test]
    fn chunked_frames_the_body() {
        let got = p("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
            .unwrap()
            .unwrap();
        assert_eq!(got.framing, Framing::Chunked);
    }

    #[test]
    fn both_framings_is_refused() {
        // The smuggling case. A proxy might believe one and we the other.
        let err = p("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\nTransfer-Encoding: chunked\r\n\r\n")
            .unwrap_err();
        assert_eq!(err, Refused::ConflictingFraming);
    }

    #[test]
    fn two_different_lengths_are_refused() {
        let err = p("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\nContent-Length: 7\r\n\r\n")
            .unwrap_err();
        assert_eq!(err, Refused::ConflictingLength);
    }

    #[test]
    fn two_identical_lengths_are_fine() {
        let got = p("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\nContent-Length: 6\r\n\r\n")
            .unwrap()
            .unwrap();
        assert_eq!(got.framing, Framing::Length(6));
    }

    #[test]
    fn a_length_that_is_not_a_number_is_refused() {
        for bad in ["abc", "-1", "6 7", "0x10", "+6"] {
            let raw = format!("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: {bad}\r\n\r\n");
            assert_eq!(p(&raw).unwrap_err(), Refused::BadLength, "accepted {bad:?}");
        }
    }

    #[test]
    fn chunked_must_be_the_last_encoding() {
        let ok = p("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip, chunked\r\n\r\n")
            .unwrap()
            .unwrap();
        assert_eq!(ok.framing, Framing::Chunked);

        let err = p("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, gzip\r\n\r\n")
            .unwrap_err();
        assert_eq!(err, Refused::UnsupportedEncoding);
    }

    #[test]
    fn an_unknown_encoding_is_refused() {
        let err = p("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: banana\r\n\r\n").unwrap_err();
        assert_eq!(err, Refused::UnsupportedEncoding);
    }

    #[test]
    fn a_space_before_the_colon_is_refused() {
        // Classic smuggling probe: some parsers accept it, some do not.
        assert!(p("POST / HTTP/1.1\r\nHost: x\r\nContent-Length : 6\r\n\r\n").is_err());
    }

    #[test]
    fn connection_close_ends_the_connection() {
        let got = p("GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .unwrap()
            .unwrap();
        assert!(!got.keep_alive);
    }

    #[test]
    fn http_10_needs_to_ask_for_keep_alive() {
        let plain = p("GET / HTTP/1.0\r\nHost: x\r\n\r\n").unwrap().unwrap();
        assert!(!plain.keep_alive);
        let asked = p("GET / HTTP/1.0\r\nHost: x\r\nConnection: keep-alive\r\n\r\n")
            .unwrap()
            .unwrap();
        assert!(asked.keep_alive);
    }

    #[test]
    fn expect_continue_is_noticed() {
        let got = p("POST / HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\n")
            .unwrap()
            .unwrap();
        assert!(got.expects_continue);
    }

    #[test]
    fn an_oversized_head_is_refused_rather_than_buffered() {
        let huge = format!("GET / HTTP/1.1\r\nHost: x\r\nX: {}\r\n\r\n", "a".repeat(5000));
        assert_eq!(parse(huge.as_bytes(), 1024).unwrap_err(), Refused::HeadTooLarge);
    }

    #[test]
    fn repeated_headers_are_all_kept() {
        let got = p("GET / HTTP/1.1\r\nHost: x\r\nX-A: 1\r\nX-A: 2\r\n\r\n")
            .unwrap()
            .unwrap();
        let all: Vec<_> = got.headers.get_all("x-a").iter().collect();
        assert_eq!(all.len(), 2);
    }
}
