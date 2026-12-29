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
    /// A request-target in no form we accept for this method.
    BadTarget,
    /// Absolute-form target and Host name different hosts. RFC 9112 3.2.2.
    HostMismatch,
    /// A body on a method that may not have one.
    BodyNotAllowed,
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
            Refused::BadTarget => "invalid request target",
            Refused::HostMismatch => "request target and Host disagree",
            Refused::BodyNotAllowed => "body not allowed on this method",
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
    // There is no tunnel here to hand anyone, and a 2xx is how a client is
    // told it has one. Authority-form has no other use, so it goes too.
    if method == Method::CONNECT {
        return Err(Refused::BadTarget);
    }
    let target = req.path.ok_or(Refused::Malformed)?;
    let uri: Uri = target.parse().map_err(|_| Refused::Malformed)?;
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

    // RFC 9112 3.2: an origin-form target for everything, `*` for OPTIONS,
    // and the absolute form, which carries its own authority.
    let authority = match target.as_bytes().first() {
        Some(b'/') => None,
        Some(b'*') if target.len() == 1 && method == Method::OPTIONS => None,
        _ => Some(absolute_authority(&uri)?),
    };

    // RFC 9112 3.2: exactly one Host on HTTP/1.1. Two is a smuggling and
    // cache-poisoning primitive, because a proxy in front may route on the
    // one we did not use.
    let hosts = map.get_all(http::header::HOST).iter().count();
    if hosts > 1 || (hosts == 0 && version == Version::HTTP_11 && authority.is_none()) {
        return Err(Refused::BadHost);
    }

    // RFC 9112 3.2.2 says the absolute form wins and Host is to be ignored.
    // Ignoring it is not enough on its own: a proxy in front routed on Host,
    // so a Host that says something else means it and we are serving two
    // different requests. Refuse that, and fill Host in when it is absent so
    // nothing downstream reads the two apart.
    if let Some(authority) = authority {
        match map.get(http::header::HOST) {
            Some(host) => {
                if !same_host(host.as_bytes(), authority.as_str().as_bytes(), uri.scheme()) {
                    return Err(Refused::HostMismatch);
                }
            }
            None => {
                let value = HeaderValue::from_str(authority.as_str())
                    .map_err(|_| Refused::Malformed)?;
                map.insert(http::header::HOST, value);
            }
        }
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

/// The authority of an absolute-form target, if we serve that scheme at all.
fn absolute_authority(uri: &Uri) -> Result<&http::uri::Authority, Refused> {
    let scheme = uri.scheme().ok_or(Refused::BadTarget)?;
    if *scheme != http::uri::Scheme::HTTP && *scheme != http::uri::Scheme::HTTPS {
        return Err(Refused::BadTarget);
    }
    uri.authority().ok_or(Refused::BadTarget)
}

/// The same host, with or without the scheme's default port spelled out.
fn same_host(host: &[u8], authority: &[u8], scheme: Option<&http::uri::Scheme>) -> bool {
    if host.eq_ignore_ascii_case(authority) {
        return true;
    }
    let default: &[u8] = if scheme == Some(&http::uri::Scheme::HTTPS) {
        b":443"
    } else {
        b":80"
    };
    strip(host, default).eq_ignore_ascii_case(strip(authority, default))
}

fn strip<'a>(value: &'a [u8], suffix: &[u8]) -> &'a [u8] {
    value.strip_suffix(suffix).unwrap_or(value)
}

/// Decide where the body ends, refusing anything ambiguous.
fn framing_of(headers: &HeaderMap, method: &Method) -> Result<Framing, Refused> {
    let framing = framing_headers(headers)?;
    // RFC 9110 9.3.8: no content in a TRACE. Nothing legitimate sends one.
    if *method == Method::TRACE && !matches!(framing, Framing::None | Framing::Length(0)) {
        return Err(Refused::BodyNotAllowed);
    }
    Ok(framing)
}

fn framing_headers(headers: &HeaderMap) -> Result<Framing, Refused> {
    let has_te = headers.contains_key(http::header::TRANSFER_ENCODING);
    let mut lengths = headers.get_all(http::header::CONTENT_LENGTH).iter();
    let first_len = lengths.next();

    if has_te && first_len.is_some() {
        return Err(Refused::ConflictingFraming);
    }

    if has_te {
        // Only `chunked`, only once, and only as the last encoding. Every
        // Transfer-Encoding line is one field list (RFC 9112 6.1), so a
        // second line continues the first rather than replacing it.
        let mut chunked = 0usize;
        let mut last_chunked = false;
        for value in headers.get_all(http::header::TRANSFER_ENCODING) {
            let text = value.to_str().map_err(|_| Refused::UnsupportedEncoding)?;
            for token in text.split(',') {
                let token = token.trim();
                if token.is_empty() {
                    return Err(Refused::UnsupportedEncoding);
                }
                last_chunked = token.eq_ignore_ascii_case("chunked");
                if last_chunked {
                    chunked += 1;
                }
            }
        }
        if !last_chunked || chunked != 1 {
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
#[path = "parse_tests.rs"]
mod tests;
