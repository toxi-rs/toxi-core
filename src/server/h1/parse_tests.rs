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

/// RFC 9112 3.2.2. The absolute form outranks Host, so a target and a
/// Host that disagree leave us and anything in front of us routing
/// different requests.
#[test]
fn an_absolute_target_that_disagrees_with_host_is_refused() {
    let err = p("GET http://evil.example/admin HTTP/1.1\r\nHost: good.example\r\n\r\n")
        .unwrap_err();
    assert_eq!(err, Refused::HostMismatch);
}

#[test]
fn an_absolute_target_that_agrees_is_served() {
    let got = p("GET http://good.example/admin HTTP/1.1\r\nHost: good.example\r\n\r\n")
        .unwrap()
        .unwrap();
    assert_eq!(got.uri.path(), "/admin");
    assert_eq!(got.headers.get(http::header::HOST).unwrap(), "good.example");

    // The default port is not a disagreement.
    assert!(p("GET http://good.example:80/ HTTP/1.1\r\nHost: good.example\r\n\r\n")
        .unwrap()
        .is_some());
    assert!(p("GET https://good.example/ HTTP/1.1\r\nHost: good.example:443\r\n\r\n")
        .unwrap()
        .is_some());
}

#[test]
fn an_absolute_target_supplies_the_host_when_there_is_none() {
    let got = p("GET http://good.example/admin HTTP/1.1\r\n\r\n")
        .unwrap()
        .unwrap();
    assert_eq!(got.headers.get(http::header::HOST).unwrap(), "good.example");
}

#[test]
fn a_target_in_no_known_form_is_refused() {
    for bad in ["ftp://good.example/x", "foo", "good.example:443"] {
        let raw = format!("GET {bad} HTTP/1.1\r\nHost: good.example\r\n\r\n");
        assert_eq!(p(&raw).unwrap_err(), Refused::BadTarget, "accepted {bad:?}");
    }
    // No authority to take Host's place; the Uri parser gets this one.
    assert!(p("GET http:///admin HTTP/1.1\r\nHost: good.example\r\n\r\n").is_err());
}

#[test]
fn asterisk_is_for_options_only() {
    assert!(p("OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n").unwrap().is_some());
    assert_eq!(
        p("GET * HTTP/1.1\r\nHost: x\r\n\r\n").unwrap_err(),
        Refused::BadTarget
    );
}

/// We cannot tunnel, and a 2xx to CONNECT is a client's signal that we did.
#[test]
fn connect_is_refused() {
    assert_eq!(
        p("CONNECT good.example:443 HTTP/1.1\r\nHost: good.example:443\r\n\r\n").unwrap_err(),
        Refused::BadTarget
    );
}

/// RFC 9112 6.1: the field list is the whole list, however many lines it
/// came on. `chunked` on the first line and `gzip` on the second is
/// `chunked, gzip`, which does not say where the body ends.
#[test]
fn transfer_encoding_split_over_two_headers_is_still_one_list() {
    let err = p("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: gzip\r\n\r\n")
        .unwrap_err();
    assert_eq!(err, Refused::UnsupportedEncoding);

    let ok = p("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n\r\n")
        .unwrap()
        .unwrap();
    assert_eq!(ok.framing, Framing::Chunked);

    // chunked twice is applied twice, which nobody means.
    assert!(p("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, chunked\r\n\r\n").is_err());
}

/// RFC 9110 9.3.8: a client must not send content in a TRACE.
#[test]
fn trace_may_not_carry_a_body() {
    assert_eq!(
        p("TRACE / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\n").unwrap_err(),
        Refused::BodyNotAllowed
    );
    assert_eq!(
        p("TRACE / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap_err(),
        Refused::BodyNotAllowed
    );
    assert!(p("TRACE / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n").unwrap().is_some());
}
