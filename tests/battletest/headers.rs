//! Host rules, response splitting and the HTTP/2 preface check. All three
//! are fixes this release made.

use std::time::Duration;

use super::common::{once, serve, serve_with, Conn};
use toxi_core::HttpVersion;

const WAIT: Duration = Duration::from_secs(3);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_host_on_http_1_1_is_refused() {
    let addr = serve().await;
    let got = once(addr, b"GET /hello HTTP/1.1\r\n\r\n").await;
    assert!(got.starts_with("HTTP/1.1 400"), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_host_headers_are_refused() {
    let addr = serve().await;
    let got = once(addr, b"GET /hello HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n").await;
    assert!(got.starts_with("HTTP/1.1 400"), "{got}");
}

/// Two Host headers is also a cache poisoning primitive, so check nothing
/// downstream got served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_host_headers_do_not_serve_anything() {
    let addr = serve().await;
    let got = once(addr, b"GET /hello HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n").await;
    assert!(!got.contains("Hello, World!"), "{got}");
}

/// HTTP/1.0 never required one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_1_0_without_a_host_is_served() {
    let addr = serve().await;
    let got = once(addr, b"GET /hello HTTP/1.0\r\n\r\n").await;
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_absolute_target_that_agrees_with_host_is_served() {
    let addr = serve().await;
    let got = once(
        addr,
        b"GET http://example.test/hello HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_absolute_target_that_disagrees_with_host_is_refused() {
    let addr = serve().await;
    let got = once(
        addr,
        b"GET http://evil.test/hello HTTP/1.1\r\nHost: example.test\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 400"), "{got}");
    assert!(!got.contains("Hello, World!"), "{got}");
}

/// The default port spelled out is the same host.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_absolute_target_with_the_default_port_still_agrees() {
    let addr = serve().await;
    let got = once(
        addr,
        b"GET http://example.test:80/hello HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
}

/// A different port is a different origin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_absolute_target_with_a_different_port_is_refused() {
    let addr = serve().await;
    let got = once(
        addr,
        b"GET http://example.test:8443/hello HTTP/1.1\r\nHost: example.test\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 400"), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_absolute_target_in_a_scheme_we_do_not_serve_is_refused() {
    let addr = serve().await;
    for target in [
        &b"GET ftp://example.test/hello HTTP/1.1\r\nHost: example.test\r\n\r\n"[..],
        &b"GET gopher://example.test/hello HTTP/1.1\r\nHost: example.test\r\n\r\n"[..],
    ] {
        let got = once(addr, target).await;
        assert!(got.starts_with("HTTP/1.1 400"), "{got}");
    }
}

// -- response splitting -------------------------------------------------

/// User text goes into a response header value. CR or LF getting through
/// here lets the client be told about a second response that never existed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_text_cannot_split_a_response_header() {
    let addr = serve().await;
    for payload in [
        "a%0d%0aX-Injected:+1",
        "a%0aX-Injected:+1",
        "a%0dX-Injected:+1",
        "a%0d%0a%0d%0aHTTP/1.1+200+OK",
        "%00a",
    ] {
        let request =
            format!("GET /sethdr?v={payload} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        let got = once(addr, request.as_bytes()).await;
        assert!(
            !got.to_lowercase().contains("x-injected"),
            "payload {payload:?} injected a header: {got}"
        );
        assert_eq!(
            got.matches("HTTP/1.1 ").count(),
            1,
            "payload {payload:?} produced a second status line: {got}"
        );
        assert!(
            !got.contains("\r\n\r\nHTTP/1.1"),
            "payload {payload:?} split the response: {got}"
        );
    }
}

/// Reflecting a request header back out. A CR inside a request header value
/// must be rejected at parse time, not carried into the response.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_header_with_a_bare_cr_does_not_reach_the_response() {
    let addr = serve().await;
    let got = once(
        addr,
        b"GET /reflect HTTP/1.1\r\nHost: x\r\nX-Echo: a\rX-Injected: 1\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        !got.to_lowercase().contains("x-injected"),
        "a bare CR in a request header value reached the response: {got}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_obs_folded_request_header_does_not_split_the_response() {
    let addr = serve().await;
    let got = once(
        addr,
        b"GET /reflect HTTP/1.1\r\nHost: x\r\nX-Echo: a\r\n \tX-Injected: 1\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(
        got.matches("HTTP/1.1 ").count().min(1),
        1,
        "no response at all: {got}"
    );
    assert!(
        !got.to_lowercase().contains("x-injected: 1\r\n"),
        "an obs-fold reached the response as its own header: {got}"
    );
}

/// The status line is ours, and a reason phrase is never attacker text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_response_head_has_exactly_one_terminator() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await;
    let bytes = conn.drain(Duration::from_secs(2)).await;
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert_eq!(text.matches("\r\n\r\n").count(), 1, "{text}");
}

// -- the HTTP/2 preface -------------------------------------------------

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// An empty SETTINGS frame: 24-bit length 0, type 0x04, flags 0, stream 0.
const SETTINGS: &[u8] = &[0, 0, 0, 4, 0, 0, 0, 0, 0];

/// The exact bug that shipped once: httparse reads the preface as a request
/// with a version it refuses, and the server answers an HTTP/1.1 400 where
/// the client is waiting for a SETTINGS frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_h2_preface_is_never_answered_with_an_http_1_1_error() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(PREFACE).await;
    conn.send(SETTINGS).await;
    let bytes = conn.drain(Duration::from_secs(2)).await;
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert!(
        !text.starts_with("HTTP/1.1 4") && !text.starts_with("HTTP/1.1 5"),
        "the h2 preface was parsed as HTTP/1.1 and refused: {text}"
    );
}

/// The preface arriving in dribs, which is how an h2 client behind a proxy
/// can look. The detection runs on a partial buffer, so this is the shape
/// most likely to slip past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_preface_split_across_packets_is_still_recognised() {
    let addr = serve_with(|s| s.with_http_version(HttpVersion::Auto)).await;
    let mut conn = Conn::open(addr).await;
    for piece in PREFACE.chunks(3) {
        assert!(conn.send_lossy(piece).await, "server hung up mid-preface");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    conn.send_lossy(SETTINGS).await;
    let bytes = conn.drain(Duration::from_secs(2)).await;
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert!(
        !text.starts_with("HTTP/1.1 4") && !text.starts_with("HTTP/1.1 5"),
        "a split preface was refused as HTTP/1.1: {text}"
    );
    assert!(bytes.len() >= 9 && bytes[3] == 4, "no SETTINGS frame came back: {bytes:?}");
}

/// On an HTTP/1.1-only listener the preface is still not ours, so it must
/// not be answered as HTTP/1.1. Serving it is not expected; mislabelling
/// it is the bug.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http_1_only_listener_does_not_answer_the_preface_as_http_1_1() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    for piece in PREFACE.chunks(3) {
        if !conn.send_lossy(piece).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let bytes = conn.drain(Duration::from_secs(2)).await;
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert!(
        !text.starts_with("HTTP/1.1 4") && !text.starts_with("HTTP/1.1 5"),
        "the preface was answered with an HTTP/1.1 error: {text}"
    );
}

/// On an Auto listener the handoff has to produce real HTTP/2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_auto_listener_answers_the_preface_with_a_settings_frame() {
    let addr = serve_with(|s| s.with_http_version(HttpVersion::Auto)).await;
    let mut conn = Conn::open(addr).await;
    conn.send(PREFACE).await;
    conn.send(SETTINGS).await;
    let bytes = conn.drain(Duration::from_secs(2)).await;
    assert!(bytes.len() >= 9, "no frame came back: {bytes:?}");
    assert_eq!(
        bytes[3], 4,
        "the first frame back was not SETTINGS: {:?}",
        &bytes[..9.min(bytes.len())]
    );
}

/// A method that merely starts like the preface is an ordinary request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_method_beginning_with_pri_is_not_mistaken_for_the_preface() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"PRIME /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await;
    let got = conn.read_one(WAIT).await;
    match got {
        Ok(resp) => assert!(
            resp.status == 404 || resp.status == 405 || resp.status == 400,
            "unexpected status {} for a PRIME request",
            resp.status
        ),
        Err(e) => panic!("PRIME was taken for an HTTP/2 preface and never answered: {e}"),
    }
}
