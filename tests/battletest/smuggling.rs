//! Request smuggling. Every case here is a fix this release made. If the
//! fix is reverted, the test fails.
//!
//! The pattern is always the same: the attacker's bytes contain a second
//! request. The server must refuse the first request outright and must
//! never answer the hidden one.

use std::time::Duration;

use super::common::{once, serve, Conn};

const WAIT: Duration = Duration::from_secs(3);

/// The hidden request targets /missing, which answers 404 with this text.
/// Seeing it means the smuggle landed.
const SMUGGLED: &str = "nothing here";
const HIDDEN: &[u8] = b"GET /missing HTTP/1.1\r\nHost: x\r\n\r\n";

fn attack(head: &[u8], rest: &[u8]) -> Vec<u8> {
    let mut out = head.to_vec();
    out.extend_from_slice(rest);
    out.extend_from_slice(HIDDEN);
    out
}

async fn refused_and_not_smuggled(request: Vec<u8>, what: &str) {
    let addr = serve().await;
    let got = once(addr, &request).await;
    assert!(
        got.starts_with("HTTP/1.1 400"),
        "{what} was not refused: {got}"
    );
    assert!(
        !got.contains(SMUGGLED),
        "{what} smuggled a request through: {got}"
    );
    assert_eq!(
        got.matches("HTTP/1.1 ").count(),
        1,
        "{what} produced more than one response: {got}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn content_length_with_transfer_encoding_is_refused() {
    refused_and_not_smuggled(
        attack(
            b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\nTransfer-Encoding: chunked\r\n\r\n",
            b"0\r\n\r\n",
        ),
        "CL.TE",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transfer_encoding_with_content_length_in_the_other_order_is_refused() {
    refused_and_not_smuggled(
        attack(
            b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nContent-Length: 6\r\n\r\n",
            b"0\r\n\r\n",
        ),
        "TE.CL",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_zero_content_length_beside_transfer_encoding_is_still_refused() {
    refused_and_not_smuggled(
        attack(
            b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",
            b"0\r\n\r\n",
        ),
        "CL:0 with TE",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_content_lengths_that_disagree_are_refused() {
    refused_and_not_smuggled(
        attack(
            b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\nContent-Length: 0\r\n\r\n",
            b"",
        ),
        "duplicate Content-Length",
    )
    .await;
}

/// The same value twice is legal. Refusing it would be a false positive
/// that pushes people off the fix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_content_lengths_that_agree_are_served() {
    let addr = serve().await;
    let got = once(
        addr,
        b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    assert!(got.ends_with("hello"), "{got}");
}

/// Every Transfer-Encoding line is one field list, so a second line
/// continues the first. `chunked` then `identity` means chunked is not last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transfer_encoding_split_over_two_lines_with_chunked_first_is_refused() {
    refused_and_not_smuggled(
        attack(
            b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: identity\r\n\r\n",
            b"0\r\n\r\n",
        ),
        "TE split over two lines",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chunked_named_twice_is_refused() {
    refused_and_not_smuggled(
        attack(
            b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, chunked\r\n\r\n",
            b"0\r\n\r\n",
        ),
        "chunked twice",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_encoding_we_do_not_implement_is_refused() {
    for value in [
        &b"Transfer-Encoding: gzip\r\n"[..],
        &b"Transfer-Encoding: chunked, gzip\r\n"[..],
        &b"Transfer-Encoding: \r\n"[..],
        &b"Transfer-Encoding: ,chunked\r\n"[..],
    ] {
        let mut head = b"POST /echo HTTP/1.1\r\nHost: x\r\n".to_vec();
        head.extend_from_slice(value);
        head.extend_from_slice(b"\r\n");
        refused_and_not_smuggled(
            attack(&head, b"0\r\n\r\n"),
            &format!("{}", String::from_utf8_lossy(value).trim()),
        )
        .await;
    }
}

/// chunk-size is 1*HEXDIG. Anything else is a disagreement with whatever
/// proxy sits in front of us, and that disagreement is the smuggle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chunk_size_that_is_not_plain_hex_is_refused() {
    let addr = serve().await;
    for bad in ["+5", " 5", "5 ", "0x5", "-5", "\t5", "5\t"] {
        let mut request =
            b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        request.extend_from_slice(format!("{bad}\r\nhello\r\n0\r\n\r\n").as_bytes());
        request.extend_from_slice(HIDDEN);
        let got = once(addr, &request).await;
        assert!(
            !got.contains(SMUGGLED),
            "chunk size {bad:?} smuggled a request: {got}"
        );
        assert!(
            !got.starts_with("HTTP/1.1 200"),
            "chunk size {bad:?} was accepted: {got}"
        );
    }
}

/// Leading zeros are legal hex. Rejecting them would break real clients.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chunk_size_with_leading_zeros_is_served() {
    let addr = serve().await;
    let got = once(
        addr,
        b"POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n00005\r\nhello\r\n0\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    assert!(got.ends_with("hello"), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chunk_extension_past_the_line_budget_is_refused() {
    let addr = serve().await;
    let mut request =
        b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    request.extend_from_slice(format!("5;{}=1\r\nhello\r\n0\r\n\r\n", "a".repeat(4000)).as_bytes());
    request.extend_from_slice(HIDDEN);
    let got = once(addr, &request).await;
    assert!(!got.starts_with("HTTP/1.1 200"), "{got}");
    assert!(!got.contains(SMUGGLED), "{got}");
}

/// A short extension is legal and must still work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_short_chunk_extension_is_ignored_not_refused() {
    let addr = serve().await;
    let got = once(
        addr,
        b"POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n5;a=b\r\nhello\r\n0\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    assert!(got.ends_with("hello"), "{got}");
}

/// Trailers are consumed, not treated as the start of the next request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_hidden_in_the_trailers_is_not_served() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let mut request =
        b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n"
            .to_vec();
    // The hidden request sits in the trailer section, where a proxy that
    // stops at the zero chunk would not look.
    request.extend_from_slice(b"X-A: 1\r\nGET /missing HTTP/1.1\r\nHost: x\r\n\r\n");
    conn.send(&request).await;
    let first = conn.read_one(WAIT).await.expect("the echo response");
    assert_eq!(first.body_text(), "hello");
    let rest = conn.drain(Duration::from_secs(1)).await;
    let text = String::from_utf8_lossy(&rest);
    assert!(
        !text.contains(SMUGGLED),
        "a request in the trailer section was served: {text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trailers_past_the_budget_are_refused() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n")
        .await;
    // 16 KiB of trailers, twice the 8 KiB budget, as short lines: a per-read
    // buffer cap never sees these, only a running total does.
    // The server is expected to refuse part way through and close, so every
    // one of these writes is allowed to fail.
    for i in 0..256 {
        if !conn
            .send_lossy(format!("X-Pad-{i}: {}\r\n", "a".repeat(50)).as_bytes())
            .await
        {
            break;
        }
    }
    // Terminate the trailer block. Without this the test cannot tell a
    // refusal from a server that is simply still waiting, and "it hung"
    // would score as a pass. A server that has already refused will have
    // closed by now, so this write is allowed to fail.
    conn.send_lossy(b"\r\n").await;
    let bytes = conn.drain(Duration::from_secs(5)).await;
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert!(
        !text.contains("200 OK"),
        "16 KiB of trailers against an 8 KiB budget was served: {text}"
    );
    assert!(
        text.starts_with("HTTP/1.1 400") || text.is_empty(),
        "oversized trailers were neither refused nor dropped: {text}"
    );
}

/// A legitimate chunked request followed by a pipelined one. The boundary
/// has to land in exactly the right place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chunked_body_ends_where_the_next_request_starts() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let mut request =
        b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"
            .to_vec();
    request.extend_from_slice(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n");
    conn.send(&request).await;
    assert_eq!(conn.read_one(WAIT).await.expect("echo").body_text(), "hello world");
    assert_eq!(
        conn.read_one(WAIT).await.expect("pipelined get").body_text(),
        "Hello, World!"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_content_length_that_is_not_1digit_is_refused() {
    for bad in ["+6", "6 6", "0x6", "six", "", "-1", "1e3"] {
        let addr = serve().await;
        let request = format!("POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: {bad}\r\n\r\nhello!")
            .into_bytes();
        let got = once(addr, &request).await;
        assert!(
            !got.starts_with("HTTP/1.1 200"),
            "Content-Length {bad:?} was accepted: {got}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trace_with_a_body_is_refused() {
    let addr = serve().await;
    let got = once(
        addr,
        b"TRACE / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 400"), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_is_refused() {
    let addr = serve().await;
    let got = once(addr, b"CONNECT example.test:443 HTTP/1.1\r\nHost: example.test:443\r\n\r\n").await;
    assert!(got.starts_with("HTTP/1.1 400"), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_asterisk_target_is_only_for_options() {
    let addr = serve().await;
    let got = once(addr, b"GET * HTTP/1.1\r\nHost: x\r\n\r\n").await;
    assert!(got.starts_with("HTTP/1.1 400"), "GET * was accepted: {got}");
}
