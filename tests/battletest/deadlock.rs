//! The highest value tests in this harness.
//!
//! Every one of them sends a request and then sends NOTHING ELSE. If a
//! response only reaches the wire when more input turns up, a load generator
//! will never notice and an ordinary client hangs forever. A load generator
//! keeps the pipeline permanently full, which is exactly the condition that
//! hides this bug, so none is used here.

use std::time::Duration;

use super::common::{serve, serve_with, Conn, QUICK};

/// 2 seconds is a long time for a loopback round trip. Anything slower than
/// this is not slow, it is stuck.
const WAIT: Duration = QUICK;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_get_is_answered_without_any_further_input() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = conn
        .read_one(WAIT)
        .await
        .expect("response never arrived; the server is holding unflushed bytes");
    assert_eq!(got.status, 200);
    assert_eq!(got.body_text(), "Hello, World!");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_head_response_is_flushed() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"HEAD /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = conn
        .read_response(WAIT, true)
        .await
        .expect("HEAD response never arrived");
    assert_eq!(got.status, 200);
    assert_eq!(got.content_length(), Some(13));
    assert!(got.body.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_error_response_is_flushed() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /missing HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = conn.read_one(WAIT).await.expect("404 never arrived");
    assert_eq!(got.status, 404);
}

/// A 5xx also turns keep-alive off, so this covers the error path and the
/// closing path at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_error_response_is_flushed() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /boom HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = conn.read_one(WAIT).await.expect("500 never arrived");
    assert_eq!(got.status, 500);
}

/// `refuse` writes through a different call site than the handler path. It
/// is the one most likely to be forgotten when flushing moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_request_is_flushed() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n")
        .await;
    let got = conn
        .read_one(WAIT)
        .await
        .expect("400 for a repeated Host never arrived");
    assert_eq!(got.status, 400);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_smuggling_refusal_is_flushed() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(
        b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\nTransfer-Encoding: chunked\r\n\r\n",
    )
    .await;
    let got = conn.read_one(WAIT).await.expect("400 never arrived");
    assert_eq!(got.status, 400);
}

/// `too_large` is a third write call site.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_413_is_flushed() {
    let addr = serve_with(|s| s.with_body_limit(16)).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 4000\r\n\r\n")
        .await;
    let got = conn.read_one(WAIT).await.expect("413 never arrived");
    assert_eq!(got.status, 413);
}

/// The interlock that matters most. The client will not send the body until
/// it has seen 100 Continue, and the server will not produce a response
/// until it has the body. Hold the 100 in a buffer and both sides wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_100_continue_reaches_the_client_before_the_body_is_sent() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\n")
        .await;

    let interim = conn
        .read_informational(WAIT)
        .await
        .expect("100 Continue never arrived; client and server are both waiting");
    assert_eq!(interim.status, 100);

    // Only now does a well behaved client send the body.
    conn.send(b"hello").await;
    let got = conn.read_one(WAIT).await.expect("200 never arrived");
    assert_eq!(got.status, 200);
    assert_eq!(got.body_text(), "hello");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_close_response_is_flushed_before_the_close() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await;
    let got = conn.read_one(WAIT).await.expect("response never arrived");
    assert_eq!(got.status, 200);
    assert_eq!(got.body_text(), "Hello, World!");
    assert_eq!(got.header("connection"), Some("close"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_204_is_flushed() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /nocontent HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = conn.read_one(WAIT).await.expect("204 never arrived");
    assert_eq!(got.status, 204);
    assert!(got.body.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cors_response_is_flushed() {
    use toxi_core::CorsConfig;
    let addr = serve_with(|s| s.with_cors(CorsConfig::default())).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\nOrigin: http://example.test\r\n\r\n")
        .await;
    let got = conn.read_one(WAIT).await.expect("CORS response never arrived");
    assert_eq!(got.status, 200);
}

/// Three sequential round trips with real client think time between them.
/// A server that only flushes when the next request lands will answer the
/// first and then stall.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_keep_alive_round_trip_completes_on_its_own() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    for id in 0..3u32 {
        let request = format!("GET /blob?id={id}&size=40 HTTP/1.1\r\nHost: x\r\n\r\n");
        conn.send(request.as_bytes()).await;
        let got = conn
            .read_one(WAIT)
            .await
            .unwrap_or_else(|e| panic!("round trip {id} never completed: {e}"));
        assert_eq!(got.status, 200);
        assert_eq!(got.body_text(), super::common::pattern(id, 40));
        // Client think time. Nothing is on the wire in either direction.
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

/// A request that arrives in two writes, which is what a real client with a
/// small MTU or a proxy in front looks like.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_request_is_still_answered_promptly() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHo").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    conn.send(b"st: x\r\n\r\n").await;
    let got = conn.read_one(WAIT).await.expect("response never arrived");
    assert_eq!(got.status, 200);
}

/// The nastiest shape: a whole request followed by the first half of the
/// next one. The first response must not wait for the second request to
/// finish arriving.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_half_sent_follow_up_does_not_hold_the_first_response() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /blob?id=1&size=32 HTTP/1.1\r\nHost: x\r\n\r\nGET /blob?id=2&size=32 HTTP/1.1\r\nHost:")
        .await;
    let first = conn
        .read_one(WAIT)
        .await
        .expect("the first response was held waiting for the second request");
    assert_eq!(first.body_text(), super::common::pattern(1, 32));

    conn.send(b" x\r\n\r\n").await;
    let second = conn.read_one(WAIT).await.expect("second response never arrived");
    assert_eq!(second.body_text(), super::common::pattern(2, 32));
}

/// A chunked upload that trickles in. The response has to follow the final
/// chunk without any further input.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chunked_upload_gets_its_response_after_the_last_chunk() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
        .await;
    tokio::time::sleep(Duration::from_millis(40)).await;
    conn.send(b"5\r\nhello\r\n").await;
    tokio::time::sleep(Duration::from_millis(40)).await;
    conn.send(b"0\r\n\r\n").await;
    let got = conn.read_one(WAIT).await.expect("response never arrived");
    assert_eq!(got.body_text(), "hello");
}

/// A body larger than any plausible write buffer, on one request, with the
/// client sending nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_single_response_is_fully_flushed() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /blob?id=9&size=1048576 HTTP/1.1\r\nHost: x\r\n\r\n")
        .await;
    let got = conn
        .read_response(Duration::from_secs(10), false)
        .await
        .expect("1 MiB response never completed");
    assert_eq!(got.status, 200);
    assert_eq!(got.body.len(), 1024 * 1024);
    assert_eq!(got.body_text(), super::common::pattern(9, 1024 * 1024));
}
