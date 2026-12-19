//! Size limits, idle timeouts and the connection cap. These are the
//! resource bounds, and they are the ones nobody notices breaking until a
//! server falls over.

use std::time::Duration;

use super::common::{once, serve, serve_with, Conn};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_head_past_64_kib_is_refused() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n").await;
    // 96 KiB of padding headers, well past the 64 KiB head budget.
    let line = format!("X-Pad: {}\r\n", "a".repeat(1000));
    let mut sent = 0usize;
    while sent < 96 * 1024 {
        if conn
            .socket
            .try_write(line.as_bytes())
            .map(|n| {
                sent += n;
                n
            })
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    let got = conn.read_one(Duration::from_secs(5)).await;
    match got {
        Ok(resp) => assert_eq!(resp.status, 400, "an oversized head was not refused"),
        // Dropping it outright is also acceptable; silently buffering is not.
        Err(e) => assert!(
            conn.closed,
            "an oversized head was neither refused nor dropped: {e}"
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_past_the_limit_is_refused_with_413() {
    let addr = serve_with(|s| s.with_body_limit(1024)).await;
    let got = once(
        addr,
        b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 4096\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 413"), "{got}");
}

/// The limit must hold for chunked too, where the size is not declared up
/// front. Without this a chunked upload walks straight past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chunked_body_past_the_limit_is_refused() {
    let addr = serve_with(|s| s.with_body_limit(1024)).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
        .await;
    let chunk = format!("400\r\n{}\r\n", "a".repeat(1024));
    for _ in 0..4 {
        if conn.socket.try_write(chunk.as_bytes()).is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let bytes = conn.drain(Duration::from_secs(3)).await;
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert!(
        text.starts_with("HTTP/1.1 413") || text.is_empty(),
        "a chunked body walked past the limit: {text}"
    );
    assert!(!text.contains("200 OK"), "{text}");
}

/// An oversized upload must be refused before the invitation to send it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_oversized_upload_is_refused_before_100_continue() {
    let addr = serve_with(|s| s.with_body_limit(16)).await;
    let got = once(
        addr,
        b"POST /echo HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 4096\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 413"), "{got}");
    assert!(!got.contains("100 Continue"), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_counted_body_is_dropped() {
    let addr = serve_with(|s| s.with_body_idle_timeout(Duration::from_millis(300))).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 4096\r\n\r\nab")
        .await;
    assert!(
        conn.closed_within(Duration::from_secs(5)).await,
        "a stalled counted body was held open"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_chunked_body_is_dropped() {
    let addr = serve_with(|s| s.with_body_idle_timeout(Duration::from_millis(300))).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhe")
        .await;
    assert!(
        conn.closed_within(Duration::from_secs(5)).await,
        "a stalled chunked body was held open"
    );
}

/// Slow but alive is not slowloris. This is the false positive guard on the
/// two tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_keeps_arriving_slowly_is_served() {
    let addr = serve_with(|s| s.with_body_idle_timeout(Duration::from_millis(400))).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 8\r\n\r\n")
        .await;
    for byte in b"abcdefgh" {
        tokio::time::sleep(Duration::from_millis(200)).await;
        conn.send(&[*byte]).await;
    }
    let got = conn.read_one(Duration::from_secs(3)).await.expect("response");
    assert_eq!(got.body_text(), "abcdefgh");
}

/// Slowloris on the request head. The head has an inter-read idle window of
/// 75 seconds and no total deadline, so a client dribbling a byte at a time
/// holds a connection for as long as it likes, bounded only by the 64 KiB
/// head budget. This test records that, it does not assert a fix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "documents the missing total head deadline; run with --ignored"]
async fn a_dribbling_head_holds_a_connection_open() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\n").await;
    let start = std::time::Instant::now();
    for i in 0..60 {
        conn.send(format!("X-P{i}").as_bytes()).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let held = start.elapsed();
    assert!(
        held >= Duration::from_secs(10),
        "connection closed after {held:?}"
    );
    assert!(
        !conn.closed,
        "server closed a dribbling head after {held:?}, which would be the fix"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_connection_cap_is_enforced_and_recovers() {
    let addr = serve_with(|s| s.max_connections(4)).await;
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(Conn::open(addr).await);
    }
    // Make each one busy so its permit is really held.
    for conn in held.iter_mut() {
        conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
        conn.read_one(Duration::from_secs(3)).await.expect("held connection");
    }

    let mut extra = Conn::open(addr).await;
    extra.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
    assert!(
        extra.closed_within(Duration::from_secs(3)).await,
        "the fifth connection was served past a cap of 4"
    );

    // Hand a permit back and the next connection must be served.
    held.pop();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut again = Conn::open(addr).await;
    again.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = again.read_one(Duration::from_secs(3)).await;
    assert!(
        got.is_ok(),
        "the server did not recover after a connection was released: {got:?}"
    );
}

/// Many idle keep-alive connections must not stop new ones being served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_keep_alive_connections_do_not_block_new_work() {
    let addr = serve().await;
    let mut idle = Vec::new();
    for _ in 0..64 {
        let mut conn = Conn::open(addr).await;
        conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
        conn.read_one(Duration::from_secs(3)).await.expect("warm up");
        idle.push(conn);
    }
    let mut fresh = Conn::open(addr).await;
    fresh.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = fresh
        .read_one(Duration::from_secs(3))
        .await
        .expect("a new connection behind 64 idle ones");
    assert_eq!(got.status, 200);
}

/// Opening a connection and sending nothing at all must not wedge anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn silent_connections_do_not_wedge_the_listener() {
    let addr = serve().await;
    let mut silent = Vec::new();
    for _ in 0..100 {
        silent.push(Conn::open(addr).await);
    }
    let mut fresh = Conn::open(addr).await;
    fresh.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = fresh
        .read_one(Duration::from_secs(3))
        .await
        .expect("a real request behind 100 silent connections");
    assert_eq!(got.status, 200);
}
