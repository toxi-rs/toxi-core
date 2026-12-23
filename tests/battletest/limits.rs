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

/// Slowloris on the request head. One byte every 50 ms never leaves a gap
/// the 75 second inter-read window could catch, so only the total deadline
/// ends this. The dribble stops short of the deadline so the 408 is not lost
/// to a reset from our own unread bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dribbling_head_is_cut_off_at_the_deadline() {
    let deadline = Duration::from_millis(600);
    let addr = serve_with(|s| s.with_head_timeout(deadline)).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\n").await;
    let start = std::time::Instant::now();
    while start.elapsed() < deadline.mul_f32(0.8) {
        conn.send(b"X").await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let got = conn.read_one(deadline * 3).await.expect("an answer to a dribbling head");
    let held = start.elapsed();
    assert_eq!(got.status, 408, "a dribbling head got {}", got.status);
    assert!(held < deadline * 3, "a dribbling head was held for {held:?}");
    assert!(
        conn.closed_within(Duration::from_secs(3)).await,
        "a dribbling head kept its connection after the 408"
    );
}

/// The false positive guard on the deadline. A real client on a bad link
/// sending a large header block is slow, not hostile, and has to be served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_head_arriving_slowly_is_served() {
    let addr = serve_with(|s| s.with_head_timeout(Duration::from_secs(3))).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n")
        .await;
    // 32 KiB of cookies and forwarding headers, a KiB at a time, 50 ms apart.
    let line = format!("X-Pad: {}\r\n", "a".repeat(1000));
    for _ in 0..32 {
        conn.send(line.as_bytes()).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    conn.send(b"\r\n").await;
    let got = conn
        .read_one(Duration::from_secs(5))
        .await
        .expect("a slow but legitimate head");
    assert_eq!(got.status, 200);
}

/// The deadline is for delivering a head, so a keep-alive connection
/// waiting between requests must not be on its clock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_keep_alive_connection_outlives_the_head_deadline() {
    let addr = serve_with(|s| s.with_head_timeout(Duration::from_millis(300))).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
    conn.read_one(Duration::from_secs(3)).await.expect("first response");
    tokio::time::sleep(Duration::from_secs(1)).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let got = conn
        .read_one(Duration::from_secs(3))
        .await
        .expect("a second request on an idle keep-alive connection");
    assert_eq!(got.status, 200);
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
