//! Memory bounds. Batching without a cap is a memory DoS: a client that
//! pipelines and never reads makes the server hold every response.
//!
//! These tests watch RSS while the load runs and fail the moment the cap is
//! crossed, rather than at the end. A test that only measures afterwards can
//! take the whole machine down with it first.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::common::{rss_bytes, serve, Conn};

const MIB: usize = 1024 * 1024;

/// Settle the allocator and get a baseline worth comparing against.
async fn baseline(addr: std::net::SocketAddr) -> usize {
    let mut conn = Conn::open(addr).await;
    for id in 0..8u32 {
        let request = format!("GET /blob?id={id}&size=65536 HTTP/1.1\r\nHost: x\r\n\r\n");
        conn.send(request.as_bytes()).await;
        conn.read_one(Duration::from_secs(5)).await.unwrap();
    }
    drop(conn);
    tokio::time::sleep(Duration::from_millis(300)).await;
    rss_bytes()
}

/// Sample RSS until told to stop, or until the cap is crossed.
fn watchdog(base: usize, cap: usize, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<usize> {
    std::thread::spawn(move || {
        let mut peak = 0usize;
        while !stop.load(Ordering::Relaxed) {
            let now = rss_bytes();
            let growth = now.saturating_sub(base);
            peak = peak.max(growth);
            if growth > cap {
                // Stop the client immediately so the box survives the report.
                stop.store(true, Ordering::Relaxed);
                return peak;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        peak.max(rss_bytes().saturating_sub(base))
    })
}

/// One connection, many large responses, nothing read. The server must
/// block on the socket, not accumulate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_pipelining_client_cannot_grow_the_server() {
    let addr = serve().await;
    let base = baseline(addr).await;
    let cap = 64 * MIB;
    let stop = Arc::new(AtomicBool::new(false));
    let watch = watchdog(base, cap, stop.clone());

    // 200 x 512 KiB is 100 MiB of responses nobody is reading.
    let mut conn = Conn::open(addr).await;
    for id in 0..200u32 {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let request = format!("GET /blob?id={id}&size=524288 HTTP/1.1\r\nHost: x\r\n\r\n");
        let write = tokio::time::timeout(Duration::from_millis(200), async {
            use tokio::io::AsyncWriteExt;
            conn.socket.write_all(request.as_bytes()).await
        })
        .await;
        // The server stops reading once its socket backs up. That is the
        // correct behaviour, and it is what makes this test terminate.
        if write.is_err() {
            break;
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let crossed = stop.load(Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
    let peak = watch.join().unwrap();
    drop(conn);

    assert!(
        !crossed,
        "RSS grew {} MiB over baseline while a client pipelined 100 MiB and read none of it; \
         the write buffer is unbounded",
        peak / MIB
    );
}

/// Many connections doing the same thing at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn many_silent_pipelining_clients_cannot_grow_the_server() {
    let addr = serve().await;
    let base = baseline(addr).await;
    let cap = 96 * MIB;
    let stop = Arc::new(AtomicBool::new(false));
    let watch = watchdog(base, cap, stop.clone());

    let mut conns = Vec::new();
    for _ in 0..32 {
        conns.push(Conn::open(addr).await);
    }
    // 32 x 16 x 256 KiB is 128 MiB.
    'outer: for _round in 0..16 {
        for conn in conns.iter_mut() {
            if stop.load(Ordering::Relaxed) {
                break 'outer;
            }
            let request = b"GET /blob?id=3&size=262144 HTTP/1.1\r\nHost: x\r\n\r\n";
            let write = tokio::time::timeout(Duration::from_millis(100), async {
                use tokio::io::AsyncWriteExt;
                conn.socket.write_all(request).await
            })
            .await;
            if write.is_err() {
                continue;
            }
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let crossed = stop.load(Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
    let peak = watch.join().unwrap();
    drop(conns);

    assert!(
        !crossed,
        "RSS grew {} MiB over baseline with 32 silent pipelining clients",
        peak / MIB
    );
}

/// A connection that handled one huge request must not keep the buffers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_hands_its_oversized_buffers_back() {
    let addr = serve().await;
    let base = baseline(addr).await;
    let mut conn = Conn::open(addr).await;

    for _ in 0..20 {
        let request = "GET /blob?id=1&size=2097152 HTTP/1.1\r\nHost: x\r\n\r\n";
        conn.send(request.as_bytes()).await;
        let got = conn.read_one(Duration::from_secs(20)).await.unwrap();
        assert_eq!(got.body.len(), 2 * MIB);
        // Small requests afterwards are what triggers the shrink.
        for id in 0..6u32 {
            let small = format!("GET /blob?id={id}&size=16 HTTP/1.1\r\nHost: x\r\n\r\n");
            conn.send(small.as_bytes()).await;
            conn.read_one(Duration::from_secs(5)).await.unwrap();
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let growth = rss_bytes().saturating_sub(base);
    assert!(
        growth < 64 * MIB,
        "RSS grew {} MiB over 20 rounds of a 2 MiB request followed by small ones",
        growth / MIB
    );
}

/// Opening and dropping connections must not leave anything behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn churning_connections_does_not_leak() {
    let addr = serve().await;
    let base = baseline(addr).await;
    for _ in 0..400 {
        let mut conn = Conn::open(addr).await;
        conn.send(b"GET /blob?id=1&size=4096 HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await;
        let _ = conn.read_one(Duration::from_secs(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let growth = rss_bytes().saturating_sub(base);
    assert!(
        growth < 32 * MIB,
        "RSS grew {} MiB over 400 short connections",
        growth / MIB
    );
}
