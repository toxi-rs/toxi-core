//! Streaming responses against a real socket, with a real client.
//!
//! Every one of these reads the response in pieces and watches the clock
//! while it does. A test that reads the whole response and then asserts on
//! it passes just as happily against a server that buffered the lot and
//! sent it at the end, which is how a buffering bug ships.
#![cfg(feature = "h1")]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use toxi_core::types::{Body, BodyError};
use toxi_core::{Response, Result, Router, Server};

/// Gap between events, long enough that a buffered response and a streamed
/// one are not a coin toss apart.
const TICK: Duration = Duration::from_millis(120);

async fn ticker() -> Result<Response> {
    let (tx, body) = Body::channel();
    tokio::spawn(async move {
        for name in ["one", "two", "three"] {
            if tx.send(format!("data: {name}\n\n")).await.is_err() {
                return;
            }
            tokio::time::sleep(TICK).await;
        }
    });
    Ok(Response::event_stream(body))
}

/// Chunks produced by `firehose`, so a test can see whether the producer
/// kept going after its reader left.
static PRODUCED: AtomicUsize = AtomicUsize::new(0);

async fn firehose() -> Result<Response> {
    let (tx, body) = Body::channel();
    tokio::spawn(async move {
        let chunk = vec![b'x'; 16 * 1024];
        for _ in 0..64 * 1024 {
            if tx.send(chunk.clone()).await.is_err() {
                return;
            }
            PRODUCED.fetch_add(1, Ordering::Relaxed);
        }
    });
    Ok(Response::stream("application/octet-stream", body))
}

async fn half_an_export() -> Result<Response> {
    let (tx, body) = Body::channel();
    tokio::spawn(async move {
        let _ = tx.send("row,one\n").await;
        tx.abort(BodyError::new("the export cursor went away")).await;
    });
    Ok(Response::stream("text/csv", body))
}

async fn serve() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let mut router = Router::new();
    router.get("/events", ticker);
    router.get("/firehose", firehose);
    router.get("/half", half_an_export);

    tokio::spawn(async move {
        let _ = Server::new(router).workers(1).listen(addr).await;
    });

    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    addr
}

async fn get(addr: SocketAddr, path: &str) -> tokio::net::TcpStream {
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
    socket.write_all(request.as_bytes()).await.unwrap();
    socket.flush().await.unwrap();
    socket
}

/// Read until `needle` shows up, giving up after `budget`. Returns how long
/// it took to arrive.
async fn wait_for(
    socket: &mut tokio::net::TcpStream,
    seen: &mut String,
    needle: &str,
    budget: Duration,
) -> Duration {
    let start = Instant::now();
    let mut buf = [0u8; 4096];
    while !seen.contains(needle) {
        let read = tokio::time::timeout(budget, socket.read(&mut buf)).await;
        match read {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => seen.push_str(&String::from_utf8_lossy(&buf[..n])),
            Ok(Err(e)) => panic!("read failed waiting for {needle:?}: {e}"),
            Err(_) => panic!("timed out waiting for {needle:?}; have {seen:?}"),
        }
    }
    assert!(seen.contains(needle), "never saw {needle:?}; have {seen:?}");
    start.elapsed()
}

#[tokio::test]
async fn sse_events_arrive_as_they_are_produced() {
    let addr = serve().await;
    let mut socket = get(addr, "/events").await;
    let mut seen = String::new();

    let to_head = wait_for(&mut socket, &mut seen, "\r\n\r\n", Duration::from_secs(5)).await;
    assert!(
        seen.contains("text/event-stream"),
        "wrong content type: {seen:?}"
    );
    assert!(
        seen.to_lowercase().contains("transfer-encoding: chunked"),
        "not chunked, so the length was known up front: {seen:?}"
    );
    // nginx buffers an event stream into nothing without this.
    assert!(
        seen.to_lowercase().contains("x-accel-buffering: no"),
        "proxy buffering not disabled: {seen:?}"
    );
    assert!(
        to_head < TICK,
        "the head waited on the body: {to_head:?} for three events {TICK:?} apart"
    );

    wait_for(&mut socket, &mut seen, "data: one", Duration::from_secs(5)).await;
    let start = Instant::now();
    wait_for(&mut socket, &mut seen, "data: three", Duration::from_secs(5)).await;
    let spread = start.elapsed();

    // Buffered, the last event lands in the same read as the first and this
    // is near zero. Streamed, it cannot be shorter than the two sleeps.
    assert!(
        spread >= TICK,
        "the whole stream arrived at once ({spread:?}), so it was buffered"
    );
}

#[tokio::test]
async fn an_abandoned_export_stops_producing() {
    let addr = serve().await;
    PRODUCED.store(0, Ordering::Relaxed);

    let mut socket = get(addr, "/firehose").await;
    let mut seen = String::new();
    wait_for(&mut socket, &mut seen, "\r\n\r\n", Duration::from_secs(5)).await;

    // Walk away mid-transfer, the way a browser tab closing does.
    drop(socket);

    // Let the write fail and the failure reach the producer.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let settled = PRODUCED.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let later = PRODUCED.load(Ordering::Relaxed);

    assert_eq!(
        settled, later,
        "producer still running {} chunks after the client left",
        later - settled
    );
    // 64k chunks of 16 KB is a gigabyte if nothing stops it.
    assert!(
        later < 4096,
        "produced {later} chunks ({} MB) for a client that left",
        later * 16 / 1024
    );
}

#[tokio::test]
async fn a_failed_body_does_not_look_complete() {
    let addr = serve().await;
    let mut socket = get(addr, "/half").await;

    let mut out = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut out)).await;
    let text = String::from_utf8_lossy(&out).to_string();

    assert!(text.contains("row,one"), "no first row: {text:?}");
    // The terminating chunk is the only thing that says "that was all of
    // it". A client that gets it treats a half export as a whole one.
    assert!(
        !text.ends_with("0\r\n\r\n"),
        "a failed body was terminated as if complete: {text:?}"
    );
}
