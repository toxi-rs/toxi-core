//! HTTP/3 bodies stream both ways, over real QUIC.
#![cfg(feature = "http3")]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes};
use http_body_util::BodyExt;
use toxi_core::server::Http3Server;
use toxi_core::{Body, Request, Response, Result, Router};

mod h3_support;
use h3_support::*;

/// Sends one chunk, waits, sends another.
async fn slow_stream() -> Result<Response> {
    let (tx, body) = Body::channel();
    tokio::spawn(async move {
        let _ = tx.send("first").await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        let _ = tx.send("second").await;
    });
    Ok(Response::new(http::Response::new(body)))
}

/// Answers as soon as the first chunk of the upload is in.
async fn first_chunk(req: Request) -> Result<Response> {
    let mut body = req.into_body();
    let first = loop {
        match body.frame().await {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    if !data.is_empty() {
                        break data;
                    }
                }
            }
            _ => return Ok(Response::text("nothing")),
        }
    };
    Ok(Response::text(format!("got {}", String::from_utf8_lossy(&first))))
}

/// Reads the whole body through an extractor, which holds it to the limit.
async fn count(toxi_core::RawBody(body): toxi_core::RawBody<Bytes>) -> Result<Response> {
    Ok(Response::text(body.len().to_string()))
}

async fn start() -> SocketAddr {
    let addr = free_udp();
    let tls = tls();
    let mut router = Router::new();
    router.get("/stream", slow_stream);
    router.post("/first", first_chunk);
    router.post("/count", count);
    tokio::spawn(async move { Http3Server::new(router).with_body_limit(1024).listen_tls(addr, &tls).await });
    for _ in 0..100 {
        if let Ok(conn) = Conn::open(addr).await {
            conn.close();
            return addr;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no HTTP/3 listener on {addr}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_response_goes_out_as_it_is_produced() {
    if !have_certs() {
        return;
    }
    let addr = start().await;
    let mut conn = Conn::open(addr).await.unwrap();
    let started = Instant::now();
    let req = http::Request::get("https://localhost/stream").body(()).unwrap();
    let mut stream = conn.send.send_request(req).await.unwrap();
    stream.finish().await.unwrap();
    let res = stream.recv_response().await.unwrap();
    assert_eq!(res.status(), 200);
    let mut chunk = tokio::time::timeout(Duration::from_secs(5), stream.recv_data())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first = chunk.copy_to_bytes(chunk.remaining());
    assert_eq!(&first[..], b"first");
    assert!(
        started.elapsed() < Duration::from_millis(600),
        "the first chunk waited for the whole body: {:?}",
        started.elapsed()
    );
    let mut rest = Vec::new();
    while let Some(mut c) = stream.recv_data().await.unwrap() {
        rest.extend_from_slice(&c.copy_to_bytes(c.remaining()));
    }
    assert_eq!(rest, b"second");
    conn.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_reads_the_upload_before_it_has_all_arrived() {
    if !have_certs() {
        return;
    }
    let addr = start().await;
    let mut conn = Conn::open(addr).await.unwrap();
    let req = http::Request::post("https://localhost/first").body(()).unwrap();
    let mut stream = conn.send.send_request(req).await.unwrap();
    stream.send_data(Bytes::from_static(b"hello")).await.unwrap();
    // the upload is still open: a server that buffers would never answer
    let res = tokio::time::timeout(Duration::from_secs(3), stream.recv_response())
        .await
        .expect("answered before the upload finished")
        .unwrap();
    assert_eq!(res.status(), 200);
    let mut body = Vec::new();
    while let Some(mut c) = stream.recv_data().await.unwrap() {
        body.extend_from_slice(&c.copy_to_bytes(c.remaining()));
    }
    assert_eq!(body, b"got hello");
    conn.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_body_limit_still_holds() {
    if !have_certs() {
        return;
    }
    let addr = start().await;
    let mut conn = Conn::open(addr).await.unwrap();
    for (size, want) in [(100usize, "200"), (4096, "413")] {
        let req = http::Request::post("https://localhost/count").body(()).unwrap();
        let mut stream = conn.send.send_request(req).await.unwrap();
        let _ = stream.send_data(Bytes::from(vec![b'x'; size])).await;
        let _ = stream.finish().await;
        let res = stream.recv_response().await.unwrap();
        assert_eq!(res.status().as_u16().to_string(), want, "{size} bytes");
    }
    conn.close();
}
