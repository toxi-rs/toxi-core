//! Stopping a server from the app, over real sockets: a future of its own,
//! or a handle that also reports when the drain is done.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use toxi_core::server::ShutdownHandle;
use toxi_core::{HttpVersion, Response, Result, Router, Server};

async fn slow() -> Result<Response> {
    tokio::time::sleep(Duration::from_millis(400)).await;
    Ok(Response::text("done"))
}

fn router() -> Router {
    let mut router = Router::new();
    router.get("/slow", slow);
    router
}

async fn free_port() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

async fn up(addr: SocketAddr) {
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing listening on {addr}");
}

async fn get_slow(addr: SocketAddr) -> String {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut out)).await;
    String::from_utf8_lossy(&out).into_owned()
}

async fn get_slow_h2(addr: SocketAddr) -> (u16, bytes::Bytes) {
    use http_body_util::BodyExt;
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut send, conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(stream),
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    let request = http::Request::get("http://localhost/slow")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    let status = response.status().as_u16();
    (status, response.into_body().collect().await.unwrap().to_bytes())
}

#[tokio::test]
async fn a_future_of_the_apps_own_stops_http1_after_the_request_in_flight() {
    let addr = free_port().await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(
        Server::new(router())
            .workers(1)
            .with_graceful_shutdown(async move {
                let _ = stopped.await;
            })
            .listen(addr),
    );
    up(addr).await;

    let slow = tokio::spawn(get_slow(addr));
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.send(()).unwrap();

    let answer = slow.await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("done"), "{answer}");
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("listen returned")
        .unwrap()
        .unwrap();
    assert!(tokio::net::TcpStream::connect(addr).await.is_err(), "still accepting");
}

#[tokio::test]
async fn a_handle_stops_http2_and_says_when_the_drain_is_done() {
    let addr = free_port().await;
    let handle = ShutdownHandle::new();
    let server = tokio::spawn(
        Server::new(router())
            .workers(1)
            .with_http_version(HttpVersion::Http2)
            .with_shutdown_handle(handle.clone())
            .listen(addr),
    );
    up(addr).await;

    let slow = tokio::spawn(get_slow_h2(addr));
    tokio::time::sleep(Duration::from_millis(100)).await;
    handle.shutdown();

    tokio::time::timeout(Duration::from_millis(200), handle.stopping())
        .await
        .expect("stopping resolves at once");
    assert!(!handle.is_stopped(), "stopped before the request in flight finished");

    tokio::time::timeout(Duration::from_secs(3), handle.stopped())
        .await
        .expect("stopped resolves once the drain is done");
    let (status, body) = slow.await.unwrap();
    assert_eq!((status, &body[..]), (200, &b"done"[..]));
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn one_handle_stops_a_tls_listener_too() {
    use toxi_core::tls::{SecureServer, TlsConfig};
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/certs");
    if !dir.join("cert.pem").exists() {
        eprintln!("skipping: run tests/certs/make-certs.sh");
        return;
    }
    let p = |n: &str| dir.join(n).display().to_string();
    let addr = free_port().await;
    let handle = ShutdownHandle::new();
    let server = tokio::spawn(
        SecureServer::new(router())
            .with_tls(TlsConfig::new(p("cert.pem"), p("key.pem")))
            .with_workers(2)
            .with_shutdown_handle(handle.clone())
            .listen(addr),
    );
    up(addr).await;
    handle.shutdown();
    tokio::time::timeout(Duration::from_secs(3), handle.stopped())
        .await
        .expect("the TLS listener stopped");
    server.await.unwrap().unwrap();
}
