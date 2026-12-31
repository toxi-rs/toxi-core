//! A WebTransport session hears about a shutdown and is closed within
//! `shutdown_timeout` either way, over real QUIC.
#![cfg(feature = "webtransport")]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use toxi_core::server::{Http3Server, ShutdownHandle};
use toxi_core::tls::TlsConfig;
use wtransport::{ClientConfig, Endpoint, VarInt};

fn certs() -> Option<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/certs");
    dir.join("cert.pem").exists().then_some(dir)
}

fn client(dir: &std::path::Path) -> Endpoint<wtransport::endpoint::endpoint_side::Client> {
    let mut roots = rustls::RootCertStore::empty();
    let pem = std::fs::read(dir.join("ca.pem")).unwrap();
    for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let mut tls = rustls::ClientConfig::builder_with_provider(toxi_core::tls::default_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    Endpoint::client(ClientConfig::builder().with_bind_default().with_custom_tls(tls).build()).unwrap()
}

async fn session(addr: SocketAddr, dir: &std::path::Path) -> (wtransport::Connection, Endpoint<wtransport::endpoint::endpoint_side::Client>) {
    let endpoint = client(dir);
    let url = format!("https://127.0.0.1:{}/s", addr.port());
    for _ in 0..50 {
        if let Ok(conn) = endpoint.connect(&url).await {
            return (conn, endpoint);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no session on {url}");
}

fn tls(dir: &std::path::Path) -> TlsConfig {
    TlsConfig::new(dir.join("cert.pem").to_str().unwrap(), dir.join("key.pem").to_str().unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_that_listens_for_the_stop_closes_at_once() {
    let Some(dir) = certs() else { return };
    let addr = std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let handle = ShutdownHandle::new();
    let server = Http3Server::new(toxi_core::Router::new())
        .shutdown_timeout(Duration::from_secs(20))
        .with_shutdown_handle(handle.clone())
        .webtransport("/s", |s| async move {
            s.stopping().await;
            s.close(7, "server going away");
        });
    let tls = tls(&dir);
    let listening = tokio::spawn(async move { server.listen_tls(addr, &tls).await });
    let (conn, _endpoint) = session(addr, &dir).await;

    let started = Instant::now();
    handle.shutdown();
    match tokio::time::timeout(Duration::from_secs(5), conn.closed()).await.expect("closed") {
        wtransport::error::ConnectionError::ApplicationClosed(close) => {
            assert_eq!(close.code(), VarInt::from_u32(7));
        }
        other => panic!("expected the handler's close, got {other:?}"),
    }
    tokio::time::timeout(Duration::from_secs(5), listening).await.expect("listen returned").unwrap().unwrap();
    assert!(started.elapsed() < Duration::from_secs(5), "waited {:?}", started.elapsed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_that_ignores_it_is_closed_at_the_timeout() {
    let Some(dir) = certs() else { return };
    let addr = std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let handle = ShutdownHandle::new();
    let server = Http3Server::new(toxi_core::Router::new())
        .shutdown_timeout(Duration::from_millis(300))
        .with_shutdown_handle(handle.clone())
        .webtransport("/s", |_s| async move {
            std::future::pending::<()>().await;
        });
    let tls = tls(&dir);
    let listening = tokio::spawn(async move { server.listen_tls(addr, &tls).await });
    let (conn, _endpoint) = session(addr, &dir).await;

    let started = Instant::now();
    handle.shutdown();
    tokio::time::timeout(Duration::from_secs(3), conn.closed()).await.expect("closed by the server");
    tokio::time::timeout(Duration::from_secs(3), listening).await.expect("listen returned").unwrap().unwrap();
    assert!(started.elapsed() < Duration::from_secs(2), "waited {:?}", started.elapsed());
}
