//! WebTransport sessions over a real QUIC connection, with the wtransport
//! client on the other end.
//!
//! `cargo test --features webtransport --test webtransport`

#![cfg(feature = "webtransport")]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use toxi_core::server::webtransport::SessionClose;
use toxi_core::server::Http3Server;
use toxi_core::tls::TlsConfig;
use wtransport::{ClientConfig, Endpoint, VarInt};

fn certs() -> Option<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/certs");
    dir.join("cert.pem").exists().then_some(dir)
}

// The server binds 127.0.0.1, so clients dial that and not "localhost",
// which resolves to ::1 first on some machines. The cert carries both.
fn free_udp_port() -> SocketAddr {
    let sock = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    sock.local_addr().unwrap()
}

async fn hello() -> toxi_core::Result<toxi_core::Response> {
    Ok(toxi_core::Response::text("hi"))
}

/// Starts the server and returns its address plus what the session
/// handler saw when a session closed.
async fn serve(dir: &std::path::Path) -> (SocketAddr, mpsc::UnboundedReceiver<SessionClose>) {
    let addr = free_udp_port();
    let (closes_tx, closes) = mpsc::unbounded_channel();
    let closes_tx = Arc::new(closes_tx);

    let mut router = toxi_core::Router::new();
    router.get("/", hello);

    let tls = TlsConfig::new(
        dir.join("cert.pem").to_str().unwrap(),
        dir.join("key.pem").to_str().unwrap(),
    );
    let server = Http3Server::new(router)
        .webtransport("/session", move |s| {
            let closes_tx = closes_tx.clone();
            async move {
                let mut greet = s.open_uni().await.expect("open uni");
                greet.write_all(b"welcome").await.unwrap();
                greet.shutdown().await.unwrap();
                loop {
                    tokio::select! {
                        Some((mut send, mut recv)) = s.accept_bi() => {
                            tokio::spawn(async move {
                                let mut buf = Vec::new();
                                recv.read_to_end(&mut buf).await.unwrap();
                                send.write_all(&buf).await.unwrap();
                                send.shutdown().await.unwrap();
                            });
                        }
                        Some(mut recv) = s.accept_uni() => {
                            let mut buf = Vec::new();
                            recv.read_to_end(&mut buf).await.unwrap();
                            let mut out = s.open_uni().await.unwrap();
                            out.write_all(&buf.to_ascii_uppercase()).await.unwrap();
                            out.shutdown().await.unwrap();
                        }
                        Some(d) = s.recv_datagram() => {
                            s.send_datagram(d).unwrap();
                        }
                        close = s.closed() => {
                            let _ = closes_tx.send(close);
                            break;
                        }
                    }
                }
            }
        })
        .webtransport("/bye", |s| async move {
            // close once the client says something
            let _ = s.accept_uni().await;
            s.close(42, "done here");
            s.closed().await;
        });

    let tls_cfg = tls;
    tokio::spawn(async move { server.listen_tls(addr, &tls_cfg).await });
    (addr, closes)
}

fn client_tls(dir: &std::path::Path) -> rustls::ClientConfig {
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
    tls
}

fn client(dir: &std::path::Path) -> Endpoint<wtransport::endpoint::endpoint_side::Client> {
    let tls = client_tls(dir);
    let config = ClientConfig::builder().with_bind_default().with_custom_tls(tls).build();
    Endpoint::client(config).unwrap()
}

async fn connect(
    endpoint: &Endpoint<wtransport::endpoint::endpoint_side::Client>,
    url: &str,
) -> Result<wtransport::Connection, String> {
    // the listener comes up a moment after spawn
    let mut last = String::new();
    for _ in 0..50 {
        match endpoint.connect(url).await {
            Ok(conn) => return Ok(conn),
            Err(e) => last = e.to_string(),
        }
        if !last.contains("timed out") && !last.contains("refused") && !last.contains("closed") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(last)
}

async fn read_uni(conn: &wtransport::Connection) -> Vec<u8> {
    let mut recv = conn.accept_uni().await.expect("uni stream");
    let mut buf = Vec::new();
    recv.read_to_end(&mut buf).await.unwrap();
    buf
}

#[tokio::test]
async fn streams_datagrams_and_a_clean_close() {
    let Some(dir) = certs() else {
        eprintln!("skipping: run tests/certs/make-certs.sh");
        return;
    };
    let (addr, mut closes) = serve(&dir).await;
    let endpoint = client(&dir);
    let url = format!("https://127.0.0.1:{}/session", addr.port());
    let conn = tokio::time::timeout(Duration::from_secs(10), connect(&endpoint, &url))
        .await
        .expect("connect in time")
        .expect("session");

    // server opened a uni stream as soon as the session was up
    assert_eq!(read_uni(&conn).await, b"welcome");

    // bidirectional echo, a few at once
    let mut echoes = Vec::new();
    for i in 0..4 {
        let (mut send, mut recv) = conn.open_bi().await.unwrap().await.unwrap();
        echoes.push(tokio::spawn(async move {
            let msg = format!("message {i}");
            send.write_all(msg.as_bytes()).await.unwrap();
            send.finish().await.unwrap();
            let mut buf = Vec::new();
            recv.read_to_end(&mut buf).await.unwrap();
            assert_eq!(buf, msg.as_bytes());
        }));
    }
    for e in echoes {
        e.await.unwrap();
    }

    // uni in, uni back
    let mut up = conn.open_uni().await.unwrap().await.unwrap();
    up.write_all(b"shout this").await.unwrap();
    up.finish().await.unwrap();
    assert_eq!(read_uni(&conn).await, b"SHOUT THIS");

    // datagrams are lossy even on loopback in principle, so resend
    let mut echoed = None;
    for _ in 0..20 {
        conn.send_datagram(b"ping".as_slice()).unwrap();
        if let Ok(Ok(d)) = tokio::time::timeout(Duration::from_millis(200), conn.receive_datagram()).await {
            echoed = Some(d.payload());
            break;
        }
    }
    assert_eq!(echoed.as_deref(), Some(b"ping".as_slice()));

    conn.close(VarInt::from_u32(7), b"client leaving");
    let close = tokio::time::timeout(Duration::from_secs(5), closes.recv())
        .await
        .expect("server saw the close")
        .unwrap();
    assert_eq!(close.code, Some(7));
    assert_eq!(close.reason, "client leaving");
}

#[tokio::test]
async fn the_server_can_end_a_session() {
    let Some(dir) = certs() else { return };
    let (addr, _closes) = serve(&dir).await;
    let endpoint = client(&dir);
    let url = format!("https://127.0.0.1:{}/bye", addr.port());
    let conn = connect(&endpoint, &url).await.expect("session");
    let mut note = conn.open_uni().await.unwrap().await.unwrap();
    note.write_all(b"bye?").await.unwrap();
    note.finish().await.unwrap();
    let err = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await.expect("closed in time");
    match err {
        wtransport::error::ConnectionError::ApplicationClosed(close) => {
            assert_eq!(close.code(), VarInt::from_u32(42));
            assert_eq!(close.reason(), b"done here");
        }
        other => panic!("expected an application close, got {other:?}"),
    }
}

#[tokio::test]
async fn an_unknown_path_is_refused() {
    let Some(dir) = certs() else { return };
    let (addr, _closes) = serve(&dir).await;
    let endpoint = client(&dir);
    // wait for the listener through a path that works
    let ok = format!("https://127.0.0.1:{}/session", addr.port());
    drop(connect(&endpoint, &ok).await.expect("listener up"));
    let url = format!("https://127.0.0.1:{}/nowhere", addr.port());
    let refused = endpoint.connect(&url).await;
    assert!(refused.is_err(), "a session on an unregistered path came up");
}

#[tokio::test]
async fn plain_requests_still_reach_the_router() {
    use bytes::Buf;
    let Some(dir) = certs() else { return };
    let (addr, _closes) = serve(&dir).await;

    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(client_tls(&dir)).unwrap();
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));
    let mut conn = None;
    for _ in 0..50 {
        if let Ok(c) = endpoint.connect(addr, "localhost").unwrap().await {
            conn = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (mut driver, mut send) = h3::client::new(h3_quinn::Connection::new(conn.expect("quic")))
        .await
        .unwrap();
    tokio::spawn(async move { futures_util::future::poll_fn(|cx| driver.poll_close(cx)).await });

    let req = http::Request::get(format!("https://localhost:{}/", addr.port())).body(()).unwrap();
    let mut stream = send.send_request(req).await.unwrap();
    stream.finish().await.unwrap();
    let res = stream.recv_response().await.unwrap();
    assert_eq!(res.status(), 200);
    let mut body = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await.unwrap() {
        body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    assert_eq!(body, b"hi");
}
