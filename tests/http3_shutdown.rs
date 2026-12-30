//! HTTP/3 graceful shutdown and the connection cap, over real QUIC.
//! Needs the certificates from `tests/certs/make-certs.sh`.
#![cfg(feature = "http3")]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Buf;
use rustls::{ClientConfig, RootCertStore};
use toxi_core::server::Http3Server;
use toxi_core::tls::TlsConfig;
use toxi_core::{Response, Result, Router};

fn certs_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/certs")
}

fn have_certs() -> bool {
    let ok = certs_dir().join("cert.pem").exists() && certs_dir().join("ca.pem").exists();
    if !ok {
        eprintln!("skipping: run tests/certs/make-certs.sh");
    }
    ok
}

fn tls() -> TlsConfig {
    let p = |n: &str| certs_dir().join(n).to_string_lossy().into_owned();
    TlsConfig::new(p("cert.pem"), p("key.pem"))
}

async fn fast() -> Result<Response> {
    Ok(Response::text("fast"))
}

async fn slow() -> Result<Response> {
    tokio::time::sleep(Duration::from_millis(400)).await;
    Ok(Response::text("done"))
}

fn router() -> Router {
    let mut router = Router::new();
    router.get("/fast", fast);
    router.get("/slow", slow);
    router
}

fn free_udp() -> SocketAddr {
    std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

fn client_config() -> ClientConfig {
    let mut roots = RootCertStore::empty();
    let pem = std::fs::read(certs_dir().join("ca.pem")).unwrap();
    for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let mut config = ClientConfig::builder_with_provider(toxi_core::tls::default_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h3".to_vec()];
    config
}

type Sender = h3::client::SendRequest<h3_quinn::OpenStreams, bytes::Bytes>;

/// An open HTTP/3 connection. Closed explicitly, since the h3 driver task
/// would otherwise keep it alive.
struct Conn {
    _endpoint: quinn::Endpoint,
    quic: quinn::Connection,
    send: Sender,
}

impl Conn {
    async fn open(addr: SocketAddr) -> std::result::Result<Conn, String> {
        let quic = quinn::crypto::rustls::QuicClientConfig::try_from(Arc::new(client_config()))
            .map_err(|e| e.to_string())?;
        let mut endpoint =
            quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).map_err(|e| e.to_string())?;
        endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(quic)));
        let connecting = endpoint.connect(addr, "localhost").map_err(|e| e.to_string())?;
        let conn = tokio::time::timeout(Duration::from_secs(3), connecting)
            .await
            .map_err(|_| "handshake timed out".to_string())?
            .map_err(|e| e.to_string())?;
        let (mut driver, send) = h3::client::new(h3_quinn::Connection::new(conn.clone()))
            .await
            .map_err(|e| e.to_string())?;
        tokio::spawn(async move {
            let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
        });
        Ok(Conn { _endpoint: endpoint, quic: conn, send })
    }

    async fn get(&mut self, path: &str) -> std::result::Result<(u16, String), String> {
        let request = http::Request::get(format!("https://localhost{path}")).body(()).unwrap();
        let attempt = async {
            let mut stream = self.send.send_request(request).await.map_err(|e| e.to_string())?;
            stream.finish().await.map_err(|e| e.to_string())?;
            let response = stream.recv_response().await.map_err(|e| e.to_string())?;
            let mut body = Vec::new();
            while let Some(mut chunk) = stream.recv_data().await.map_err(|e| e.to_string())? {
                body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
            }
            Ok((response.status().as_u16(), String::from_utf8_lossy(&body).into_owned()))
        };
        tokio::time::timeout(Duration::from_secs(5), attempt)
            .await
            .unwrap_or_else(|_| Err("timed out".into()))
    }

    fn close(self) {
        self.quic.close(0u32.into(), b"bye");
    }
}

async fn wait_until_up(addr: SocketAddr) {
    for _ in 0..100 {
        if let Ok(mut conn) = Conn::open(addr).await {
            if conn.get("/fast").await.is_ok() {
                conn.close();
                return;
            }
            conn.close();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the HTTP/3 listener never came up on {addr}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_in_flight_finishes_and_the_listener_returns() {
    if !have_certs() {
        return;
    }
    let addr = free_udp();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let tls = tls();
    let server = tokio::spawn(async move {
        Http3Server::new(router())
            .shutdown_timeout(Duration::from_secs(5))
            .with_shutdown_signal(async move {
                let _ = stopped.await;
            })
            .listen_tls(addr, &tls)
            .await
    });
    wait_until_up(addr).await;

    let mut conn = Conn::open(addr).await.expect("connect");
    let slow = tokio::spawn(async move { conn.get("/slow").await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.send(()).unwrap();

    assert_eq!(slow.await.unwrap(), Ok((200, "done".to_string())));

    let outcome = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("listen returned once the request finished")
        .unwrap();
    assert!(outcome.is_ok(), "{outcome:?}");

    assert!(Conn::open(addr).await.is_err(), "a new connection got in after shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_shutdown_timeout_bounds_the_wait() {
    if !have_certs() {
        return;
    }
    let addr = free_udp();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let tls = tls();
    let server = tokio::spawn(async move {
        Http3Server::new(router())
            .shutdown_timeout(Duration::from_millis(50))
            .with_shutdown_signal(async move {
                let _ = stopped.await;
            })
            .listen_tls(addr, &tls)
            .await
    });
    wait_until_up(addr).await;

    let mut conn = Conn::open(addr).await.expect("connect");
    let slow = tokio::spawn(async move { conn.get("/slow").await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = std::time::Instant::now();
    stop.send(()).unwrap();

    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("listen returned")
        .unwrap()
        .unwrap();
    // 50 ms of grace, then at most a second for the close to go out
    assert!(started.elapsed() < Duration::from_secs(2));
    let _ = slow.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_past_the_cap_is_refused() {
    if !have_certs() {
        return;
    }
    let addr = free_udp();
    let tls = tls();
    let server = tokio::spawn(async move {
        Http3Server::new(router()).max_connections(1).listen_tls(addr, &tls).await
    });
    wait_until_up(addr).await;

    // the probe's connection has to be gone before the cap is tested
    let mut first = None;
    for _ in 0..100 {
        if let Ok(mut conn) = Conn::open(addr).await {
            if conn.get("/fast").await.is_ok() {
                first = Some(conn);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let first = first.expect("the first connection never got in");

    let second = Conn::open(addr).await;
    assert!(second.is_err(), "a second connection got past a cap of one");

    first.close();
    let mut third_ok = false;
    for _ in 0..100 {
        if let Ok(mut conn) = Conn::open(addr).await {
            if conn.get("/fast").await == Ok((200, "fast".to_string())) {
                third_ok = true;
                conn.close();
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(third_ok, "closing the first connection did not free its place");
    server.abort();
}
