//! The TLS listener is a separate code path from the h1 codec and from
//! `tune_h2`: it runs bare hyper out of src/tls.rs.

use std::sync::Arc;
use std::time::Duration;

use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;
use toxi_core::{HttpVersion, Router};

use super::common::{free_port, router};

fn certs_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("battletest/certs")
}

fn have_certs() -> bool {
    certs_dir().join("cert.pem").exists() && certs_dir().join("key.pem").exists()
}

async fn serve_tls(version: HttpVersion) -> std::net::SocketAddr {
    use toxi_core::tls::{SecureServer, TlsConfig};
    let addr = free_port().await;
    let dir = certs_dir();
    let tls = TlsConfig::new(
        dir.join("cert.pem").display().to_string(),
        dir.join("key.pem").display().to_string(),
    );
    let server: SecureServer<Router> = SecureServer::new(router())
        .with_tls(tls)
        .with_http_version(version);
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    addr
}

/// Offer `alpn` and report what the server picked. Panics on a refused
/// handshake: use `try_negotiate` where a refusal is a valid outcome.
async fn negotiate(addr: std::net::SocketAddr, alpn: &[&str]) -> Option<String> {
    try_negotiate(addr, alpn)
        .await
        .unwrap_or_else(|e| panic!("TLS handshake failed: {e}"))
}

/// Like `negotiate`, but lets the caller see a refused handshake.
async fn try_negotiate(addr: std::net::SocketAddr, alpn: &[&str]) -> Result<Option<String>, String> {
    let mut roots = RootCertStore::empty();
    let pem = std::fs::read(certs_dir().join("ca.pem")).unwrap();
    for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let mut config = ClientConfig::builder_with_provider(toxi_core::tls::default_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|p| p.as_bytes().to_vec()).collect();

    let connector = TlsConnector::from(Arc::new(config));
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = ServerName::try_from("localhost").unwrap();
    match tokio::time::timeout(Duration::from_secs(5), connector.connect(name, tcp)).await {
        Err(_) => Err("timed out".to_string()),
        Ok(Err(e)) => Err(e.to_string()),
        Ok(Ok(stream)) => Ok(stream
            .get_ref()
            .1
            .alpn_protocol()
            .map(|p| String::from_utf8_lossy(p).to_string())),
    }
}

/// A listener that speaks one version advertises that one. An h2 client
/// refuses a handshake that offers nothing, and gRPC over TLS depends on
/// this: without h2 the call has nowhere to put its trailers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http2_tls_listener_advertises_h2_over_alpn() {
    if !have_certs() {
        eprintln!("no test certificate, skipping");
        return;
    }
    let addr = serve_tls(HttpVersion::Http2).await;
    let picked = negotiate(addr, &["h2"]).await;
    assert_eq!(
        picked.as_deref(),
        Some("h2"),
        "an HttpVersion::Http2 TLS listener negotiated {picked:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_auto_tls_listener_negotiates_h2() {
    if !have_certs() {
        return;
    }
    let addr = serve_tls(HttpVersion::Auto).await;
    assert_eq!(negotiate(addr, &["h2", "http/1.1"]).await.as_deref(), Some("h2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_auto_tls_listener_falls_back_to_http_1_1() {
    if !have_certs() {
        return;
    }
    let addr = serve_tls(HttpVersion::Auto).await;
    assert_eq!(
        negotiate(addr, &["http/1.1"]).await.as_deref(),
        Some("http/1.1")
    );
}

/// A client that offers only h2 against an HTTP/1.1 TLS listener should be
/// told no at the handshake, not handed an HTTP/1.1 connection it cannot
/// read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http1_tls_listener_does_not_claim_h2() {
    if !have_certs() {
        return;
    }
    let addr = serve_tls(HttpVersion::Http1).await;
    match try_negotiate(addr, &["h2"]).await {
        // rustls reports the server's no_application_protocol alert
        Err(e) => assert!(
            e.contains("NoApplicationProtocol"),
            "refused, but not over ALPN: {e}"
        ),
        Ok(picked) => assert_ne!(
            picked.as_deref(),
            Some("h2"),
            "an HTTP/1.1 listener agreed to h2"
        ),
    }
}

/// A TLS listener is the production one. Everything the cleartext server
/// does, it has to do too, or the hardened deployment is the weaker one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_tls_listener_applies_cors() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use toxi_core::router::CorsConfig;
    use toxi_core::tls::{SecureServer, TlsConfig};

    if !have_certs() {
        return;
    }

    let addr = free_port().await;
    let dir = certs_dir();
    let tls = TlsConfig::new(
        dir.join("cert.pem").display().to_string(),
        dir.join("key.pem").display().to_string(),
    );
    let mut cors = CorsConfig::default();
    cors.allowed_origins = vec!["https://board.example".to_string()];

    let server: SecureServer<Router> = SecureServer::new(router())
        .with_tls(tls)
        .with_http_version(HttpVersion::Http1)
        .with_cors(cors)
        .with_body_idle_timeout(Duration::from_secs(2))
        .max_connections(64)
        .shutdown_timeout(Duration::from_secs(5));
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mut roots = RootCertStore::empty();
    let pem = std::fs::read(certs_dir().join("ca.pem")).unwrap();
    for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let mut config = ClientConfig::builder_with_provider(toxi_core::tls::default_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let connector = TlsConnector::from(Arc::new(config));
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = ServerName::try_from("localhost").unwrap();
    let mut stream = connector.connect(name, tcp).await.expect("handshake");

    stream
        .write_all(
            b"GET /hello HTTP/1.1\r\nHost: localhost\r\nOrigin: https://board.example\r\n\
              Connection: close\r\n\r\n",
        )
        .await
        .unwrap();
    let mut out = Vec::new();
    stream.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out).to_lowercase();

    assert!(
        text.contains("access-control-allow-origin: https://board.example"),
        "no CORS header on the TLS response: {text}"
    );
}
