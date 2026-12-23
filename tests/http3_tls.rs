//! The HTTP/3 listener builds its own TLS config and names the crypto
//! provider rather than letting rustls infer one from crate features.
//!
//! This runs it on the provider that is not the default, where quinn,
//! tokio-rustls and rustls all have to agree on aws-lc-rs and ring is out
//! of the build:
//! `cargo test --no-default-features --features http3,tls-aws-lc --test http3_tls`

#![cfg(feature = "http3")]

use std::path::PathBuf;

fn certs_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("battletest/certs")
}

#[test]
fn the_listener_configures_tls_whichever_provider_is_compiled_in() {
    let dir = certs_dir();
    if !dir.join("cert.pem").exists() {
        eprintln!("skipping: run battletest/make-certs.sh");
        return;
    }
    let cert = std::fs::read_to_string(dir.join("cert.pem")).expect("cert");
    let key = std::fs::read_to_string(dir.join("key.pem")).expect("key");

    let config = toxi_core::server::http3_server::create_tls_config(&cert, &key)
        .expect("http3 tls config");

    assert_eq!(config.alpn_protocols, vec![b"h3".to_vec()]);
}

/// The TCP half of `listen_h3` is a real `SecureServer`, so a port it
/// cannot have is an error out of `listen_h3` rather than a log line.
#[tokio::test]
async fn a_bind_failure_on_the_tcp_half_is_returned() {
    let dir = certs_dir();
    if !dir.join("cert.pem").exists() {
        eprintln!("skipping: run battletest/make-certs.sh");
        return;
    }
    let cert = std::fs::read_to_string(dir.join("cert.pem")).expect("cert");
    let key = std::fs::read_to_string(dir.join("key.pem")).expect("key");

    // No SO_REUSEPORT on either side, so the second bind is refused.
    let held = std::net::TcpListener::bind("127.0.0.1:0").expect("hold a port");
    let addr = held.local_addr().expect("port");

    async fn hello() -> toxi_core::Result<toxi_core::Response> {
        Ok(toxi_core::Response::text("hi"))
    }
    let mut router = toxi_core::Router::new();
    router.get("/", hello);

    #[allow(deprecated)]
    let serving = toxi_core::Server::new(router)
        .reuse_port(false)
        .listen_h3(addr, &cert, &key);

    let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), serving)
        .await
        .expect("listen_h3 returned rather than serving on a port it does not have");
    assert!(outcome.is_err(), "expected a bind error, got {outcome:?}");
}

/// A certificate was handed in, so the TCP half speaks TLS: the handshake
/// completes against the CA that signed it and ALPN lands on h2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_tcp_half_serves_tls_not_cleartext() {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};
    use tokio_rustls::TlsConnector;

    let dir = certs_dir();
    if !dir.join("cert.pem").exists() {
        eprintln!("skipping: run battletest/make-certs.sh");
        return;
    }
    let cert = std::fs::read_to_string(dir.join("cert.pem")).expect("cert");
    let key = std::fs::read_to_string(dir.join("key.pem")).expect("key");

    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let addr = probe.local_addr().expect("port");
    drop(probe);

    async fn hello() -> toxi_core::Result<toxi_core::Response> {
        Ok(toxi_core::Response::text("hi"))
    }
    let mut router = toxi_core::Router::new();
    router.get("/", hello);

    tokio::spawn(async move {
        #[allow(deprecated)]
        let _ = toxi_core::Server::new(router)
            .listen_h3(addr, &cert, &key)
            .await;
    });
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mut roots = RootCertStore::empty();
    let pem = std::fs::read(dir.join("ca.pem")).expect("ca");
    for c in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(c.expect("ca cert")).expect("add ca");
    }
    let mut config = ClientConfig::builder_with_provider(toxi_core::tls::default_provider())
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    let tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let name = ServerName::try_from("localhost").expect("name");
    let stream = tokio::time::timeout(
        Duration::from_secs(5),
        TlsConnector::from(Arc::new(config)).connect(name, tcp),
    )
    .await
    .expect("handshake did not time out")
    .expect("handshake");

    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
}
