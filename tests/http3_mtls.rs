//! Client certificates over HTTP/3: a real QUIC handshake, accepted and
//! refused, with the certificates from `tests/certs/make-certs.sh`.
#![cfg(feature = "http3")]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Buf;
use rustls::pki_types::PrivateKeyDer;
use rustls::{ClientConfig, RootCertStore};
use toxi_core::server::http3_server::create_tls_config_with_client_auth;
use toxi_core::server::Http3Server;
use toxi_core::tls::{ClientAuth, PeerIdentity, TlsConfig};
use toxi_core::{Response, Result, Router};

fn certs_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/certs")
}

fn have_certs() -> bool {
    let ok = certs_dir().join("client.pem").exists() && certs_dir().join("stranger.pem").exists();
    if !ok {
        eprintln!("skipping: run tests/certs/make-certs.sh");
    }
    ok
}

fn path(name: &str) -> String {
    certs_dir().join(name).display().to_string()
}

async fn whoami(peer: PeerIdentity) -> Result<Response> {
    Ok(Response::text(peer.common_name().unwrap_or_else(|| "none".into())))
}

async fn open_route() -> Result<Response> {
    Ok(Response::text("open"))
}

fn router() -> Router {
    let mut router = Router::new();
    router.get("/whoami", whoami);
    router.get("/open", open_route);
    router
}

fn free_udp() -> SocketAddr {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap()
}

/// Start an HTTP/3 listener off a TlsConfig, client certificate required
/// or only requested.
async fn serve(required: bool) -> SocketAddr {
    let addr = free_udp();
    let base = TlsConfig::new(path("cert.pem"), path("key.pem"));
    let tls = if required {
        base.require_client_auth(path("ca.pem"))
    } else {
        base.request_client_auth(path("ca.pem"))
    };
    tokio::spawn(async move {
        let _ = Http3Server::new(router()).listen_tls(addr, &tls).await;
    });
    wait_until_up(addr).await;
    addr
}

/// A known good client succeeds once the endpoint is listening.
async fn wait_until_up(addr: SocketAddr) {
    for _ in 0..100 {
        if get(addr, client(Some(("client.pem", "client-key.pem"))), "/open").await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the HTTP/3 listener never came up on {addr}");
}

fn client(identity: Option<(&str, &str)>) -> ClientConfig {
    let mut roots = RootCertStore::empty();
    let pem = std::fs::read(certs_dir().join("ca.pem")).unwrap();
    for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let builder = ClientConfig::builder_with_provider(toxi_core::tls::default_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots);
    let mut config = match identity {
        None => builder.with_no_client_auth(),
        Some((cert, key)) => {
            let cert_pem = std::fs::read(certs_dir().join(cert)).unwrap();
            let chain = rustls_pemfile::certs(&mut cert_pem.as_slice())
                .map(|c| c.unwrap())
                .collect();
            let key_pem = std::fs::read(certs_dir().join(key)).unwrap();
            let key: PrivateKeyDer<'static> =
                rustls_pemfile::private_key(&mut key_pem.as_slice()).unwrap().unwrap();
            builder.with_client_auth_cert(chain, key).unwrap()
        }
    };
    config.alpn_protocols = vec![b"h3".to_vec()];
    config
}

/// One GET over a fresh QUIC connection: status and body, or why not.
async fn get(
    addr: SocketAddr,
    config: ClientConfig,
    path: &str,
) -> std::result::Result<(u16, String), String> {
    let attempt = async {
        let quic = quinn::crypto::rustls::QuicClientConfig::try_from(Arc::new(config))
            .map_err(|e| e.to_string())?;
        let mut endpoint =
            quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).map_err(|e| e.to_string())?;
        endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(quic)));
        let conn = endpoint
            .connect(addr, "localhost")
            .map_err(|e| e.to_string())?
            .await
            .map_err(|e| e.to_string())?;

        let (mut driver, mut send) = h3::client::new(h3_quinn::Connection::new(conn))
            .await
            .map_err(|e| e.to_string())?;
        tokio::spawn(async move {
            let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
        });

        let request = http::Request::get(format!("https://localhost{path}"))
            .body(())
            .unwrap();
        let mut stream = send.send_request(request).await.map_err(|e| e.to_string())?;
        stream.finish().await.map_err(|e| e.to_string())?;
        let response = stream.recv_response().await.map_err(|e| e.to_string())?;
        let mut body = Vec::new();
        while let Some(mut chunk) = stream.recv_data().await.map_err(|e| e.to_string())? {
            body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
        }
        Ok((response.status().as_u16(), String::from_utf8_lossy(&body).into_owned()))
    };
    match tokio::time::timeout(Duration::from_secs(5), attempt).await {
        Ok(outcome) => outcome,
        Err(_) => Err("timed out".into()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_the_ca_signed_gets_in_and_is_named() {
    if !have_certs() {
        return;
    }
    let addr = serve(true).await;
    let (status, body) = get(addr, client(Some(("client.pem", "client-key.pem"))), "/whoami")
        .await
        .expect("served");
    assert_eq!(status, 200);
    assert_eq!(body, "toxi-test-client");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_with_no_certificate_is_refused() {
    if !have_certs() {
        return;
    }
    let addr = serve(true).await;
    let outcome = get(addr, client(None), "/open").await;
    assert!(outcome.is_err(), "served without a certificate: {outcome:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_certificate_from_another_ca_is_refused() {
    if !have_certs() {
        return;
    }
    let addr = serve(true).await;
    let outcome = get(addr, client(Some(("stranger.pem", "stranger-key.pem"))), "/open").await;
    assert!(outcome.is_err(), "served a stranger: {outcome:?}");
}

/// Requested, not required: anonymous is served, and a handler wanting an
/// identity answers 401.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requested_certificate_lets_an_anonymous_caller_through() {
    if !have_certs() {
        return;
    }
    let addr = serve(false).await;

    assert_eq!(get(addr, client(None), "/open").await.expect("served").0, 200);
    assert_eq!(get(addr, client(None), "/whoami").await.expect("served").0, 401);
    let (status, body) = get(addr, client(Some(("client.pem", "client-key.pem"))), "/whoami")
        .await
        .expect("served");
    assert_eq!((status, body.as_str()), (200, "toxi-test-client"));

    let stranger = get(addr, client(Some(("stranger.pem", "stranger-key.pem"))), "/open").await;
    assert!(stranger.is_err(), "a stranger's certificate still has to verify: {stranger:?}");
}

/// The PEM-text path carries the same client auth.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pem_config_checks_client_certificates_too() {
    if !have_certs() {
        return;
    }
    let cert = std::fs::read_to_string(certs_dir().join("cert.pem")).unwrap();
    let key = std::fs::read_to_string(certs_dir().join("key.pem")).unwrap();
    let auth = ClientAuth { ca_path: path("ca.pem"), required: true };
    let config = create_tls_config_with_client_auth(&cert, &key, &auth).expect("config");
    assert_eq!(config.alpn_protocols, vec![b"h3".to_vec()]);

    let addr = free_udp();
    tokio::spawn(async move {
        let _ = Http3Server::new(router()).listen(addr, config).await;
    });
    wait_until_up(addr).await;

    let (_, body) = get(addr, client(Some(("client.pem", "client-key.pem"))), "/whoami")
        .await
        .expect("served");
    assert_eq!(body, "toxi-test-client");
    assert!(get(addr, client(None), "/open").await.is_err());
}
