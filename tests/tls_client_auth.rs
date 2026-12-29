//! Server side mTLS: a real handshake, accepted and refused.
//!
//! Certificates come from `tests/certs/make-certs.sh`: one CA signing the
//! listener's certificate and `client.pem`, and a second CA signing
//! `stranger.pem`, which stands for a certificate the listener's trust
//! root never signed.

use std::sync::Arc;
use std::time::Duration;

use tokio_rustls::rustls::pki_types::{PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;
use toxi_core::tls::{PeerIdentity, SecureServer, TlsConfig};
use toxi_core::{HttpVersion, Response, Result, Router};

async fn free_port() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

fn certs_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/certs")
}

fn have_certs() -> bool {
    certs_dir().join("client.pem").exists() && certs_dir().join("stranger.pem").exists()
}

fn path(name: &str) -> String {
    certs_dir().join(name).display().to_string()
}

/// Answers with whoever the handshake said the caller was.
async fn whoami(peer: PeerIdentity) -> Result<Response> {
    Ok(Response::text(peer.common_name().unwrap_or_else(|| "none".into())))
}

/// Answers anyone, certificate or not.
async fn open_route() -> Result<Response> {
    Ok(Response::text("open"))
}

/// Start a listener that requires, or merely requests, a client
/// certificate off the test CA.
async fn serve(required: bool) -> std::net::SocketAddr {
    let addr = free_port().await;
    let base = TlsConfig::new(path("cert.pem"), path("key.pem"));
    let tls = if required {
        base.require_client_auth(path("ca.pem"))
    } else {
        base.request_client_auth(path("ca.pem"))
    };

    let mut router = Router::new();
    router.get("/whoami", whoami);
    router.get("/open", open_route);

    let server: SecureServer<Router> = SecureServer::new(router)
        .with_tls(tls)
        .with_http_version(HttpVersion::Http1);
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

/// A client trusting the test CA, optionally presenting `identity`.
fn client(identity: Option<(&str, &str)>) -> ClientConfig {
    let mut roots = RootCertStore::empty();
    let pem = std::fs::read(certs_dir().join("ca.pem")).unwrap();
    for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let builder = ClientConfig::builder_with_provider(toxi_core::tls::default_provider())
        .with_safe_default_protocol_versions()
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
                rustls_pemfile::private_key(&mut key_pem.as_slice())
                    .unwrap()
                    .unwrap();
            builder.with_client_auth_cert(chain, key).unwrap()
        }
    };
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config
}

/// One GET over a fresh handshake. `Err` is a refused handshake or a
/// connection that died before the response.
async fn get(
    addr: std::net::SocketAddr,
    config: ClientConfig,
    path: &str,
) -> std::result::Result<String, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let tcp = tokio::net::TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
    let name = ServerName::try_from("localhost").unwrap();
    let connector = TlsConnector::from(Arc::new(config));
    let mut stream = match tokio::time::timeout(Duration::from_secs(5), connector.connect(name, tcp)).await {
        Err(_) => return Err("handshake timed out".into()),
        Ok(Err(e)) => return Err(e.to_string()),
        Ok(Ok(stream)) => stream,
    };

    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.map_err(|e| e.to_string())?;

    let mut buf = Vec::new();
    match tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut buf)).await {
        Err(_) => return Err("read timed out".into()),
        // A refusal can land on the write or the read, depending on when
        // the alert arrives, so both count as refused.
        Ok(Err(e)) => return Err(e.to_string()),
        Ok(Ok(_)) => {}
    }
    if buf.is_empty() {
        return Err("closed with no response".into());
    }
    Ok(String::from_utf8_lossy(&buf).to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_the_trust_root_signed_gets_in_and_is_named() {
    if !have_certs() {
        eprintln!("skipping: run tests/certs/make-certs.sh");
        return;
    }
    let addr = serve(true).await;
    let response = get(addr, client(Some(("client.pem", "client-key.pem"))), "/whoami")
        .await
        .expect("the handshake should have completed");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.ends_with("toxi-test-client"),
        "the handler should see the verified CN: {response}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_with_no_certificate_is_refused() {
    if !have_certs() {
        return;
    }
    let addr = serve(true).await;
    let outcome = get(addr, client(None), "/whoami").await;
    // The listener closes the handshake itself rather than serving an
    // unnamed caller: "received fatal alert: CertificateRequired".
    let refusal = outcome.expect_err("expected a refusal");
    assert!(refusal.contains("CertificateRequired"), "{refusal}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_certificate_from_another_ca_is_refused() {
    if !have_certs() {
        return;
    }
    let addr = serve(true).await;
    let outcome = get(addr, client(Some(("stranger.pem", "stranger-key.pem"))), "/whoami").await;
    let refusal = outcome.expect_err("expected a refusal");
    assert!(refusal.contains("UnknownCA"), "{refusal}");
}

/// Requested rather than required: no certificate is served, and the
/// handler that wanted one gets a 401 instead of a dead connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_optional_client_certificate_lets_an_anonymous_caller_through() {
    if !have_certs() {
        return;
    }
    let addr = serve(false).await;

    let open = get(addr, client(None), "/open").await.expect("served");
    assert!(open.starts_with("HTTP/1.1 200"), "{open}");

    let refused = get(addr, client(None), "/whoami").await.expect("served");
    assert!(refused.starts_with("HTTP/1.1 401"), "{refused}");

    let named = get(addr, client(Some(("client.pem", "client-key.pem"))), "/whoami")
        .await
        .expect("served");
    assert!(named.ends_with("toxi-test-client"), "{named}");
}
