//! Per-host TLS trust on the client, against a real TLS listener whose
//! certificate the public roots do not know.
#![cfg(feature = "client")]

use std::net::SocketAddr;
use std::time::Duration;

use toxi_core::client::{Client, ClientTls};
use toxi_core::tls::{SecureServer, TlsConfig};
use toxi_core::{Response, Result, Router};

fn certs() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/certs")
}

async fn hello() -> Result<Response> {
    Ok(Response::text("hi"))
}

/// A listener on the test certificate, which names localhost and 127.0.0.1.
async fn serve() -> Option<SocketAddr> {
    if !certs().join("cert.pem").exists() {
        eprintln!("skipping: run tests/certs/make-certs.sh");
        return None;
    }
    let p = |n: &str| certs().join(n).display().to_string();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let mut router = Router::new();
    router.get("/", hello);
    let server = SecureServer::new(router)
        .with_tls(TlsConfig::new(p("cert.pem"), p("key.pem")))
        .with_workers(1);
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Some(addr)
}

async fn get(tls: ClientTls, url: String) -> std::result::Result<String, String> {
    let client = Client::builder().tls(tls).build().map_err(|e| e.to_string())?;
    let res = client.get(&url).send().await.map_err(|e| e.to_string())?;
    res.text().await.map_err(|e| e.to_string())
}

#[tokio::test]
async fn the_public_roots_refuse_a_private_certificate() {
    let Some(addr) = serve().await else { return };
    let port = addr.port();
    assert!(get(ClientTls::new(), format!("https://localhost:{port}/")).await.is_err());
}

#[tokio::test]
async fn a_ca_for_one_host_is_trusted_for_that_host_only() {
    let Some(addr) = serve().await else { return };
    let port = addr.port();
    let tls = || ClientTls::new().host_root_ca_pem("localhost", certs().join("ca.pem")).unwrap();
    assert_eq!(get(tls(), format!("https://localhost:{port}/")).await.as_deref(), Ok("hi"));
    // the same server under its other name is checked against the public roots
    assert!(get(tls(), format!("https://127.0.0.1:{port}/")).await.is_err());
}

#[tokio::test]
async fn skipping_verification_applies_to_the_named_host_only() {
    let Some(addr) = serve().await else { return };
    let port = addr.port();
    let tls = || ClientTls::new().danger_accept_invalid_certs_for_host("127.0.0.1");
    assert_eq!(get(tls(), format!("https://127.0.0.1:{port}/")).await.as_deref(), Ok("hi"));
    assert!(get(tls(), format!("https://localhost:{port}/")).await.is_err());
}
