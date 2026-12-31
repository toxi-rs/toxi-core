//! A small HTTP/3 client over quinn and h3, for the HTTP/3 test files.
//! Needs the certificates from `tests/certs/make-certs.sh`.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Buf;
use rustls::{ClientConfig, RootCertStore};
use toxi_core::tls::TlsConfig;

pub fn certs_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/certs")
}

pub fn have_certs() -> bool {
    let ok = certs_dir().join("cert.pem").exists() && certs_dir().join("ca.pem").exists();
    if !ok {
        eprintln!("skipping: run tests/certs/make-certs.sh");
    }
    ok
}

pub fn tls() -> TlsConfig {
    let p = |n: &str| certs_dir().join(n).to_string_lossy().into_owned();
    TlsConfig::new(p("cert.pem"), p("key.pem"))
}

pub fn free_udp() -> SocketAddr {
    std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

pub fn client_config() -> ClientConfig {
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

pub type Sender = h3::client::SendRequest<h3_quinn::OpenStreams, bytes::Bytes>;

/// An open HTTP/3 connection. Closed explicitly, since the h3 driver task

/// would otherwise keep it alive.

pub struct Conn {
    pub _endpoint: quinn::Endpoint,
    pub quic: quinn::Connection,
    pub send: Sender,
}

impl Conn {
    pub async fn open(addr: SocketAddr) -> std::result::Result<Conn, String> {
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

    pub async fn get(&mut self, path: &str) -> std::result::Result<(u16, String), String> {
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

    pub fn close(self) {
        self.quic.close(0u32.into(), b"bye");
    }
}
