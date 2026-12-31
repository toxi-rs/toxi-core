//! Every listener tells a handler who it is talking to.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use toxi_core::{HttpVersion, PeerAddr, Response, Result, Router, Server};

async fn whoami(peer: PeerAddr) -> Result<Response> {
    Ok(Response::text(match peer.socket_addr() {
        Some(addr) => addr.to_string(),
        None if peer.is_unix() => "unix".to_string(),
        None => "none".to_string(),
    }))
}

fn router() -> Router {
    let mut router = Router::new();
    router.get("/", whoami);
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

async fn serve(version: HttpVersion) -> SocketAddr {
    let addr = free_port().await;
    let server = Server::new(router()).workers(1).with_http_version(version);
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
    up(addr).await;
    addr
}

/// One request on its own socket, answering with the body and the local
/// address the client used, which is what the server should report.
async fn h1(addr: SocketAddr) -> (String, SocketAddr) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let local = stream.local_addr().unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut out))
        .await
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&out).into_owned();
    let body = text.split("\r\n\r\n").nth(1).unwrap_or_default().to_string();
    (body, local)
}

#[tokio::test]
async fn http1_gets_the_client_address() {
    let addr = serve(HttpVersion::Http1).await;
    let (body, local) = h1(addr).await;
    assert_eq!(body, local.to_string());
}

#[tokio::test]
async fn http2_gets_the_client_address() {
    use http_body_util::BodyExt;
    let addr = serve(HttpVersion::Http2).await;
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let local = stream.local_addr().unwrap();
    let (mut send, conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(stream),
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    let request = http::Request::get("http://localhost/")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, local.to_string());
}

#[cfg(unix)]
#[tokio::test]
async fn a_unix_socket_says_unix() {
    let path = std::env::temp_dir().join(format!("toxi-peer-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let target = format!("unix:{}", path.display());
    tokio::spawn(async move {
        let _ = Server::new(router()).listen(target).await;
    });
    for _ in 0..200 {
        if path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut stream = tokio::net::UnixStream::connect(&path).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    stream.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    assert!(text.ends_with("\r\n\r\nunix"), "{text}");
}

#[tokio::test]
async fn tls_gets_the_client_address() {
    use std::sync::Arc;
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};
    use toxi_core::tls::{SecureServer, TlsConfig};

    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/certs");
    if !dir.join("cert.pem").exists() {
        eprintln!("skipping: run tests/certs/make-certs.sh");
        return;
    }
    let p = |n: &str| dir.join(n).display().to_string();
    let addr = free_port().await;
    let server: SecureServer<Router> = SecureServer::new(router())
        .with_tls(TlsConfig::new(p("cert.pem"), p("key.pem")))
        .with_http_version(HttpVersion::Http1)
        .with_workers(1);
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
    up(addr).await;

    let mut roots = RootCertStore::empty();
    let pem = std::fs::read(dir.join("ca.pem")).unwrap();
    for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let config = ClientConfig::builder_with_provider(toxi_core::tls::default_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let local = tcp.local_addr().unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    tls.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), tls.read_to_end(&mut out)).await;
    let text = String::from_utf8_lossy(&out);
    assert!(text.ends_with(&format!("\r\n\r\n{local}")), "{text}");
}
