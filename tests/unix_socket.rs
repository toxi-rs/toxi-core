//! Serving on a unix domain socket, over a real socket file.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use toxi_core::{HttpVersion, Response, Result, Router, Server};

async fn hello() -> Result<Response> {
    Ok(Response::text("over unix"))
}

fn router() -> Router {
    let mut router = Router::new();
    router.get("/", hello);
    router
}

/// A fresh path, short enough for sun_path's 108 bytes.
fn socket_path(tag: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("toxi-{}-{tag}-{n}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

async fn wait_for(path: &Path) {
    for _ in 0..200 {
        if UnixStream::connect(path).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing listening on {}", path.display());
}

fn spawn(server: Server<Router>, addr: String) {
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
}

async fn get(path: &Path) -> String {
    let mut stream = UnixStream::connect(path).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut out))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8_lossy(&out).into_owned()
}

async fn get_h2(path: &Path) -> (http::StatusCode, bytes::Bytes) {
    use http_body_util::BodyExt;
    let stream = UnixStream::connect(path).await.unwrap();
    let (mut send, conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(stream),
    )
    .await
    .expect("h2 handshake over the unix socket");
    tokio::spawn(conn);
    let request = http::Request::get("http://localhost/")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, body)
}

#[tokio::test]
async fn http_1_1_is_served_on_a_unix_prefix() {
    let path = socket_path("h1");
    spawn(Server::new(router()), format!("unix:{}", path.display()));
    wait_for(&path).await;

    let text = get(&path).await;
    assert!(text.starts_with("HTTP/1.1 200"), "{text:?}");
    assert!(text.ends_with("over unix"), "{text:?}");
}

#[tokio::test]
async fn a_path_works_as_the_address() {
    let path = socket_path("path");
    let server = Server::new(router());
    let p = path.clone();
    tokio::spawn(async move {
        let _ = server.listen(p.as_path()).await;
    });
    wait_for(&path).await;
    assert!(get(&path).await.ends_with("over unix"));
}

#[tokio::test]
async fn h2_is_served_with_prior_knowledge() {
    let path = socket_path("h2");
    spawn(
        Server::new(router()).with_http_version(HttpVersion::Http2),
        format!("unix:{}", path.display()),
    );
    wait_for(&path).await;

    let (status, body) = get_h2(&path).await;
    assert_eq!(status, 200);
    assert_eq!(&body[..], b"over unix");
}

#[tokio::test]
async fn auto_serves_both_versions() {
    let path = socket_path("auto");
    spawn(
        Server::new(router()).with_http_version(HttpVersion::Auto),
        format!("unix:{}", path.display()),
    );
    wait_for(&path).await;

    assert!(get(&path).await.ends_with("over unix"));
    let (status, body) = get_h2(&path).await;
    assert_eq!(status, 200);
    assert_eq!(&body[..], b"over unix");
}

/// A socket file nobody is listening on was left by a process that died.
#[tokio::test]
async fn a_stale_socket_file_is_replaced() {
    let path = socket_path("stale");
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    assert!(path.exists(), "the stale file should still be there");

    spawn(Server::new(router()), format!("unix:{}", path.display()));
    wait_for(&path).await;
    assert!(get(&path).await.ends_with("over unix"));
}

#[tokio::test]
async fn a_live_socket_is_not_taken_over() {
    let path = socket_path("live");
    let _held = std::os::unix::net::UnixListener::bind(&path).unwrap();

    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        Server::new(router()).listen(format!("unix:{}", path.display())),
    )
    .await
    .expect("listen returned");
    let err = outcome.unwrap_err();
    assert!(format!("{err}").contains("another server"), "{err}");
    assert!(path.exists());
    std::fs::remove_file(&path).unwrap();
}

#[tokio::test]
async fn a_file_that_is_not_a_socket_is_left_alone() {
    let path = socket_path("file");
    std::fs::write(&path, b"keep me").unwrap();

    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        Server::new(router()).listen(format!("unix:{}", path.display())),
    )
    .await
    .expect("listen returned");
    assert!(outcome.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"keep me");
    std::fs::remove_file(&path).unwrap();
}

#[tokio::test]
async fn the_socket_mode_is_applied() {
    let path = socket_path("mode");
    spawn(
        Server::new(router()).unix_socket_mode(0o600),
        format!("unix:{}", path.display()),
    );
    wait_for(&path).await;

    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
}

#[test]
fn a_unix_target_has_no_tcp_address() {
    use toxi_core::ListenAddr;
    assert!("unix:/run/app.sock".listen_addr().is_err());
}
