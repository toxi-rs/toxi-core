//! The drain, the cap and the socket file, driven through the accept loop.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::watch;

use super::*;
use crate::server::accept::Serving;
use crate::server::HttpVersion;
use crate::{Response, Router};

fn path(tag: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("toxi-unit-{}-{tag}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

async fn slow() -> Result<Response> {
    tokio::time::sleep(Duration::from_millis(400)).await;
    Ok(Response::text("done"))
}

fn serving(cap: Option<usize>) -> Serving<<Router as crate::service::HttpService>::Service> {
    let mut router = Router::new();
    router.get("/", slow);
    Serving {
        service: crate::service::HttpService::into_http_service(router),
        cors: None,
        resolved_cors: None,
        http_version: HttpVersion::Http1,
        max_body_size: 1024,
        body_idle: Duration::from_secs(5),
        write_idle: None,
        head_timeout: Duration::from_secs(5),
        permits: cap.map(|n| std::sync::Arc::new(tokio::sync::Semaphore::new(n))),
    }
}

#[tokio::test]
async fn an_in_flight_request_finishes_and_the_file_goes() {
    let path = path("drain");
    let socket = bind(&path, None).unwrap();
    let (tx, rx) = watch::channel(false);
    let looped = tokio::spawn(accept::accept_loop(
        socket,
        serving(None),
        rx,
        Duration::from_secs(10),
        Duration::ZERO,
        false,
    ));

    let mut client = UnixStream::connect(&path).await.unwrap();
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    tx.send(true).unwrap();

    looped.await.unwrap().unwrap();
    let mut out = Vec::new();
    client.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    assert!(text.starts_with("HTTP/1.1 200") && text.ends_with("done"), "{text:?}");
    assert!(!path.exists(), "the socket file outlived the listener");
}

#[tokio::test]
async fn the_connection_cap_holds() {
    let path = path("cap");
    let socket = bind(&path, None).unwrap();
    let (_tx, rx) = watch::channel(false);
    tokio::spawn(accept::accept_loop(
        socket,
        serving(Some(1)),
        rx,
        Duration::from_secs(1),
        Duration::ZERO,
        false,
    ));

    let _first = UnixStream::connect(&path).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut second = UnixStream::connect(&path).await.unwrap();
    let mut buf = [0u8; 1];
    // dropped at accept, so the read sees the close
    let n = tokio::time::timeout(Duration::from_secs(2), second.read(&mut buf))
        .await
        .expect("the over-cap connection was not closed")
        .unwrap_or(0);
    assert_eq!(n, 0);
}

#[tokio::test]
async fn a_successors_socket_is_not_removed() {
    let path = path("successor");
    let ours = bind(&path, None).unwrap();
    // something else replaced the file under us
    std::fs::remove_file(&path).unwrap();
    let theirs = std::os::unix::net::UnixListener::bind(&path).unwrap();
    drop(ours);
    assert!(path.exists(), "removed a socket that was not ours");
    drop(theirs);
    std::fs::remove_file(&path).unwrap();
}
