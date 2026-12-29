//! Server and raw-socket helpers the h1 test files share.
#![allow(dead_code)]

use std::net::SocketAddr;

use toxi_core::{Response, Result, Router, Server};

pub async fn hello() -> Result<Response> {
    Ok(Response::text("Hello, World!"))
}

pub async fn echo(body: toxi_core::extract::RawBody<Vec<u8>>) -> Result<Response> {
    Ok(Response::text(String::from_utf8_lossy(&body.0).to_string()))
}

pub async fn boom() -> Result<Response> {
    Err(toxi_core::Error::NotFound("nothing here".into()))
}

/// Start a server on an ephemeral port and return its address.
pub async fn serve() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let mut router = Router::new();
    router.get("/", hello);
    router.post("/echo", echo);
    router.get("/missing", boom);

    tokio::spawn(async move {
        // one worker, so the test owns the port predictably
        let _ = Server::new(router).workers(1).listen(addr).await;
    });

    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    addr
}

/// Write a raw request, read everything back.
pub async fn raw(addr: SocketAddr, request: &[u8]) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket.write_all(request).await.unwrap();
    socket.flush().await.unwrap();

    let mut out = Vec::new();
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        socket.read_to_end(&mut out),
    )
    .await;
    String::from_utf8_lossy(&out).to_string()
}
