//! The runtime side faked with a Unix listener and a raw TCP client.

use super::*;
use crate::{Body, Response, Router};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, UnixListener};

async fn hello() -> Result<Response> {
    Ok(Response::text("hello"))
}

async fn headers(req: crate::ToxiRequest) -> Result<Response> {
    let internal = req.headers().keys().any(|k| k.as_str().starts_with(INTERNAL_PREFIX));
    Ok(Response::text(if internal { "leaked" } else { "clean" }))
}

async fn stream() -> Result<Response> {
    let (tx, body) = Body::channel();
    tokio::spawn(async move {
        tx.send("a").await.ok();
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        tx.send("b").await.ok();
    });
    Ok(Response::stream("text/plain", body))
}

struct Runtime {
    messages: BufReader<tokio::net::UnixStream>,
    port: u16,
    _dir: tempdir::Dir,
}

mod tempdir {
    pub struct Dir(pub std::path::PathBuf);
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

impl Runtime {
    async fn start() -> Self {
        let dir = std::env::temp_dir().join(format!("toxi-vercel-{}-{}", std::process::id(), fastrand()));
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("ipc.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let port = free_port();

        let mut router = Router::new();
        router.get("/", hello);
        router.get("/headers", headers);
        router.get("/stream", stream);
        let path = sock.clone();
        tokio::spawn(async move {
            native(Server::new(crate::service::HttpService::into_http_service(router)), &path, port, Instant::now()).await.unwrap();
        });

        let (conn, _) = listener.accept().await.unwrap();
        let mut rt = Runtime { messages: BufReader::new(conn), port, _dir: tempdir::Dir(dir) };
        let started = rt.next().await;
        assert_eq!(started["type"], "server-started");
        assert_eq!(started["payload"]["httpPort"], port);
        rt
    }

    async fn next(&mut self) -> Value {
        let mut frame = Vec::new();
        self.messages.read_until(0, &mut frame).await.unwrap();
        frame.pop();
        serde_json::from_slice(&frame).unwrap()
    }

    async fn get(&self, path: &str, request_id: u64) -> String {
        let mut conn = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        let req = format!(
            "GET {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\
             x-vercel-internal-invocation-id: inv-{request_id}\r\n\
             x-vercel-internal-request-id: {request_id}\r\n\
             x-vercel-internal-span-id: s\r\n\r\n"
        );
        conn.write_all(req.as_bytes()).await.unwrap();
        let mut out = String::new();
        conn.read_to_string(&mut out).await.unwrap();
        out
    }
}

fn fastrand() -> u64 {
    use std::hash::{BuildHasher, RandomState};
    RandomState::new().hash_one(0u8)
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

#[tokio::test]
async fn each_request_ends_once_with_its_ids() {
    let mut rt = Runtime::start().await;
    for id in [7u64, 8] {
        let reply = rt.get("/", id).await;
        assert!(reply.ends_with("hello"), "{reply}");
        let end = rt.next().await;
        assert_eq!(end["type"], "end");
        assert_eq!(end["payload"]["context"]["requestId"], id);
        assert_eq!(end["payload"]["context"]["invocationId"], format!("inv-{id}"));
    }
}

#[tokio::test]
async fn internal_headers_do_not_reach_the_handler() {
    let mut rt = Runtime::start().await;
    let reply = rt.get("/headers", 1).await;
    assert!(reply.ends_with("clean"), "{reply}");
    rt.next().await;
}

#[tokio::test]
async fn ping_is_answered_and_not_ended() {
    let mut rt = Runtime::start().await;
    let mut conn = TcpStream::connect(("127.0.0.1", rt.port)).await.unwrap();
    conn.write_all(b"GET /_vercel/ping HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n").await.unwrap();
    let mut out = String::new();
    conn.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("OK"), "{out}");
    // The next message is for the next real request, not the ping.
    rt.get("/", 3).await;
    assert_eq!(rt.next().await["payload"]["context"]["requestId"], 3);
}

#[tokio::test]
async fn a_stream_ends_after_its_last_chunk() {
    let mut rt = Runtime::start().await;
    let port = rt.port;
    let begun = std::time::Instant::now();
    let client = tokio::spawn(async move {
        let mut conn = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        conn.write_all(
            b"GET /stream HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\
              x-vercel-internal-invocation-id: s\r\nx-vercel-internal-request-id: 9\r\n\r\n",
        )
        .await
        .unwrap();
        let mut out = String::new();
        conn.read_to_string(&mut out).await.unwrap();
        out
    });
    let end = rt.next().await;
    assert!(begun.elapsed() >= std::time::Duration::from_millis(140), "ended before the body did");
    assert_eq!(end["payload"]["context"]["requestId"], 9);
    let body = client.await.unwrap();
    assert!(body.contains('a') && body.contains('b'));
}
