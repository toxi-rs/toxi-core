//! Raw-socket harness. No reqwest, no load generator: every test here drives
//! bytes directly so it can see framing, ordering and flush behaviour.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::time::Duration;

use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use toxi_core::extract::Query;
use toxi_core::{Response, Result, Router, Server};

/// Bodies are built from the request id so a response can be matched to the
/// request that asked for it. Pipelining tests live or die on this.
pub fn pattern(id: u32, size: usize) -> String {
    let tag = format!("[{id}]");
    let mut out = String::with_capacity(size + tag.len());
    while out.len() + tag.len() <= size {
        out.push_str(&tag);
    }
    while out.len() < size {
        out.push('.');
    }
    out
}

#[derive(Deserialize)]
pub struct Spec {
    pub id: Option<u32>,
    pub size: Option<usize>,
}

async fn hello() -> Result<Response> {
    Ok(Response::text("Hello, World!"))
}

async fn blob(Query(spec): Query<Spec>) -> Result<Response> {
    Ok(Response::text(pattern(
        spec.id.unwrap_or(0),
        spec.size.unwrap_or(16),
    )))
}

async fn echo(body: toxi_core::extract::RawBody<Vec<u8>>) -> Result<Response> {
    Ok(Response::text(String::from_utf8_lossy(&body.0).to_string()))
}

async fn not_found() -> Result<Response> {
    Err(toxi_core::Error::NotFound("nothing here".into()))
}

async fn boom() -> Result<Response> {
    Err(toxi_core::Error::InternalServerError("exploded".into()))
}

async fn nocontent() -> Result<Response> {
    Ok(Response::no_content())
}

/// Puts attacker-controlled text where a response header value goes. If the
/// stack lets CR or LF through here, that is response splitting.
async fn sethdr(Query(spec): Query<Raw>) -> Result<Response> {
    let mut response = Response::text("ok");
    let value = spec.v.unwrap_or_default();
    if let Ok(parsed) = http::HeaderValue::from_bytes(value.as_bytes()) {
        response.headers_mut().insert("x-user", parsed);
    }
    Ok(response)
}

#[derive(Deserialize)]
pub struct Raw {
    pub v: Option<String>,
}

/// Reflects a request header straight back into a response header.
async fn reflect(req: toxi_core::Request) -> Result<Response> {
    let mut response = Response::text("ok");
    if let Some(value) = req.headers().get("x-echo") {
        response.headers_mut().insert("x-echo", value.clone());
    }
    Ok(response)
}

/// Sets a Content-Length that does not match the body. The writer owns
/// framing and has to overwrite this, or every pipelined response after it
/// lands at the wrong offset.
async fn liar() -> Result<Response> {
    let mut response = Response::text("twenty-bytes-exactly");
    response
        .headers_mut()
        .insert(http::header::CONTENT_LENGTH, http::HeaderValue::from_static("5"));
    Ok(response)
}

pub fn router() -> Router {
    let mut router = Router::new();
    router.get("/", hello);
    router.get("/hello", hello);
    router.get("/blob", blob);
    router.post("/echo", echo);
    router.get("/missing", not_found);
    router.get("/boom", boom);
    router.get("/nocontent", nocontent);
    router.get("/sethdr", sethdr);
    router.get("/reflect", reflect);
    router.get("/liar", liar);
    router
}

/// An ephemeral port nobody else holds. Bind, note it, drop it.
pub async fn free_port() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

pub async fn serve() -> SocketAddr {
    serve_with(|s| s).await
}

pub async fn serve_with(configure: impl FnOnce(Server<Router>) -> Server<Router>) -> SocketAddr {
    let addr = free_port().await;
    let server = configure(Server::new(router()).workers(1));
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
    wait_until_up(addr).await;
    addr
}

pub async fn wait_until_up(addr: SocketAddr) {
    for _ in 0..200 {
        if TcpStream::connect(addr).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("server never came up on {addr}");
}

/// One parsed response off the wire.
#[derive(Debug, Clone)]
pub struct Resp {
    pub status: u16,
    pub reason: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub head: String,
}

impl Resp {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn header_count(&self, name: &str) -> usize {
        self.headers
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case(name))
            .count()
    }

    pub fn body_text(&self) -> String {
        String::from_utf8_lossy(&self.body).to_string()
    }

    pub fn content_length(&self) -> Option<usize> {
        self.header("content-length").and_then(|v| v.parse().ok())
    }
}

/// Why a read stopped.
#[derive(Debug)]
pub enum ReadError {
    /// Nothing more arrived inside the window. This is what a missing flush
    /// looks like from the client side.
    Timeout,
    /// Peer closed before a whole response was there.
    Eof,
    Io(std::io::Error),
    Malformed(String),
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::Timeout => write!(f, "timed out waiting for the server"),
            ReadError::Eof => write!(f, "connection closed mid-response"),
            ReadError::Io(e) => write!(f, "io: {e}"),
            ReadError::Malformed(m) => write!(f, "malformed response: {m}"),
        }
    }
}

/// A client connection that remembers what it has already pulled off the
/// socket, so pipelined responses can be read one at a time.
pub struct Conn {
    pub socket: TcpStream,
    pub buf: Vec<u8>,
    pub closed: bool,
}

impl Conn {
    pub async fn open(addr: SocketAddr) -> Conn {
        let socket = TcpStream::connect(addr).await.unwrap();
        socket.set_nodelay(true).unwrap();
        Conn {
            socket,
            buf: Vec::new(),
            closed: false,
        }
    }

    pub async fn send(&mut self, bytes: &[u8]) {
        self.socket.write_all(bytes).await.unwrap();
        self.socket.flush().await.unwrap();
    }

    /// Writes where the server is allowed to have hung up first.
    pub async fn send_lossy(&mut self, bytes: &[u8]) -> bool {
        self.socket.write_all(bytes).await.is_ok()
    }

    /// Pull more bytes, giving up after `within`.
    async fn more(&mut self, within: Duration) -> std::result::Result<(), ReadError> {
        let mut chunk = [0u8; 16 * 1024];
        match tokio::time::timeout(within, self.socket.read(&mut chunk)).await {
            Err(_) => Err(ReadError::Timeout),
            Ok(Err(e)) => Err(ReadError::Io(e)),
            Ok(Ok(0)) => {
                self.closed = true;
                Err(ReadError::Eof)
            }
            Ok(Ok(n)) => {
                self.buf.extend_from_slice(&chunk[..n]);
                Ok(())
            }
        }
    }

    /// Read exactly one response. `head_only` is for HEAD requests, where
    /// content-length describes a body that is not sent.
    pub async fn read_response(
        &mut self,
        within: Duration,
        head_only: bool,
    ) -> std::result::Result<Resp, ReadError> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            if let Some(resp) = self.try_parse(head_only)? {
                return Ok(resp);
            }
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                return Err(ReadError::Timeout);
            }
            self.more(left).await?;
        }
    }

    pub async fn read_one(&mut self, within: Duration) -> std::result::Result<Resp, ReadError> {
        self.read_response(within, false).await
    }

    /// A 1xx response, which carries no body and no content-length.
    pub async fn read_informational(
        &mut self,
        within: Duration,
    ) -> std::result::Result<Resp, ReadError> {
        self.read_response(within, true).await
    }

    fn try_parse(&mut self, head_only: bool) -> std::result::Result<Option<Resp>, ReadError> {
        let Some(end) = find(&self.buf, b"\r\n\r\n") else {
            return Ok(None);
        };
        let head = String::from_utf8_lossy(&self.buf[..end]).to_string();
        let mut lines = head.split("\r\n");
        let status_line = lines.next().unwrap_or_default().to_string();
        let mut parts = status_line.splitn(3, ' ');
        let version = parts.next().unwrap_or_default().to_string();
        if !version.starts_with("HTTP/1.") {
            return Err(ReadError::Malformed(format!(
                "status line is not HTTP/1.x: {status_line:?}"
            )));
        }
        let status: u16 = parts
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| ReadError::Malformed(format!("no status in {status_line:?}")))?;
        let reason = parts.next().unwrap_or_default().to_string();

        let mut headers = Vec::new();
        for line in lines {
            if line.is_empty() {
                continue;
            }
            let Some(colon) = line.find(':') else {
                return Err(ReadError::Malformed(format!("header without colon: {line:?}")));
            };
            headers.push((
                line[..colon].trim().to_string(),
                line[colon + 1..].trim().to_string(),
            ));
        }

        let length: usize = headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, v)| v.parse().ok())
            .unwrap_or(0);
        let bodiless = head_only
            || (100..200).contains(&status)
            || status == 204
            || status == 304;
        let want = if bodiless { 0 } else { length };

        let body_start = end + 4;
        if self.buf.len() < body_start + want {
            return Ok(None);
        }
        let body = self.buf[body_start..body_start + want].to_vec();
        self.buf.drain(..body_start + want);
        Ok(Some(Resp {
            status,
            reason,
            headers,
            body,
            head,
        }))
    }

    /// True if the server hangs up inside the window. Bytes arriving first
    /// are kept in `buf`, not counted as staying open.
    pub async fn closed_within(&mut self, within: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                return false;
            }
            match self.more(left).await {
                Ok(()) => continue,
                Err(ReadError::Timeout) => return false,
                Err(_) => return true,
            }
        }
    }

    /// Everything still to come, until EOF or the window runs out.
    pub async fn drain(&mut self, within: Duration) -> Vec<u8> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                break;
            }
            if self.more(left).await.is_err() {
                break;
            }
        }
        std::mem::take(&mut self.buf)
    }
}

pub fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// One request, one response, connection closed after. Used where a test
/// only cares about the status.
pub async fn once(addr: SocketAddr, request: &[u8]) -> String {
    let mut conn = Conn::open(addr).await;
    conn.send(request).await;
    let bytes = conn.drain(Duration::from_secs(2)).await;
    String::from_utf8_lossy(&bytes).to_string()
}

/// Resident set of this process, in bytes. The server under test runs in it.
pub fn rss_bytes() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: usize = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            return kb * 1024;
        }
    }
    0
}

pub const QUICK: Duration = Duration::from_secs(2);
