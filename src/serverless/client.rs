//! A very small HTTP/1.1 client, for the Lambda Runtime API and nothing else.
//!
//! The runtime API is plaintext HTTP/1.1 on a loopback address the sandbox
//! hands over in `AWS_LAMBDA_RUNTIME_API`. Pulling a general client in for it
//! would cost cold start and binary size on the one workload that counts both,
//! so this speaks the two verbs the protocol needs and keeps the socket warm
//! between invocations.

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::error::{Error, Result};

/// Lambda refuses a request payload over 6 MB, so anything past this is the
/// runtime API misbehaving rather than a large event.
const MAX_BODY: usize = 8 * 1024 * 1024;
const MAX_HEADERS: usize = 64;
const MAX_HEAD: usize = 64 * 1024;

fn io(msg: impl std::fmt::Display) -> Error {
    Error::InternalServerError(format!("lambda runtime api: {msg}"))
}

/// One response off the runtime API.
pub struct Raw {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Raw {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

pub struct Client {
    addr: String,
    conn: Option<BufReader<TcpStream>>,
}

impl Client {
    pub fn new(addr: impl Into<String>) -> Self {
        let mut addr = addr.into();
        if !addr.contains(':') {
            addr.push_str(":80");
        }
        Self { addr, conn: None }
    }

    async fn connect(&mut self) -> Result<BufReader<TcpStream>> {
        let stream = TcpStream::connect(&self.addr)
            .await
            .map_err(|e| io(format!("connect {}: {e}", self.addr)))?;
        // Each invocation is one small round trip. Waiting 40ms for a
        // coalescing partner is 40ms added to every warm call.
        let _ = stream.set_nodelay(true);
        Ok(BufReader::new(stream))
    }

    /// Send one request, retrying once on a connection the peer had already
    /// closed. A pooled socket going stale is normal, a second failure is not.
    async fn send(
        &mut self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        extra: &[(&str, &str)],
    ) -> Result<Raw> {
        let mut last = None;
        for attempt in 0..2 {
            let mut conn = match self.conn.take() {
                Some(conn) => conn,
                None => self.connect().await?,
            };
            match Self::round_trip(&mut conn, method, path, body, extra).await {
                Ok(raw) => {
                    let keep = raw
                        .header("connection")
                        .is_none_or(|v| !v.eq_ignore_ascii_case("close"));
                    if keep {
                        self.conn = Some(conn);
                    }
                    return Ok(raw);
                }
                Err(e) => {
                    last = Some(e);
                    if attempt == 0 {
                        // Fresh socket on the retry.
                        continue;
                    }
                }
            }
        }
        Err(last.unwrap_or_else(|| io("request failed")))
    }

    async fn round_trip(
        conn: &mut BufReader<TcpStream>,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        extra: &[(&str, &str)],
    ) -> Result<Raw> {
        let mut head = format!("{method} {path} HTTP/1.1\r\nHost: lambda-runtime\r\n");
        for (k, v) in extra {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        match body {
            Some(b) => head.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                b.len()
            )),
            None => head.push_str("\r\n"),
        }

        // One write. Head and body in separate syscalls is one more
        // round trip to lose to Nagle on a peer that is not us.
        let mut out = head.into_bytes();
        if let Some(b) = body {
            out.extend_from_slice(b);
        }
        conn.get_mut()
            .write_all(&out)
            .await
            .map_err(|e| io(format!("write: {e}")))?;
        conn.get_mut()
            .flush()
            .await
            .map_err(|e| io(format!("flush: {e}")))?;

        read_response(conn).await
    }

    /// Long poll for the next invocation. No timeout here on purpose: the
    /// sandbox is frozen between invocations and this call is what thaws it.
    pub async fn next_invocation(&mut self) -> Result<Raw> {
        self.send("GET", "/2018-06-01/runtime/invocation/next", None, &[])
            .await
    }

    pub async fn respond(&mut self, request_id: &str, body: &[u8]) -> Result<()> {
        let path = format!("/2018-06-01/runtime/invocation/{request_id}/response");
        let raw = self.send("POST", &path, Some(body), &[]).await?;
        expect_accepted(raw)
    }

    pub async fn invocation_error(
        &mut self,
        request_id: &str,
        err_type: &str,
        message: &str,
    ) -> Result<()> {
        let path = format!("/2018-06-01/runtime/invocation/{request_id}/error");
        let body = error_body(err_type, message);
        let raw = self
            .send(
                "POST",
                &path,
                Some(body.as_bytes()),
                &[("Lambda-Runtime-Function-Error-Type", err_type)],
            )
            .await?;
        expect_accepted(raw)
    }

    pub async fn init_error(&mut self, err_type: &str, message: &str) -> Result<()> {
        let body = error_body(err_type, message);
        let raw = self
            .send(
                "POST",
                "/2018-06-01/runtime/init/error",
                Some(body.as_bytes()),
                &[("Lambda-Runtime-Function-Error-Type", err_type)],
            )
            .await?;
        expect_accepted(raw)
    }
}

fn expect_accepted(raw: Raw) -> Result<()> {
    if (200..300).contains(&raw.status) {
        Ok(())
    } else {
        Err(io(format!(
            "runtime api answered {} to a result post",
            raw.status
        )))
    }
}

fn error_body(err_type: &str, message: &str) -> String {
    serde_json::json!({
        "errorType": err_type,
        "errorMessage": message,
        "stackTrace": [],
    })
    .to_string()
}

async fn read_response(conn: &mut BufReader<TcpStream>) -> Result<Raw> {
    let mut buf = Vec::with_capacity(1024);
    let head_len;
    let mut chunk = [0u8; 4096];

    loop {
        let n = conn
            .read(&mut chunk)
            .await
            .map_err(|e| io(format!("read: {e}")))?;
        if n == 0 {
            return Err(io("connection closed before headers"));
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > MAX_HEAD {
            return Err(io("response headers over 64 KiB"));
        }
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut response = httparse::Response::new(&mut headers);
        match response.parse(&buf) {
            Ok(httparse::Status::Complete(len)) => {
                head_len = len;
                break;
            }
            Ok(httparse::Status::Partial) => continue,
            Err(e) => return Err(io(format!("malformed response: {e}"))),
        }
    }

    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut response = httparse::Response::new(&mut headers);
    response
        .parse(&buf)
        .map_err(|e| io(format!("malformed response: {e}")))?;
    let status = response.code.ok_or_else(|| io("response with no status"))?;
    let parsed: Vec<(String, String)> = response
        .headers
        .iter()
        .map(|h| {
            (
                h.name.to_string(),
                String::from_utf8_lossy(h.value).into_owned(),
            )
        })
        .collect();

    let find = |name: &str| {
        parsed
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    };

    let mut body = buf.split_off(head_len);

    if find("transfer-encoding").is_some_and(|v| v.to_ascii_lowercase().contains("chunked")) {
        let body = read_chunked(conn, body).await?;
        return Ok(Raw {
            status,
            headers: parsed,
            body,
        });
    }

    let length = match find("content-length") {
        Some(v) => v
            .trim()
            .parse::<usize>()
            .map_err(|_| io(format!("bad content-length {v:?}")))?,
        // No framing at all. 204 and friends carry nothing.
        None => 0,
    };
    if length > MAX_BODY {
        return Err(io(format!("response body of {length} bytes is too large")));
    }
    while body.len() < length {
        let n = conn
            .read(&mut chunk)
            .await
            .map_err(|e| io(format!("read body: {e}")))?;
        if n == 0 {
            return Err(io("connection closed mid body"));
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(length);

    Ok(Raw {
        status,
        headers: parsed,
        body,
    })
}

async fn read_chunked(conn: &mut BufReader<TcpStream>, seed: Vec<u8>) -> Result<Vec<u8>> {
    let mut pending = seed;
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];

    loop {
        // Chunk size line.
        let line_end = loop {
            if let Some(pos) = find_crlf(&pending) {
                break pos;
            }
            let n = conn
                .read(&mut chunk)
                .await
                .map_err(|e| io(format!("read chunk size: {e}")))?;
            if n == 0 {
                return Err(io("connection closed mid chunked body"));
            }
            pending.extend_from_slice(&chunk[..n]);
            if pending.len() > MAX_BODY {
                return Err(io("chunked body too large"));
            }
        };
        let line = String::from_utf8_lossy(&pending[..line_end]).into_owned();
        let size_hex = line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| io(format!("bad chunk size {size_hex:?}")))?;
        pending.drain(..line_end + 2);

        if size == 0 {
            return Ok(out);
        }
        if out.len() + size > MAX_BODY {
            return Err(io("chunked body too large"));
        }
        while pending.len() < size + 2 {
            let n = conn
                .read(&mut chunk)
                .await
                .map_err(|e| io(format!("read chunk: {e}")))?;
            if n == 0 {
                return Err(io("connection closed mid chunk"));
            }
            pending.extend_from_slice(&chunk[..n]);
        }
        out.extend_from_slice(&pending[..size]);
        pending.drain(..size + 2);
    }
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}
