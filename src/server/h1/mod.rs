//! Toxi's own HTTP/1.1 connection handling.
//!
//! Opt-in behind the `h1` feature. hyper is still the default and still serves
//! HTTP/2 either way: a connection that opens with the HTTP/2 preface is handed
//! straight back to hyper, so turning this on never costs you a protocol.
//!
//! What this buys over hyper is buffer reuse. The read buffer, the write buffer
//! and the connection's allocation all live for the length of the connection
//! rather than the length of a request, so a keep-alive connection answers
//! without allocating.
//!
//! Request bodies are buffered rather than streamed - see `io::read_body` for
//! why - so a handler that wants to process a multi-gigabyte upload a chunk at
//! a time should stay on hyper for now.

mod io;
mod rewind;
mod parse;

use bytes::BytesMut;
use http::{HeaderMap, StatusCode};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tower_service::Service;

use crate::error::Error;
use crate::types::{Body, ToxiRequest, ToxiResponse};

/// Read and write buffers start here and grow if a connection needs it.
const BUFFER: usize = 8 * 1024;

/// Shrink a connection's buffers back to [`BUFFER`] once either grows past
/// this between requests.
///
/// The buffers live for the length of the connection, which is what makes
/// the common case cheap. The cost is that one large request leaves a large
/// allocation attached to an otherwise idle connection, and a client holding
/// many connections that each sent one big request can pin a lot of memory
/// doing nothing. Keep-alive connections are the ones that matter, so the
/// check happens between requests, where no data is in flight.
const BUFFER_HIGH_WATER: usize = 64 * 1024;

/// The head of a request may not exceed this.
const MAX_HEAD: usize = 64 * 1024;

/// How long a connection may take to deliver a complete request head.
///
/// Without this a peer can open a connection, send one byte and stop, and the
/// read below waits for the rest for as long as the process lives. Thousands
/// of those cost thousands of sockets and tasks for no traffic, which is
/// slowloris. hyper applies the same 75 seconds on its own path; this is the
/// codec's equivalent, and it covers the idle wait between keep-alive
/// requests too.
const HEAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(75);

/// What the connection loop decided to do with a connection.
pub(crate) use rewind::Rewind;

pub(crate) enum Outcome {
    /// Served to completion.
    Done,
    /// This is HTTP/2. The bytes read so far are handed back with it.
    NotOurProtocol(BytesMut),
}

/// Serve one connection until the peer goes away or asks us to close.
pub(crate) async fn serve<S>(
    socket: &mut TcpStream,
    service: &mut S,
    max_body: usize,
    cors: Option<&std::sync::Arc<crate::server::adapter::ResolvedCors>>,
) -> Result<Outcome, std::io::Error>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error>,
{
    let mut read = BytesMut::with_capacity(BUFFER);
    let mut write = BytesMut::with_capacity(BUFFER);

    loop {
        // Fill until we have a whole head, or the peer stops talking.
        let parsed = loop {
            // Look for the HTTP/2 preface before parsing, not after. httparse
            // reads "PRI * HTTP/2.0" as a request with a version it refuses,
            // so parsing first means answering a 400 to what is really a
            // protocol handshake, and the client sees that where it expects
            // a SETTINGS frame.
            if io::looks_like_h2(&read) && read.len() >= 4 {
                return Ok(Outcome::NotOurProtocol(read));
            }

            match parse::parse(&read, MAX_HEAD) {
                Ok(Some(parsed)) => break parsed,
                Ok(None) => {}
                Err(refused) => {
                    let _ = refuse(socket, &mut write, &refused).await;
                    return Ok(Outcome::Done);
                }
            }

            let before = read.len();
            let read_more =
                tokio::time::timeout(HEAD_TIMEOUT, tokio::io::AsyncReadExt::read_buf(socket, &mut read));
            match read_more.await {
                // Nothing further is coming within the window. Drop it
                // quietly: a peer that is this slow is either broken or not
                // trying to make a request.
                Err(_elapsed) => return Ok(Outcome::Done),
                Ok(Ok(0)) if read.len() == before => return Ok(Outcome::Done),
                Ok(Ok(_)) => {}
                Ok(Err(e)) => return Err(e),
            }
        };

        // WebSocket and any other upgrade stays with hyper: it owns the
        // upgrade machinery the extractors are written against. The head is
        // still in the buffer, so hyper sees the request untouched.
        if parsed.headers.contains_key(http::header::UPGRADE) {
            return Ok(Outcome::NotOurProtocol(read));
        }

        let head_only = parsed.method == http::Method::HEAD;
        let mut keep_alive = parsed.keep_alive;

        // Drop the head; what is left is the start of the body.
        {
            use bytes::Buf;
            read.advance(parsed.head_len);
        }

        if parsed.expects_continue {
            socket.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
        }

        let body = match io::read_body(socket, &mut read, parsed.framing, max_body).await {
            Ok(body) => body,
            Err(io::BodyError::Io(e)) => return Err(e),
            Err(io::BodyError::TooLarge) => {
                let _ = too_large(socket, &mut write).await;
                return Ok(Outcome::Done);
            }
            Err(_) => {
                let _ = refuse(socket, &mut write, &parse::Refused::Malformed).await;
                return Ok(Outcome::Done);
            }
        };

        let mut request = http::Request::new(Body::from(body));
        *request.method_mut() = parsed.method;
        *request.uri_mut() = parsed.uri;
        *request.version_mut() = parsed.version;
        *request.headers_mut() = parsed.headers;
        if max_body > 0 {
            request
                .extensions_mut()
                .insert(crate::extract::BodyLimit(max_body));
        }

        // Kept for the log line and the CORS headers, both of which are
        // written after the request has been consumed.
        let method = request.method().clone();
        let uri = request.uri().clone();

        let (status, mut headers, bytes) = match service.call(request).await {
            Ok(response) => {
                let (parts, body) = response.0.into_parts();
                let bytes = collect(body).await;
                (parts.status, parts.headers, bytes)
            }
            Err(error) => {
                crate::server::adapter::log_failure(&method, &uri, &error);
                if error.is_server_error() {
                    keep_alive = false;
                }
                render_error(&error)
            }
        };

        // BodyAdapter adds these on hyper's path, which this one never
        // reaches, so `Server::with_cors` has to be honoured here too.
        if let Some(cors) = cors {
            cors.apply(&mut headers);
        }

        io::write_response(
            socket,
            &mut write,
            status,
            &headers,
            &bytes,
            keep_alive,
            head_only,
        )
        .await?;

        if !keep_alive {
            return Ok(Outcome::Done);
        }

        // Between requests: nothing is in flight, so an oversized buffer is
        // just memory held against the next request, which is very unlikely
        // to need it.
        if read.capacity() > BUFFER_HIGH_WATER && read.is_empty() {
            read = BytesMut::with_capacity(BUFFER);
        }
        if write.capacity() > BUFFER_HIGH_WATER {
            write = BytesMut::with_capacity(BUFFER);
        }
    }
}

async fn collect(body: Body) -> bytes::Bytes {
    use http_body_util::BodyExt;
    body.collect().await.map(|c| c.to_bytes()).unwrap_or_default()
}

fn render_error(error: &Error) -> (StatusCode, HeaderMap, bytes::Bytes) {
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    let body = format!(
        "{{\"error\":{}}}",
        serde_json::Value::String(error.to_string())
    );
    (error.status_code(), headers, bytes::Bytes::from(body))
}

async fn refuse<S>(
    socket: &mut S,
    write: &mut BytesMut,
    refused: &parse::Refused,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    log::debug!("refusing request: {}", refused.reason());
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/plain"),
    );
    io::write_response(
        socket,
        write,
        StatusCode::BAD_REQUEST,
        &headers,
        refused.reason().as_bytes(),
        false,
        false,
    )
    .await
}

async fn too_large<S>(socket: &mut S, write: &mut BytesMut) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    io::write_response(
        socket,
        write,
        StatusCode::PAYLOAD_TOO_LARGE,
        &HeaderMap::new(),
        b"payload too large",
        false,
        false,
    )
    .await
}
