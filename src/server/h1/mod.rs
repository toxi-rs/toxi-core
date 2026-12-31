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
//!
//! Response bodies are not. A handler that hands back bytes gets one write
//! with a content-length; one that hands back a stream gets chunked framing,
//! with the head on the wire before the first frame is asked for.

mod io;
mod rewind;
mod parse;

use bytes::BytesMut;
use http::{HeaderMap, StatusCode};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tower_service::Service;

use crate::error::Error;
use crate::types::{Body, ToxiRequest, ToxiResponse};

/// The read buffer a connection keeps between requests, growing if a request
/// needs more. The write buffer starts empty and reaches this on its first
/// response.
///
/// 8 KiB held per idle connection is a poor trade for a server holding a lot
/// of them, and a request head is a few hundred bytes. A body with a declared
/// length takes its room in one go, below, so the smaller start does not cost
/// an upload anything.
const BUFFER: usize = 1024;

/// Buffers above this are returned to `BUFFER`, but only once a connection
/// has gone quiet. Shrinking after every large request costs more than the
/// memory is worth when they arrive back to back.
const BUFFER_HIGH_WATER: usize = 64 * 1024;

/// Consecutive small requests before an oversized buffer is handed back.
const SHRINK_AFTER: u8 = 4;

/// The head of a request may not exceed this.
const MAX_HEAD: usize = 64 * 1024;

/// Time allowed to take a refusal off our hands. A peer that will not read
/// its own 400 is not worth a held connection.
const REFUSAL_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Time allowed between reads while a request head arrives.
const HEAD_IDLE: std::time::Duration = std::time::Duration::from_secs(75);

/// What the connection loop decided to do with a connection.
pub(crate) use rewind::Rewind;

/// A response body is either already bytes or still being produced.
enum Payload {
    Buffered(bytes::Bytes),
    Streaming(Body),
}

pub(crate) enum Outcome {
    /// Served to completion.
    Done,
    /// This is HTTP/2. The bytes read so far are handed back with it.
    NotOurProtocol(BytesMut),
}

/// Serve one connection until the peer goes away or asks us to close.
pub(crate) async fn serve<S, T>(
    socket: &mut T,
    service: &mut S,
    max_body: usize,
    body_idle: std::time::Duration,
    write_idle: Option<std::time::Duration>,
    head_timeout: std::time::Duration,
    cors: Option<&std::sync::Arc<crate::server::adapter::ResolvedCors>>,
    peer: Option<&crate::PeerAddr>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<Outcome, std::io::Error>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error>,
    T: AsyncRead + AsyncWrite + Unpin,
{
    // Biggest single allocation per connection. Starting it empty is safe,
    // BytesMut grows from 64 on the first chunk_mut, but it ramps and every
    // early read pays for it. Reserve after the socket says readable instead.
    let mut read = BytesMut::with_capacity(BUFFER);
    // The write buffer can be lazy: a connection that is only held open and
    // never answered needs none. 5000 idle connections measured 5.8 KB of
    // resident memory each before, 3.9 KB after.
    let mut write = BytesMut::new();
    let mut small_runs: u8 = 0;

    loop {
        // Clock for the whole head, armed by its first byte below.
        let mut head_began: Option<tokio::time::Instant> = None;

        // Fill until we have a whole head, or the peer stops talking.
        let parsed = loop {
            // Look for the HTTP/2 preface before parsing, not after. httparse
            // reads "PRI * HTTP/2.0" as a request with a version it refuses,
            // so parsing first means answering a 400 to what is really a
            // protocol handshake, and the client sees that where it expects
            // a SETTINGS frame.
            if io::looks_like_h2(&read) {
                // a prefix is neither h2 yet nor HTTP/1.1, so do not parse it
                if read.len() >= io::H2_PREFACE_LEN {
                    return Ok(Outcome::NotOurProtocol(read));
                }
            } else {
                match parse::parse(&read, MAX_HEAD) {
                    Ok(Some(parsed)) => break parsed,
                    Ok(None) => {}
                    Err(refused) => {
                        let _ = refuse(socket, &mut write, &refused).await;
                        return Ok(Outcome::Done);
                    }
                }
            }

            // An idle keep-alive connection has nothing to finish, so a
            // shutdown closes it at once rather than holding the drain open
            // for a request that may never come.
            if read.is_empty() && *shutdown.borrow_and_update() {
                return Ok(Outcome::Done);
            }

            let before = read.len();
            let idle = read.is_empty();
            // An idle keep-alive connection is not yet delivering a head, so
            // the total deadline starts at the first byte rather than here.
            // Bytes left over from a pipelined request count as that byte.
            if head_began.is_none() && !idle {
                head_began = Some(tokio::time::Instant::now());
            }
            let left = head_began
                .map(|began| head_timeout.saturating_sub(began.elapsed()))
                .unwrap_or(HEAD_IDLE);
            let read_more = tokio::time::timeout(
                left.min(HEAD_IDLE),
                tokio::io::AsyncReadExt::read_buf(socket, &mut read),
            );
            let outcome = tokio::select! {
                outcome = read_more => outcome,
                _ = shutdown.changed(), if idle => return Ok(Outcome::Done),
            };
            match outcome {
                // A head that ran out of time gets told so; a peer that went
                // quiet without finishing one is dropped without a word,
                // since it is either broken or not making a request at all.
                Err(_elapsed) => {
                    if head_began.is_some_and(|began| began.elapsed() >= head_timeout) {
                        let _ = timed_out(socket, &mut write).await;
                    }
                    return Ok(Outcome::Done);
                }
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
        // Chunked framing is HTTP/1.1 and later. A 1.0 peer would read the
        // chunk headers as body.
        let chunked = parsed.version >= http::Version::HTTP_11;

        // Drop the head; what is left is the start of the body.
        {
            use bytes::Buf;
            read.advance(parsed.head_len);
        }

        // An upload we are going to refuse should not be invited first.
        if let parse::Framing::Length(len) = parsed.framing {
            if max_body > 0 && len > max_body {
                let _ = too_large(socket, &mut write).await;
                return Ok(Outcome::Done);
            }
        }

        if parsed.expects_continue {
            socket.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
        }

        let body = match io::read_body(socket, &mut read, parsed.framing, max_body, body_idle).await {
            Ok(body) => body,
            Err(io::ReadError::Io(e)) => return Err(e),
            Err(io::ReadError::TimedOut) => return Ok(Outcome::Done),
            Err(io::ReadError::TooLarge) => {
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
        if let Some(peer) = peer {
            request.extensions_mut().insert(peer.clone());
        }

        // Kept for the log line and the CORS headers, both of which are
        // written after the request has been consumed.
        let method = request.method().clone();
        let uri = request.uri().clone();
        let cors_req = cors.map(|_| crate::server::adapter::CorsRequest::from_headers(request.headers()));

        let (status, mut headers, payload) = match crate::service::ready_then_call(service, request).await {
            Ok(response) => {
                let (parts, body) = response.0.into_parts();
                // Bytes already in hand go out in one write with a length,
                // which is nearly every response. A body that is still
                // being produced is framed as it arrives instead, so a
                // handler that sends and then waits reaches the client.
                let payload = match &body {
                    Body::Empty | Body::Full(_) => Payload::Buffered(collect(body).await),
                    _ => Payload::Streaming(body),
                };
                (parts.status, parts.headers, payload)
            }
            Err(error) => {
                crate::server::adapter::log_failure(&method, &uri, &error);
                if error.is_server_error() {
                    keep_alive = false;
                }
                let (status, headers, bytes) = render_error(&error);
                (status, headers, Payload::Buffered(bytes))
            }
        };

        // BodyAdapter adds these on hyper's path, which this one never
        // reaches, so `Server::with_cors` has to be honoured here too.
        if let (Some(cors), Some(r)) = (cors, &cors_req) {
            cors.apply(&mut headers, r);
        }

        let written = match payload {
            Payload::Buffered(bytes) => {
                io::write_response(
                    socket,
                    &mut write,
                    status,
                    &headers,
                    &bytes,
                    io::Wire { keep_alive, head_only, chunked: false, idle: write_idle },
                )
                .await?;
                bytes.len()
            }
            Payload::Streaming(body) => {
                let reusable = io::write_streaming_response(
                    socket,
                    &mut write,
                    status,
                    &headers,
                    body,
                    io::Wire { keep_alive, head_only, chunked, idle: write_idle },
                )
                .await?;
                keep_alive = reusable;
                0
            }
        };

        // The response is out. A shutdown that arrived while it was being
        // written is honoured now, with the client answered rather than cut
        // off mid-reply.
        if !keep_alive || *shutdown.borrow_and_update() {
            return Ok(Outcome::Done);
        }

        // A connection that keeps sending large requests keeps its buffers:
        // reallocating between them costs far more than holding them.
        let oversized = read.capacity() > BUFFER_HIGH_WATER || write.capacity() > BUFFER_HIGH_WATER;
        let was_small = written <= BUFFER_HIGH_WATER;
        small_runs = if oversized && was_small {
            small_runs.saturating_add(1)
        } else {
            0
        };

        if small_runs >= SHRINK_AFTER {
            small_runs = 0;
            if read.is_empty() {
                read = BytesMut::with_capacity(BUFFER);
            }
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
    let body = crate::error::error_body(error);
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
        io::Wire { keep_alive: false, head_only: false, chunked: false, idle: Some(REFUSAL_WRITE_TIMEOUT) },
    )
    .await
}

async fn timed_out<S>(socket: &mut S, write: &mut BytesMut) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    io::write_response(
        socket,
        write,
        StatusCode::REQUEST_TIMEOUT,
        &HeaderMap::new(),
        b"request head timed out",
        io::Wire { keep_alive: false, head_only: false, chunked: false, idle: Some(REFUSAL_WRITE_TIMEOUT) },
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
        io::Wire { keep_alive: false, head_only: false, chunked: false, idle: Some(REFUSAL_WRITE_TIMEOUT) },
    )
    .await
}
