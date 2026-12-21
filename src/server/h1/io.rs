//! Reading bodies off the wire and writing responses back.

use bytes::{Bytes, BytesMut};
use http::{HeaderMap, StatusCode};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::parse::Framing;

/// A chunk header longer than this is not a chunk header. It bounds the
/// extension too, which we skip but still have to read.
const MAX_CHUNK_LINE: usize = 32;
/// Every trailer after the final chunk, together. Trailers are rare and
/// small; without a bound the loop below reads until the peer sends a CRLF,
/// which it never has to.
const MAX_TRAILERS: usize = 8 * 1024;

/// Why a request body could not be read.
#[derive(Debug)]
pub(crate) enum ReadError {
    Io(std::io::Error),
    /// Chunked encoding that does not decode.
    Malformed,
    /// Larger than the server accepts.
    TooLarge,
    /// The peer went away mid-body.
    Incomplete,
    /// Nothing arrived within the idle window.
    TimedOut,
}

impl From<std::io::Error> for ReadError {
    fn from(e: std::io::Error) -> Self {
        ReadError::Io(e)
    }
}

/// One read, abandoned if nothing arrives within `idle`. The clock restarts
/// on every call, so it measures silence, not total time.
///
/// The read is polled once before any timer exists: data that is already
/// there costs no timer registration, only a read that would block does.
async fn fill<S>(socket: &mut S, buf: &mut BytesMut, idle: Duration) -> Result<(), ReadError>
where
    S: tokio::io::AsyncRead + Unpin,
{
    use std::future::Future;
    use std::task::Poll;

    let before = buf.len();
    let mut read = std::pin::pin!(socket.read_buf(buf));
    let first = std::future::poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await;
    let result = match first {
        Poll::Ready(done) => done,
        Poll::Pending => match tokio::time::timeout(idle, read).await {
            Ok(done) => done,
            Err(_) => return Err(ReadError::TimedOut),
        },
    };
    match result {
        Err(e) => Err(e.into()),
        Ok(0) if buf.len() == before => Err(ReadError::Incomplete),
        Ok(_) => Ok(()),
    }
}

/// Read a whole request body into memory.
///
/// Bodies are buffered rather than streamed. Every extractor collects the body
/// anyway, and buffering removes a whole class of lifetime and framing bugs
/// from the connection loop. The limit is what keeps that honest.
pub(crate) async fn read_body<S>(
    socket: &mut S,
    buf: &mut BytesMut,
    framing: Framing,
    limit: usize,
    idle: Duration,
) -> Result<Bytes, ReadError>
where
    S: tokio::io::AsyncRead + Unpin,
{
    match framing {
        Framing::None => Ok(Bytes::new()),
        Framing::Length(len) => {
            if limit > 0 && len > limit {
                return Err(ReadError::TooLarge);
            }
            while buf.len() < len {
                fill(socket, buf, idle).await?;
            }
            Ok(buf.split_to(len).freeze())
        }
        Framing::Chunked => read_chunked(socket, buf, limit, idle).await,
    }
}

async fn read_chunked<S>(
    socket: &mut S,
    buf: &mut BytesMut,
    limit: usize,
    idle: Duration,
) -> Result<Bytes, ReadError>
where
    S: tokio::io::AsyncRead + Unpin,
{
    let mut body = BytesMut::new();

    loop {
        // chunk-size [;ext] CRLF
        let line_end = loop {
            if let Some(i) = find_crlf(buf) {
                break i;
            }
            if buf.len() > MAX_CHUNK_LINE {
                return Err(ReadError::Malformed);
            }
            fill(socket, buf, idle).await?;
        };

        // The loop above only bounds a line it is still waiting for. A line
        // that arrived whole, extension and all, is measured here.
        if line_end > MAX_CHUNK_LINE {
            return Err(ReadError::Malformed);
        }

        let line = &buf[..line_end];
        // A chunk extension after ';' is allowed and ignored.
        let size_text = line.split(|b| *b == b';').next().unwrap_or(line);
        let size = chunk_size(size_text).ok_or(ReadError::Malformed)?;
        buf.advance_past(line_end + 2);

        if size == 0 {
            // Trailers, then a final CRLF.
            let mut trailer_bytes = 0usize;
            loop {
                let mut searched = 0usize;
                let end = loop {
                    if let Some(i) = find_crlf_from(buf, searched) {
                        break i;
                    }
                    // Everything but a trailing CR has been looked at.
                    searched = buf.len().saturating_sub(1);
                    if buf.len() > MAX_TRAILERS {
                        return Err(ReadError::Malformed);
                    }
                    fill(socket, buf, idle).await?;
                };
                trailer_bytes = trailer_bytes.saturating_add(end + 2);
                if trailer_bytes > MAX_TRAILERS {
                    return Err(ReadError::Malformed);
                }
                buf.advance_past(end + 2);
                if end == 0 {
                    break;
                }
            }
            return Ok(body.freeze());
        }

        // ffffffffffffffff wraps both the limit test and `size + 2`.
        let Some(total) = body.len().checked_add(size) else {
            return Err(ReadError::TooLarge);
        };
        if limit > 0 && total > limit {
            return Err(ReadError::TooLarge);
        }
        let Some(need) = size.checked_add(2) else {
            return Err(ReadError::Malformed);
        };

        while buf.len() < need {
            fill(socket, buf, idle).await?;
        }
        body.extend_from_slice(&buf[..size]);
        if &buf[size..size + 2] != b"\r\n" {
            return Err(ReadError::Malformed);
        }
        buf.advance_past(size + 2);
    }
}

/// chunk-size is 1*HEXDIG and nothing else. `from_str_radix` also takes a
/// leading `+`, and `trim` took surrounding space: a proxy that reads either
/// of those differently is how a second request gets smuggled past it.
fn chunk_size(text: &[u8]) -> Option<usize> {
    if text.is_empty() {
        return None;
    }
    let mut size: usize = 0;
    for byte in text {
        let digit = match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            b'A'..=b'F' => byte - b'A' + 10,
            _ => return None,
        };
        size = size.checked_mul(16)?.checked_add(digit as usize)?;
    }
    Some(size)
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    find_crlf_from(buf, 0)
}

/// `find_crlf`, resuming at `from`, so a loop that reads more bytes does not
/// rescan what it has already looked at.
fn find_crlf_from(buf: &[u8], from: usize) -> Option<usize> {
    if from >= buf.len() {
        return None;
    }
    buf[from..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|i| i + from)
}

/// `BytesMut::advance` without pulling in the Buf trait at every call site.
trait AdvancePast {
    fn advance_past(&mut self, n: usize);
}

impl AdvancePast for BytesMut {
    fn advance_past(&mut self, n: usize) {
        use bytes::Buf;
        self.advance(n);
    }
}

/// Write a response head and body into `out`, then flush it to the socket.
///
/// `out` is the connection's buffer, reused across requests, so a steady
/// keep-alive connection does not allocate to answer.
pub(crate) async fn write_response<S>(
    socket: &mut S,
    out: &mut BytesMut,
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
    wire: Wire,
) -> std::io::Result<()>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    let Wire { keep_alive, head_only, chunked: _, idle: write_idle } = wire;
    out.clear();
    out.extend_from_slice(b"HTTP/1.1 ");
    out.extend_from_slice(status.as_str().as_bytes());
    out.extend_from_slice(b" ");
    out.extend_from_slice(status.canonical_reason().unwrap_or("Unknown").as_bytes());
    out.extend_from_slice(b"\r\n");

    let mut saw_length = false;
    for (name, value) in headers {
        // We decide framing and connection reuse, not the handler. A length
        // that disagrees with the body would leave the next response on a
        // keep-alive connection starting mid-body. HEAD sends no body, so
        // there its length is the handler's to state.
        if name == http::header::CONTENT_LENGTH {
            if !head_only {
                continue;
            }
            saw_length = true;
        }
        if name == http::header::TRANSFER_ENCODING || name == http::header::CONNECTION {
            continue;
        }
        out.extend_from_slice(name.as_str().as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(value.as_bytes());
        out.extend_from_slice(b"\r\n");
    }

    if !saw_length && status_allows_body(status) {
        out.extend_from_slice(b"content-length: ");
        let mut digits = itoa_buf();
        out.extend_from_slice(write_usize(&mut digits, body.len()));
        out.extend_from_slice(b"\r\n");
    }

    out.extend_from_slice(if keep_alive {
        b"connection: keep-alive\r\n"
    } else {
        b"connection: close\r\n"
    });
    out.extend_from_slice(b"\r\n");

    if !head_only && status_allows_body(status) {
        out.extend_from_slice(body);
    }

    guarded::<S, _>(write_idle, socket.write_all(out)).await?;
    guarded::<S, _>(write_idle, socket.flush()).await
}

/// How a response is framed, and how long a write may block.
///
/// These travelled as four trailing positional arguments, which at the
/// call site was `true, false, true, None`.
#[derive(Clone, Copy)]
pub(crate) struct Wire {
    /// Whether the connection may carry another request after this one.
    pub keep_alive: bool,
    /// A HEAD request: headers only, whatever the handler produced.
    pub head_only: bool,
    /// Chunked framing. HTTP/1.0 peers cannot read it.
    pub chunked: bool,
    /// How long a single write may be blocked on the socket.
    pub idle: Option<Duration>,
}

/// Write a response whose body is not in hand yet, framing it as it arrives.
///
/// The head goes out before the first frame is asked for, so a handler that
/// sends something and then waits does not hold the client at the status
/// line. Chunked framing needs HTTP/1.1; an HTTP/1.0 peer gets the bytes
/// raw and the connection closed to delimit them.
///
/// Returns whether the connection can carry another request.
pub(crate) async fn write_streaming_response<S>(
    socket: &mut S,
    out: &mut BytesMut,
    status: StatusCode,
    headers: &HeaderMap,
    mut body: crate::types::Body,
    wire: Wire,
) -> std::io::Result<bool>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    let Wire { keep_alive, head_only, chunked, idle: write_idle } = wire;
    let sends_body = !head_only && status_allows_body(status);

    out.clear();
    out.extend_from_slice(b"HTTP/1.1 ");
    out.extend_from_slice(status.as_str().as_bytes());
    out.extend_from_slice(b" ");
    out.extend_from_slice(status.canonical_reason().unwrap_or("Unknown").as_bytes());
    out.extend_from_slice(b"\r\n");

    for (name, value) in headers {
        // Framing is ours, same as the buffered path. A handler cannot know
        // the length of a body it has not produced yet.
        if name == http::header::CONTENT_LENGTH
            || name == http::header::TRANSFER_ENCODING
            || name == http::header::CONNECTION
        {
            continue;
        }
        out.extend_from_slice(name.as_str().as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(value.as_bytes());
        out.extend_from_slice(b"\r\n");
    }

    if sends_body && chunked {
        out.extend_from_slice(b"transfer-encoding: chunked\r\n");
    }
    if !sends_body {
        out.extend_from_slice(b"content-length: 0\r\n");
    }

    // Without chunks the only delimiter left is the close.
    let reusable = keep_alive && (chunked || !sends_body);
    out.extend_from_slice(if reusable {
        b"connection: keep-alive\r\n"
    } else {
        b"connection: close\r\n"
    });
    out.extend_from_slice(b"\r\n");

    guarded::<S, _>(write_idle, socket.write_all(out)).await?;
    guarded::<S, _>(write_idle, socket.flush()).await?;
    out.clear();

    if !sends_body {
        return Ok(reusable);
    }

    use http_body_util::BodyExt;
    let mut complete = true;
    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(_) => {
                complete = false;
                break;
            }
        };
        let Some(data) = frame.data_ref() else { continue };
        if data.is_empty() {
            continue;
        }
        if chunked {
            out.clear();
            let mut digits = hex_buf();
            out.extend_from_slice(write_hex(&mut digits, data.len()));
            out.extend_from_slice(b"\r\n");
            guarded::<S, _>(write_idle, socket.write_all(out)).await?;
            // Straight from the frame. Copying it through the connection
            // buffer would leave that buffer as large as the largest frame
            // for as long as the connection lives.
            guarded::<S, _>(write_idle, socket.write_all(data)).await?;
            guarded::<S, _>(write_idle, socket.write_all(b"\r\n")).await?;
        } else {
            guarded::<S, _>(write_idle, socket.write_all(data)).await?;
        }
        guarded::<S, _>(write_idle, socket.flush()).await?;
    }
    out.clear();

    if !complete {
        // There is no way to say "this is short" inside a chunked body. Not
        // sending the terminator and hanging up is the difference between a
        // truncated response and one that looks finished.
        return Ok(false);
    }

    if chunked {
        guarded::<S, _>(write_idle, socket.write_all(b"0\r\n\r\n")).await?;
        guarded::<S, _>(write_idle, socket.flush()).await?;
    }
    Ok(reusable)
}

/// One write, abandoned if the socket takes longer than `idle` to accept it.
///
/// This measures time blocked on the socket, not time between frames: a
/// handler with nothing to send yet is awaiting its own body, not this. So
/// an event stream that ticks once a minute is unaffected, while a reader
/// that stops reading fills the send buffer and is cut off.
async fn guarded<S, F>(idle: Option<Duration>, op: F) -> std::io::Result<()>
where
    S: ?Sized,
    F: std::future::Future<Output = std::io::Result<()>>,
{
    match idle {
        None => op.await,
        Some(limit) => match tokio::time::timeout(limit, op).await {
            Ok(result) => result,
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the client stopped reading",
            )),
        },
    }
}

/// 1xx, 204 and 304 carry no body, whatever the handler produced.
fn status_allows_body(status: StatusCode) -> bool {
    !(status.is_informational()
        || status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED)
}

fn itoa_buf() -> [u8; 20] {
    [0; 20]
}

fn hex_buf() -> [u8; 16] {
    [0; 16]
}

fn write_hex(buf: &mut [u8; 16], mut value: usize) -> &[u8] {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    if value == 0 {
        buf[0] = b'0';
        return &buf[..1];
    }
    let mut i = buf.len();
    while value > 0 {
        i -= 1;
        buf[i] = DIGITS[value & 0xf];
        value >>= 4;
    }
    &buf[i..]
}

fn write_usize(buf: &mut [u8; 20], mut value: usize) -> &[u8] {
    if value == 0 {
        buf[0] = b'0';
        return &buf[..1];
    }
    let mut i = buf.len();
    while value > 0 {
        i -= 1;
        buf[i] = b'0' + (value % 10) as u8;
        value /= 10;
    }
    &buf[i..]
}

/// Does this look like an HTTP/2 connection preface rather than HTTP/1?
/// hyper only recognises the preface with all of it in one buffer.
pub(crate) const H2_PREFACE_LEN: usize = 24;

pub(crate) fn looks_like_h2(buf: &[u8]) -> bool {
    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    let n = buf.len().min(PREFACE.len());
    n > 0 && buf[..n] == PREFACE[..n]
}

#[cfg(test)]
mod tests {
    use super::*;

    use futures_util::StreamExt as _;

    fn streaming_body(frames: Vec<&'static str>) -> crate::types::Body {
        let items = frames
            .into_iter()
            .map(|f| Ok::<_, hyper::Error>(http_body::Frame::data(Bytes::from_static(f.as_bytes()))))
            .collect::<Vec<_>>();
        crate::types::Body::new(http_body_util::StreamBody::new(
            futures_util::stream::iter(items),
        ))
    }

    #[tokio::test]
    async fn a_streaming_body_is_chunked_not_measured() {
        let mut sink: Vec<u8> = Vec::new();
        let mut out = BytesMut::new();
        let reusable = write_streaming_response(
            &mut sink,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            streaming_body(vec!["one", "two"]),
            Wire { keep_alive: true, head_only: false, chunked: true, idle: None },
        )
        .await
        .unwrap();

        let text = String::from_utf8(sink).unwrap();
        assert!(reusable, "chunked framing leaves the connection usable");
        assert!(text.contains("transfer-encoding: chunked"), "{text}");
        assert!(!text.contains("content-length"), "{text}");
        assert!(text.contains("3\r\none\r\n"), "{text}");
        assert!(text.contains("3\r\ntwo\r\n"), "{text}");
        assert!(text.ends_with("0\r\n\r\n"), "{text}");
    }

    /// A sink that reports what reached it so far, so the test can see
    /// whether the head went out before the body finished.
    #[derive(Clone, Default)]
    struct Spy(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl tokio::io::AsyncWrite for Spy {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            self.0.lock().unwrap().extend_from_slice(buf);
            std::task::Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn the_head_goes_out_before_the_body_ends() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        // One frame, then a wait that only the test can end.
        let stream = futures_util::stream::once(async move {
            Ok::<_, hyper::Error>(http_body::Frame::data(Bytes::from_static(b"first")))
        })
        .chain(futures_util::stream::once(async move {
            let _ = release_rx.await;
            Ok::<_, hyper::Error>(http_body::Frame::data(Bytes::from_static(b"last")))
        }));
        let body = crate::types::Body::new(http_body_util::StreamBody::new(stream));

        let spy = Spy::default();
        let seen = spy.0.clone();
        let mut writer = spy;
        let task = tokio::spawn(async move {
            let mut out = BytesMut::new();
            write_streaming_response(
                &mut writer,
                &mut out,
                StatusCode::OK,
                &HeaderMap::new(),
                body,
                Wire { keep_alive: true, head_only: false, chunked: true, idle: None },
            )
            .await
        });

        // The handler is still waiting. The client should already have the
        // head and the first frame.
        for _ in 0..200 {
            if seen.lock().unwrap().windows(5).any(|w| w == b"first") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let early = String::from_utf8_lossy(&seen.lock().unwrap().clone()).to_string();
        assert!(
            early.starts_with("HTTP/1.1 200 OK"),
            "no head before the body finished: {early:?}"
        );
        assert!(early.contains("first"), "no first frame yet: {early:?}");
        assert!(!early.contains("last"), "the body is not finished: {early:?}");

        release_tx.send(()).unwrap();
        task.await.unwrap().unwrap();
        let full = String::from_utf8_lossy(&seen.lock().unwrap().clone()).to_string();
        assert!(full.ends_with("0\r\n\r\n"), "{full}");
    }

    #[tokio::test]
    async fn a_stream_that_breaks_does_not_look_finished() {
        let (tx, body) = crate::types::Body::channel();
        tokio::spawn(async move {
            tx.send(Bytes::from_static(b"half")).await.unwrap();
            tx.abort(crate::types::BodyError::new("the export cursor died"))
                .await;
        });
        let mut sink: Vec<u8> = Vec::new();
        let mut out = BytesMut::new();
        let reusable = write_streaming_response(
            &mut sink,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            body,
            Wire { keep_alive: true, head_only: false, chunked: true, idle: None },
        )
        .await
        .unwrap();
        let text = String::from_utf8(sink).unwrap();
        assert!(text.contains("4\r\nhalf\r\n"), "{text}");
        // The terminator is what says "complete". Withholding it, and the
        // connection, is the only way HTTP/1.1 has of saying "short".
        assert!(!text.contains("0\r\n\r\n"), "terminator was sent: {text}");
        assert!(!reusable, "connection offered for reuse after a failed body");
    }

    #[tokio::test]
    async fn a_stream_that_ends_cleanly_gets_its_terminator() {
        let (tx, body) = crate::types::Body::channel();
        tokio::spawn(async move {
            tx.send(Bytes::from_static(b"half")).await.unwrap();
        });
        let mut sink: Vec<u8> = Vec::new();
        let mut out = BytesMut::new();
        let reusable = write_streaming_response(
            &mut sink,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            body,
            Wire { keep_alive: true, head_only: false, chunked: true, idle: None },
        )
        .await
        .unwrap();
        let text = String::from_utf8(sink).unwrap();
        assert!(text.ends_with("0\r\n\r\n"), "no terminator: {text}");
        assert!(reusable);
    }

    /// A socket that accepts the head and then never takes another byte,
    /// which is what a client that stopped reading looks like once its
    /// window closes.
    struct Deaf {
        taken: usize,
    }

    impl tokio::io::AsyncWrite for Deaf {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if self.taken == 0 {
                self.taken += buf.len();
                return std::task::Poll::Ready(Ok(buf.len()));
            }
            std::task::Poll::Pending
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_reading_is_let_go() {
        let (tx, body) = crate::types::Body::channel();
        tokio::spawn(async move {
            for _ in 0..8 {
                if tx.send(Bytes::from_static(b"chunk")).await.is_err() {
                    return;
                }
            }
        });
        let mut deaf = Deaf { taken: 0 };
        let mut out = BytesMut::new();
        let outcome = write_streaming_response(
            &mut deaf,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            body,
            Wire {
                keep_alive: true,
                head_only: false,
                chunked: true,
                idle: Some(Duration::from_secs(5)),
            },
        )
        .await;
        let err = outcome.expect_err("a write that never completes should not return Ok");
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn without_the_timeout_a_deaf_client_is_held_forever() {
        let (tx, body) = crate::types::Body::channel();
        tokio::spawn(async move {
            for _ in 0..8 {
                if tx.send(Bytes::from_static(b"chunk")).await.is_err() {
                    return;
                }
            }
        });
        let mut deaf = Deaf { taken: 0 };
        let mut out = BytesMut::new();
        let held = tokio::time::timeout(
            Duration::from_secs(3600),
            write_streaming_response(
                &mut deaf,
                &mut out,
                StatusCode::OK,
                &HeaderMap::new(),
                body,
                Wire {
                    keep_alive: true,
                    head_only: false,
                    chunked: true,
                    idle: None,
                },
            ),
        )
        .await;
        assert!(held.is_err(), "unset means never, and it returned instead");
    }

    #[tokio::test]
    async fn an_http_1_0_peer_gets_the_bytes_raw_and_a_close() {
        let mut sink: Vec<u8> = Vec::new();
        let mut out = BytesMut::new();
        let reusable = write_streaming_response(
            &mut sink,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            streaming_body(vec!["one", "two"]),
            Wire { keep_alive: true, head_only: false, chunked: false, idle: None },
        )
        .await
        .unwrap();
        let text = String::from_utf8(sink).unwrap();
        assert!(!reusable, "nothing delimits the body but the close");
        assert!(text.contains("connection: close"), "{text}");
        assert!(!text.contains("transfer-encoding"), "{text}");
        assert!(text.ends_with("onetwo"), "{text}");
    }

    #[tokio::test]
    async fn a_head_request_streams_no_body() {
        let mut sink: Vec<u8> = Vec::new();
        let mut out = BytesMut::new();
        write_streaming_response(
            &mut sink,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            streaming_body(vec!["one"]),
            Wire { keep_alive: true, head_only: true, chunked: true, idle: None },
        )
        .await
        .unwrap();
        let text = String::from_utf8(sink).unwrap();
        assert!(!text.contains("one"), "{text}");
        assert!(!text.contains("transfer-encoding"), "{text}");
    }

    const IDLE: Duration = Duration::from_secs(30);

    async fn read(raw: &str, framing: Framing, limit: usize) -> Result<Bytes, ReadError> {
        let mut socket = std::io::Cursor::new(raw.as_bytes().to_vec());
        let mut buf = BytesMut::new();
        read_body(&mut socket, &mut buf, framing, limit, IDLE).await
    }

    #[tokio::test]
    async fn a_counted_body_reads_exactly() {
        let got = read("hello world", Framing::Length(11), 0).await.unwrap();
        assert_eq!(&got[..], b"hello world");
    }

    #[tokio::test]
    async fn a_short_counted_body_is_an_error_not_a_truncation() {
        assert!(matches!(
            read("hel", Framing::Length(11), 0).await,
            Err(ReadError::Incomplete)
        ));
    }

    #[tokio::test]
    async fn a_chunked_body_reassembles() {
        let got = read("5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n", Framing::Chunked, 0)
            .await
            .unwrap();
        assert_eq!(&got[..], b"hello world");
    }

    #[tokio::test]
    async fn chunk_extensions_are_ignored() {
        let got = read("5;a=b\r\nhello\r\n0\r\n\r\n", Framing::Chunked, 0)
            .await
            .unwrap();
        assert_eq!(&got[..], b"hello");
    }

    #[tokio::test]
    async fn trailers_are_consumed() {
        let got = read("5\r\nhello\r\n0\r\nX-A: 1\r\n\r\n", Framing::Chunked, 0)
            .await
            .unwrap();
        assert_eq!(&got[..], b"hello");
    }

    #[tokio::test]
    async fn a_bad_chunk_size_is_refused() {
        assert!(matches!(
            read("zz\r\nhello\r\n0\r\n\r\n", Framing::Chunked, 0).await,
            Err(ReadError::Malformed)
        ));
    }

    #[tokio::test]
    async fn a_chunk_not_followed_by_crlf_is_refused() {
        assert!(matches!(
            read("5\r\nhelloXX0\r\n\r\n", Framing::Chunked, 0).await,
            Err(ReadError::Malformed)
        ));
    }

    #[tokio::test]
    async fn the_limit_applies_to_both_framings() {
        assert!(matches!(
            read("hello world", Framing::Length(11), 4).await,
            Err(ReadError::TooLarge)
        ));
        assert!(matches!(
            read("5\r\nhello\r\n0\r\n\r\n", Framing::Chunked, 4).await,
            Err(ReadError::TooLarge)
        ));
    }

    #[tokio::test]
    async fn no_body_reads_nothing() {
        let got = read("", Framing::None, 0).await.unwrap();
        assert!(got.is_empty());
    }

    #[test]
    fn numbers_render_without_allocating() {
        let mut b = itoa_buf();
        assert_eq!(write_usize(&mut b, 0), b"0");
        assert_eq!(write_usize(&mut b, 7), b"7");
        assert_eq!(write_usize(&mut b, 1234567), b"1234567");
    }

    #[test]
    fn the_h2_preface_is_recognised_even_partially() {
        assert!(looks_like_h2(b"PRI * HTTP/2.0\r\n"));
        assert!(looks_like_h2(b"PRI"));
        assert!(!looks_like_h2(b"GET / HTTP/1.1"));
        assert!(!looks_like_h2(b""));
    }

    #[tokio::test]
    async fn a_response_without_a_body_does_not_get_one() {
        let mut out = BytesMut::new();
        let mut sink: Vec<u8> = Vec::new();
        write_response(
            &mut sink,
            &mut out,
            StatusCode::NO_CONTENT,
            &HeaderMap::new(),
            b"ignored",
            Wire { keep_alive: true, head_only: false, chunked: false, idle: None },
        )
        .await
        .unwrap();
        let text = String::from_utf8(sink).unwrap();
        assert!(text.starts_with("HTTP/1.1 204 No Content\r\n"), "{text}");
        assert!(!text.contains("ignored"));
        assert!(!text.contains("content-length"));
    }

    #[tokio::test]
    async fn a_head_request_gets_the_length_but_no_body() {
        let mut out = BytesMut::new();
        let mut sink: Vec<u8> = Vec::new();
        write_response(
            &mut sink,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            b"hello",
            Wire { keep_alive: true, head_only: true, chunked: false, idle: None },
        )
        .await
        .unwrap();
        let text = String::from_utf8(sink).unwrap();
        assert!(text.contains("content-length: 5"), "{text}");
        assert!(!text.ends_with("hello"), "{text}");
    }

    #[tokio::test]
    async fn a_handlers_framing_headers_are_not_trusted() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::TRANSFER_ENCODING, "chunked".parse().unwrap());
        headers.insert(http::header::CONNECTION, "keep-alive".parse().unwrap());
        let mut out = BytesMut::new();
        let mut sink: Vec<u8> = Vec::new();
        write_response(&mut sink, &mut out, StatusCode::OK, &headers, b"hi", Wire { keep_alive: false, head_only: false, chunked: false, idle: None })
            .await
            .unwrap();
        let text = String::from_utf8(sink).unwrap().to_lowercase();
        assert!(!text.contains("transfer-encoding"), "{text}");
        assert_eq!(text.matches("connection:").count(), 1, "{text}");
        assert!(text.contains("connection: close"), "{text}");
    }

    /// The connection buffer is 8KiB, so a whole chunk line usually arrives
    /// in one read with its CRLF. The size-line loop only bounds a line it is
    /// still waiting for, so this is the path that has to be bounded too.
    async fn read_buffered(raw: &[u8], limit: usize) -> Result<Bytes, ReadError> {
        let mut socket = std::io::Cursor::new(raw.to_vec());
        let mut buf = BytesMut::with_capacity(8 * 1024);
        read_body(&mut socket, &mut buf, Framing::Chunked, limit, IDLE).await
    }

    #[tokio::test]
    async fn a_long_chunk_extension_is_refused() {
        let raw = format!("5;{}=1\r\nhello\r\n0\r\n\r\n", "a".repeat(2000));
        assert!(matches!(
            read_buffered(raw.as_bytes(), 0).await,
            Err(ReadError::Malformed)
        ));
    }

    /// chunk-size is 1*HEXDIG. Anything our hex parser is more generous about
    /// than a proxy in front of us is a way to smuggle a body past it.
    #[tokio::test]
    async fn a_chunk_size_must_be_plain_hex_digits() {
        for bad in ["+5", " 5", "5 ", "\t5", "0x5", "-5", ""] {
            let raw = format!("{bad}\r\nhello\r\n0\r\n\r\n");
            assert!(
                read_buffered(raw.as_bytes(), 0).await.is_err(),
                "accepted chunk size {bad:?}"
            );
        }
        // Leading zeros are legal.
        let got = read_buffered(b"00005\r\nhello\r\n0\r\n\r\n", 0).await.unwrap();
        assert_eq!(&got[..], b"hello");
    }

    /// A handler that states a length its body does not match would leave the
    /// next response on the connection starting mid-body.
    #[tokio::test]
    async fn a_handlers_content_length_does_not_frame_the_response() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_LENGTH, "100".parse().unwrap());
        let mut out = BytesMut::new();
        let mut sink: Vec<u8> = Vec::new();
        write_response(&mut sink, &mut out, StatusCode::OK, &headers, b"hi", Wire { keep_alive: true, head_only: false, chunked: false, idle: None })
            .await
            .unwrap();
        let text = String::from_utf8(sink).unwrap().to_lowercase();
        assert_eq!(text.matches("content-length:").count(), 1, "{text}");
        assert!(text.contains("content-length: 2"), "{text}");
    }
}
