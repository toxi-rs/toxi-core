//! Writing a response back out.
//!
//! Two shapes: a body already in hand, which goes out in one write with a
//! content-length, and a body still being produced, which is framed as
//! chunks with the head flushed before the first frame is asked for.

use bytes::BytesMut;
use http::{HeaderMap, StatusCode};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// A response body larger than this is sent beside the head rather than
/// copied in with it, so a connection's write buffer is not left as large as
/// the largest response it ever sent. Below it the copy is the cheaper of
/// the two.
const INLINE_BODY: usize = 2 * 1024;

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

    if !head_only && status_allows_body(status) && !body.is_empty() {
        if body.len() <= INLINE_BODY {
            // Cheaper to copy than to hand the kernel a second iovec.
            out.extend_from_slice(body);
            guarded::<S, _>(write_idle, socket.write_all(out)).await?;
        } else {
            guarded::<S, _>(write_idle, write_all_vectored(socket, &out[..], body)).await?;
        }
    } else {
        guarded::<S, _>(write_idle, socket.write_all(out)).await?;
    }
    guarded::<S, _>(write_idle, socket.flush()).await
}

/// Head and body in one syscall without joining them in memory first.
async fn write_all_vectored<S>(socket: &mut S, head: &[u8], body: &[u8]) -> std::io::Result<()>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    use std::io::IoSlice;
    let mut parts = [IoSlice::new(head), IoSlice::new(body)];
    let mut rest = &mut parts[..];
    while !rest.is_empty() {
        let written = socket.write_vectored(&rest[..]).await?;
        if written == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::WriteZero));
        }
        IoSlice::advance_slices(&mut rest, written);
    }
    Ok(())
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

#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
