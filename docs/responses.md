# Responses and bodies

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

## Response

`Response` is `toxi_core::types::ToxiResponse`, a newtype over
`http::Response<Body>` that derefs and deref-muts to the inner response, so
`status()`, `headers()`, `headers_mut()`, `extensions_mut()` and the rest of
the `http` API are all there. `into_inner()` unwraps it, and
`From<http::Response<Body>>` wraps one.

| Constructor | Content type | Status |
| --- | --- | --- |
| `Response::text(impl Into<String>)` | `text/plain` | 200 |
| `Response::html(impl Into<String>)` | `text/html` | 200 |
| `Response::json<T: Serialize>(T)` | `application/json` | 200, or 500 if it will not serialize |
| `Response::json_val(serde_json::Value)` | `application/json` | 200 |
| `Response::ok()` | none | 200 |
| `Response::no_content()` | none | 204 |
| `Response::stream(&'static str, Body)` | as given | 200 |
| `Response::event_stream(Body)` | `text/event-stream` | 200 |

Every one of them sets `server: Toxi/<crate version>`.

`with_status(self, StatusCode) -> Self` changes the status and keeps
everything else. That is the way to answer a deliberate non-2xx that is not
a failure, such as a readiness endpoint returning 503 while an instance
drains. Returning an `Error` instead logs it and replaces the body.

```rust
use toxi_core::{Response, Result, StatusCode};

async fn ready(draining: bool) -> Result<Response> {
    let body = Response::json(serde_json::json!({ "ready": !draining }));
    Ok(if draining {
        body.with_status(StatusCode::SERVICE_UNAVAILABLE)
    } else {
        body
    })
}
```

`toxi_core::{json, text, html}` are free functions doing the same as the
constructors, and `response::helpers` adds `ok`, `no_content` and
`json_val`. The `json!` macro builds a `serde_json::Value` through the
crate's own re-export, so an application never adds `serde_json` to its own
manifest for this; `json_response!` goes straight to a `Response`.

## Body

`Body` is a concrete enum, not a trait object. The common cases cost no
allocation:

| Variant | Built by |
| --- | --- |
| `Empty` | `Body::empty()`, `Default` |
| `Full(Option<Bytes>)` | `From<Bytes>`, `From<Vec<u8>>`, `From<String>`, `From<&'static str>` |
| `Incoming(hyper::body::Incoming)` | `Body::incoming(..)` |
| `Channel(..)` | `Body::channel()`, `Body::channel_with_depth(n)` |
| `Failed(..)` | `Body::fail(..)` |
| `Boxed(..)` | `Body::new(..)`, `Body::from_stream(..)` |

`BoxBody` and `ToxiBody` are aliases for it. `Body` implements
`http_body::Body<Data = Bytes, Error = BodyError>`.

```rust,ignore
pub fn new<B>(body: B) -> Self
where
    B: http_body::Body<Data = Bytes> + Send + Sync + 'static,
    B::Error: Into<BodyError>;

pub fn fail(error: impl Into<BodyError>) -> Self;

pub fn channel() -> (BodySender, Self);
pub fn channel_with_depth(depth: usize) -> (BodySender, Self);

pub fn from_stream<S, D, E>(stream: S) -> Self
where
    S: futures_util::Stream<Item = Result<D, E>> + Send + Sync + 'static,
    D: Into<Bytes>,
    E: Into<BodyError>;
```

## Streaming

The head goes out as soon as the handler returns and the body is framed as
chunks after it. Nothing is buffered on the way out, so an endless body is
fine and a large export does not become a large resident set.

```rust
use toxi_core::{Body, BodyError, Response, Result};

async fn export(mut rows: Vec<std::result::Result<String, std::io::Error>>) -> Result<Response> {
    let (tx, body) = Body::channel();
    tokio::spawn(async move {
        for row in rows.drain(..) {
            match row {
                Ok(line) => {
                    if tx.send(line).await.is_err() {
                        return; // the client hung up
                    }
                }
                Err(e) => return tx.abort(BodyError::new(e)).await,
            }
        }
    });
    Ok(Response::stream("text/csv", body))
}
```

`BodySender`:

```rust,ignore
pub async fn send(&self, chunk: impl Into<Bytes>) -> Result<(), BodyClosed>;
pub fn try_send(&self, chunk: impl Into<Bytes>) -> Result<(), BodyClosed>;
pub async fn abort(self, error: impl Into<BodyError>);
pub fn is_closed(&self) -> bool;
```

The channel holds sixteen chunks before `send` waits, so a client that stops
reading stops the producer rather than letting the whole export queue in
memory. `try_send` gives up instead of waiting. `BodyClosed` means nothing
is reading any more, which is usually the client hanging up.

### Ending it cleanly, and not

Dropping the sender ends the body cleanly: the chunked terminator goes out
and the connection can be reused.

`abort` ends it as a failure. The terminator is withheld and the connection
closes, which is the only way HTTP/1.1 has of saying "this is short".
`curl` exits 18, a browser fires `error` on the `EventSource`, and a reader
that checks for a clean end sees one is missing. An `Err` item from
`Body::from_stream` does the same thing, and `Body::fail` is a body that is
nothing but that failure, for the case where the status line has already
gone out.

`BodyError::new(e)` takes anything that is already an error or a string.
`BodyError::as_hyper()` recovers the `hyper::Error` when that is what it
wraps.

### Server-Sent Events

```rust
use std::time::Duration;
use toxi_core::{Body, Response, Result};

async fn ticks() -> Result<Response> {
    let (tx, body) = Body::channel();
    tokio::spawn(async move {
        let mut n = 0u64;
        loop {
            if tx.send(format!("data: {n}\n\n")).await.is_err() {
                break;
            }
            n += 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    Ok(Response::event_stream(body))
}
```

`event_stream` sets `text/event-stream`, `cache-control: no-cache` and
`x-accel-buffering: no`. The last one is what stops nginx, which buffers
proxied responses by default, from holding every event until the stream
ends. The event format itself is the handler's to write;
`toxi-realtime`'s `SseEvent` formats one.

## Framing on the wire

The codec decides framing, not the handler.

A body already in hand goes out in one write with a computed
`content-length`. A handler's own `content-length` is dropped and
recomputed, because one that disagreed with the body would leave the next
response on a keep-alive connection starting mid-body. The exception is
`HEAD`, where there is no body to disagree with and the length is the
handler's to state. `transfer-encoding` and `connection` from a handler are
dropped on both paths.

A body still being produced is framed as chunks, with the head flushed
before the first frame is asked for. An HTTP/1.0 peer, which cannot read
chunks, gets the bytes raw and the connection closed to delimit them, so
that response does not keep the connection alive.

A body of 2 KiB or less is copied into the connection's write buffer and
sent with the head in one write, which is cheaper than handing the kernel a
second iovec. A larger one goes out beside the head in a single vectored
write, so a connection's buffer is not left as large as the largest
response it ever sent.
