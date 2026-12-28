# Responses and bodies

## Response

`Response` wraps `http::Response<Body>` and derefs to it, so `status()`,
`headers_mut()` and the rest of the `http` API work on it directly.
`into_inner()` unwraps it.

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

`with_status(StatusCode)` changes the status and keeps the body. Use it for
an intended non-2xx answer, such as a readiness check returning 503.
Returning an `Error` instead logs it and replaces the body.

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

`toxi_core::{json, text, html}` are free-function versions of the
constructors. The `json!` macro builds a JSON value without adding
`serde_json` to your own dependencies, and `json_response!` builds a
`Response` directly.

## Body

`Body` is the body type for both requests and responses.

| Variant | Built by |
| --- | --- |
| `Empty` | `Body::empty()`, `Default` |
| `Full(Option<Bytes>)` | `From<Bytes>`, `From<Vec<u8>>`, `From<String>`, `From<&'static str>` |
| `Incoming(hyper::body::Incoming)` | `Body::incoming(..)` |
| `Channel(..)` | `Body::channel()`, `Body::channel_with_depth(n)` |
| `Failed(..)` | `Body::fail(..)` |
| `Boxed(..)` | `Body::new(..)`, `Body::from_stream(..)` |

It implements `http_body::Body<Data = Bytes, Error = BodyError>`.
`Body::new` wraps any other `http_body::Body`, and `Body::from_stream` wraps
a `Stream` of `Result<impl Into<Bytes>, E>`.

## Streaming

The headers go out as soon as the handler returns, and the body is sent as
it is produced. Nothing is buffered, so a large or endless body is fine.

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

`BodySender` has `send`, `try_send`, `abort` and `is_closed`.

The channel holds sixteen chunks (change it with `channel_with_depth`).
When it is full, `send` waits, so a slow client slows the producer.
`try_send` returns an error instead of waiting. `BodyClosed` means the
client has gone.

### Ending the body

Dropping the sender ends the body normally.

`abort` ends it as a failure: the connection closes without the final
chunk, so the client can tell the response was cut short. An `Err` item from
`Body::from_stream` does the same. `Body::fail` is a body that fails right
away.

`BodyError::new(e)` accepts any error or a string.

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
`x-accel-buffering: no` (so nginx does not buffer the stream). You write the
event text yourself, or use `SseEvent` from `toxi-realtime`.

## Content-Length

The server sets `content-length` for you. A body already in memory gets an
exact length; a streamed body is sent chunked. Any `content-length` your
handler sets is replaced, except on `HEAD` responses, where yours is kept.
