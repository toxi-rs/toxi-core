# Errors

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

## What a handler may return

| Return type | Meaning |
| --- | --- |
| `Response` | always succeeds |
| `Result<Response>` | short for `Result<Response, Error>` |
| `Result<Response, E>` | any `E: Into<Error>` |
| `AnyResult<Response>` | any `std::error::Error + Send + Sync + 'static` |

`Result<T, E = Error>` carries a default error parameter so `Result<Response>`
reads as it always has, while a two-parameter `Result` written by a
third-party derive macro in the same module still means what it says.

`AnyError` wraps anything:

```rust
use toxi_core::{AnyResult, Response};

#[derive(Debug, thiserror::Error)]
#[error("the pool timed out")]
struct PoolTimeout;

async fn show() -> AnyResult<Response> {
    let row: std::result::Result<&str, PoolTimeout> = Err(PoolTimeout);
    Ok(Response::text(row?))
}
```

There is no `From` impl to write: a blanket
`impl<E: std::error::Error + Send + Sync + 'static> From<E> for AnyError`
covers every error type there is. `AnyError` answers 500, except that a
Toxi `Error` put through it is downcast back out and keeps its own status,
so `Err(Error::NotFound(..))?` inside such a handler is still a 404.
`AnyError::into_inner()` gets the box back.

`AnyError` deliberately does not implement `std::error::Error`, because the
blanket impl above would then collide with the reflexive `From<T> for T`.

## Error

| Variant | Status |
| --- | --- |
| `BadRequest(String)` | 400 |
| `Unauthorized(String)` | 401 |
| `Forbidden(String)` | 403 |
| `NotFound(String)` | 404 |
| `MethodNotAllowed(String)` | 405 |
| `Conflict(String)` | 409 |
| `PayloadTooLarge(String)` | 413 |
| `Validation(String)` | 422 |
| `RateLimited(String)` | 429 |
| `InternalServerError(String)` | 500 |
| `InternalServerErrorWithSource { message, source }` | 500 |
| `ServiceUnavailable(String)` | 503 |
| `Foreign { status, message, source }` | whatever `status` says |
| `SerdeJson`, `SerdeUrlEncoded`, `Utf8` | 400 |
| `Hyper`, `Io`, `Http` | 500 |

Constructors for the last two rows:

```rust,ignore
pub fn internal<E: std::error::Error + Send + Sync + 'static>(err: E) -> Self;
pub fn with_status<E: std::error::Error + Send + Sync + 'static>(
    status: http::StatusCode,
    err: E,
) -> Self;
```

Both keep the source, so a database driver's own error is still in the
chain. `internal` is 500; `with_status` picks.

`status_code()`, `is_client_error()` and `is_server_error()` are the
accessors.

## What the client is told

```rust,ignore
pub fn client_message(error: &Error) -> std::borrow::Cow<'_, str>;
pub fn error_body(error: &Error) -> Vec<u8>;
pub fn in_development() -> bool;
```

`error_body` is the one place an error becomes a response body, and both
the HTTP/1.1 codec and the hyper paths call it, so the same failure reads
the same whichever protocol asked. The body is
`{"error": "<client_message>"}` with `content-type: application/json`.

A 4xx keeps its own message, because the caller is the one who has to act
on it. A 5xx carries the status's canonical reason and nothing else: the
detail is the server's own, it is already on its way to the log, and a
connection string or an internal host name in a response body is somebody's
first foothold.

```rust
use toxi_core::Error;
use toxi_core::error::{error_body, in_development};

let shown = String::from_utf8(error_body(&Error::BadRequest("name is empty".into()))).unwrap();
assert!(shown.contains("name is empty"));

if !in_development() {
    let hidden = Error::InternalServerError("no route to host: db:5432".into());
    assert_eq!(
        String::from_utf8(error_body(&hidden)).unwrap(),
        r#"{"error":"Internal Server Error"}"#
    );
}
```

## TOXI_ENV

`in_development()` is `TOXI_ENV == "development"`, read once per process
into a `OnceLock`.

**An unset `TOXI_ENV` means production.** A deployment that sets no
environment at all is the one that says least, so the debug page cannot
leak by omission. `toxi dev` sets `TOXI_ENV=development` itself, which is
the only place the detail comes back.

Because the value is cached on first read, setting the variable after the
first error has been rendered has no effect.

## Logging

A failed request is logged where it fails, with the method, the path and
the status. A 4xx goes to `debug!`, because the caller got it wrong and
already knows. A 5xx goes to `error!` with the whole source chain appended,
one `caused by:` line per link, so the detail withheld from the response
body is in that line.
