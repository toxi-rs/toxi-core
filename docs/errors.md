# Errors

## What a handler may return

| Return type | Meaning |
| --- | --- |
| `Response` | always succeeds |
| `Result<Response>` | short for `Result<Response, Error>` |
| `Result<Response, E>` | any `E: Into<Error>` |
| `AnyResult<Response>` | any `std::error::Error + Send + Sync + 'static` |

`AnyResult` lets you use `?` on any error type:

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

No `From` impl is needed. An `AnyError` answers 500, unless it holds a Toxi
`Error`, which keeps its own status: `Err(Error::NotFound(..))?` is still a
404. `AnyError::into_inner()` returns the boxed error.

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

To wrap another error and keep it as the source:

```rust
use toxi_core::{Error, StatusCode};

let upstream = std::io::Error::other("connection refused");
let e = Error::with_status(StatusCode::BAD_GATEWAY, upstream);
assert_eq!(e.status_code(), StatusCode::BAD_GATEWAY);

let e = Error::internal(std::io::Error::other("disk full"));
assert!(e.is_server_error());
```

`internal` gives 500; `with_status` lets you choose. Check an error with
`status_code()`, `is_client_error()` and `is_server_error()`.

## What the client is told

Error responses are JSON: `{"error": "<message>"}`, the same over every
HTTP version.

A 4xx keeps its message, so the client knows what to change. A 5xx shows
only the standard reason phrase, such as `Internal Server Error`; the
detail goes to the log. `error::error_body` returns exactly what a client
would receive:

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

`in_development()` is true when `TOXI_ENV=development`. Only then do error
responses include debug detail. If `TOXI_ENV` is unset, Toxi treats the
process as production. `toxi dev` sets `TOXI_ENV=development` for you.

The value is read once, so set it before the server starts.

## Logging

Failed requests are logged with the method, path and status. A 4xx is
logged at `debug`. A 5xx is logged at `error` with the full chain of
causes, one `caused by:` line each.
