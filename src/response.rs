//! Building a response.
//!
//! [`Response`](crate::Response) is a newtype over `http::Response<Body>`
//! that derefs to the inner response, so anything the `http` crate offers is
//! still there. The constructors cover the common shapes and every one of
//! them sets `server: Toxi/<version>`.
//!
//! ```rust
//! use toxi_core::{Response, StatusCode};
//!
//! let a = Response::text("plain");
//! let b = Response::html("<h1>hi</h1>");
//! let c = Response::json(serde_json::json!({ "ok": true }));
//! let d = Response::no_content();
//! let e = Response::json(serde_json::json!({ "ready": false }))
//!     .with_status(StatusCode::SERVICE_UNAVAILABLE);
//!
//! assert_eq!(a.headers()["content-type"], "text/plain");
//! assert_eq!(d.status(), StatusCode::NO_CONTENT);
//! assert_eq!(e.status(), StatusCode::SERVICE_UNAVAILABLE);
//! ```
//!
//! [`with_status`](crate::Response::with_status) is how a deliberate non-2xx
//! keeps its body. Returning an [`Error`] instead logs it and replaces the
//! body with [`error_body`](crate::error::error_body).
//!
//! ## Bodies that are not bytes yet
//!
//! [`Response::stream`](crate::Response::stream) sends the head as soon as
//! the handler returns and frames whatever follows as chunks. Nothing is
//! buffered on the way out, so an endless body is fine and a 400 MB export
//! does not become 400 MB of resident memory.
//!
//! ```rust
//! use toxi_core::{Body, BodyError, Response, Result};
//!
//! async fn export(rows: Vec<std::result::Result<String, std::io::Error>>) -> Result<Response> {
//!     let (tx, body) = Body::channel();
//!     tokio::spawn(async move {
//!         for row in rows {
//!             match row {
//!                 Ok(row) => {
//!                     if tx.send(row).await.is_err() {
//!                         return; // the client hung up
//!                     }
//!                 }
//!                 Err(e) => return tx.abort(BodyError::new(e)).await,
//!             }
//!         }
//!     });
//!     Ok(Response::stream("text/csv", body))
//! }
//! ```
//!
//! The channel is bounded at sixteen chunks, so a reader that stops reading
//! stops the producer rather than queueing the export in memory.
//! [`Body::channel_with_depth`](crate::Body::channel_with_depth) picks
//! another depth, [`Body::from_stream`](crate::Body::from_stream) takes a
//! `Stream` instead of a sender, and
//! [`Body::fail`](crate::Body::fail) is a body that is only a failure.
//!
//! [`BodySender::abort`](crate::BodySender::abort) and an `Err` item from
//! `from_stream` both end the body as a failure: the chunked terminator is
//! withheld and the connection closes, so the client sees a truncated
//! transfer rather than a short but complete one. Dropping the sender ends
//! it cleanly.
//!
//! [`Response::event_stream`](crate::Response::event_stream) is the same
//! thing with `text/event-stream`, `cache-control: no-cache` and
//! `x-accel-buffering: no`, the last of which is what stops nginx holding
//! every event until the stream ends.

use crate::types::ToxiResponse;
use crate::error::Error;
use bytes::Bytes;
use hyper::Response;
use hyper::header::{HeaderValue, CONTENT_TYPE, SERVER};
use http::StatusCode;

pub(crate) const SERVER_HEADER_VALUE: &str = concat!("Toxi/", env!("CARGO_PKG_VERSION"));

impl ToxiResponse {
    /// Create a JSON response from any serializable value.
    ///
    /// Handy with `serde_json::json!()` for inline JSON without defining a struct:
    ///
    /// ```rust
    /// use toxi_core::{json, Response, Result};
    ///
    /// async fn handler() -> Result<Response> {
    ///     Ok(Response::json(json!({"status": "ok", "count": 42})))
    /// }
    /// ```
    pub fn json<T: serde::Serialize>(data: T) -> Self {
        match serde_json::to_vec(&data) {
            Ok(json_bytes) => {
                let res = Response::builder()
                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                    .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
                    .body(crate::types::Body::from(Bytes::from(json_bytes)))
                    .unwrap();
                Self(res)
            },
            Err(_) => {
                let res = Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                    .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
                    .body(crate::types::Body::from(Bytes::from("{\"error\":\"Internal Server Error\"}".as_bytes().to_vec())))
                    .unwrap();
                Self(res)
            },
        }
    }

    /// Create a JSON response from a pre-built `serde_json::Value`.
    ///
    /// This is a convenience that works directly with `serde_json::json!()`
    /// output, letting you write inline JSON without any serde import:
    ///
    /// ```rust
    /// use toxi_core::{json, Response, Result};
    ///
    /// async fn handler() -> Result<Response> {
    ///     Ok(Response::json_val(json!({"message": "Hello!"})))
    /// }
    /// ```
    #[inline]
    pub fn json_val(value: serde_json::Value) -> Self {
        Self::json(value)
    }

    /// Create an HTML response
    pub fn html(body: impl Into<String>) -> Self {
        let res = Response::builder()
            .header(CONTENT_TYPE, HeaderValue::from_static("text/html"))
            .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
            .body(crate::types::Body::from(Bytes::from(body.into())))
            .unwrap();
        Self(res)
    }

    /// Create a plain text response
    pub fn text(body: impl Into<String>) -> Self {
        let res = Response::builder()
            .header(CONTENT_TYPE, HeaderValue::from_static("text/plain"))
            .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
            .body(crate::types::Body::from(Bytes::from(body.into())))
            .unwrap();
        Self(res)
    }

    /// Create an empty response with 200 OK status
    pub fn ok() -> Self {
        let res = Response::builder()
            .status(StatusCode::OK)
            .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
            .body(crate::types::Body::empty())
            .unwrap();
        Self(res)
    }

    /// Create an empty response with 204 No Content status
    pub fn no_content() -> Self {
        let res = Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
            .body(crate::types::Body::empty())
            .unwrap();
        Self(res)
    }

    /// A response whose body arrives after the headers do.
    ///
    /// The status line and headers go out as soon as the handler returns, so
    /// a client sees the response start before the body exists. Nothing is
    /// buffered on the way out.
    ///
    /// ```rust
    /// use toxi_core::{Body, Response, Result};
    ///
    /// async fn export(mut rows: Vec<String>) -> Result<Response> {
    ///     let (tx, body) = Body::channel();
    ///     tokio::spawn(async move {
    ///         for chunk in rows.drain(..) {
    ///             if tx.send(chunk).await.is_err() {
    ///                 break; // client hung up
    ///             }
    ///         }
    ///     });
    ///     Ok(Response::stream("text/csv", body))
    /// }
    /// ```
    pub fn stream(content_type: &'static str, body: crate::types::Body) -> Self {
        let res = Response::builder()
            .header(CONTENT_TYPE, HeaderValue::from_static(content_type))
            .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
            .body(body)
            .unwrap();
        Self(res)
    }

    /// A Server-Sent Events response.
    ///
    /// Sets `text/event-stream` and turns off the two things that otherwise
    /// swallow an event stream: response caching, and proxy buffering, which
    /// nginx does by default and which holds every event until the stream
    /// ends.
    ///
    /// The body is yours to write. `toxi-realtime`'s `SseEvent` formats one
    /// event into the wire format this expects, and `examples/sse.rs` in the
    /// `toxi` crate is a working endpoint with a browser client.
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use toxi_core::{Body, Response, Result};
    ///
    /// async fn ticks() -> Result<Response> {
    ///     let (tx, body) = Body::channel();
    ///     tokio::spawn(async move {
    ///         loop {
    ///             if tx.send("data: tick\n\n").await.is_err() {
    ///                 break;
    ///             }
    ///             tokio::time::sleep(Duration::from_secs(1)).await;
    ///         }
    ///     });
    ///     Ok(Response::event_stream(body))
    /// }
    /// ```
    pub fn event_stream(body: crate::types::Body) -> Self {
        let res = Response::builder()
            .header(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"))
            .header(http::header::CACHE_CONTROL, HeaderValue::from_static("no-cache"))
            .header("x-accel-buffering", HeaderValue::from_static("no"))
            .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
            .body(body)
            .unwrap();
        Self(res)
    }

    /// Change the status, keeping the body and headers.
    ///
    /// Not every non-2xx is a failure. A readiness endpoint answering 503
    /// while an instance drains is doing its job, and routing it through
    /// `Error` logs it as a server fault and replaces the body. This keeps
    /// both.
    ///
    /// ```rust
    /// # use toxi_core::Response;
    /// # use toxi_core::StatusCode;
    /// let draining = Response::json_val(serde_json::json!({"ready": false}))
    ///     .with_status(StatusCode::SERVICE_UNAVAILABLE);
    /// assert_eq!(draining.status(), StatusCode::SERVICE_UNAVAILABLE);
    /// ```
    pub fn with_status(mut self, status: StatusCode) -> Self {
        *self.0.status_mut() = status;
        self
    }
}

impl From<Error> for ToxiResponse {
    fn from(error: Error) -> Self {
        let status = error.status_code();
        // One body for every transport, and nothing internal in a 5xx.
        let json_bytes = crate::error::error_body(&error);

        let res = Response::builder()
            .status(status)
            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .header(SERVER, HeaderValue::from_static(SERVER_HEADER_VALUE))
            .body(crate::types::Body::from(Bytes::from(json_bytes)))
            .unwrap();
        Self(res)
    }
}

/// Helper functions for creating responses.
///
/// Use these for cleaner response creation without needing to call
/// `Response::json(serde_json::json!(...))` directly.
///
/// # Examples
///
/// ```rust
/// use toxi_core::response::helpers::{html, text};
/// use toxi_core::{json_response, Result, ToxiResponse};
///
/// // Create a JSON response with inline data
/// async fn handler() -> Result<ToxiResponse> {
///     Ok(json_response!({
///         "status": "ok",
///         "count": 42
///     }))
/// }
///
/// // Create a text response
/// async fn text_handler() -> Result<ToxiResponse> {
///     Ok(text("Hello, world!"))
/// }
///
/// // Create an HTML response
/// async fn html_handler() -> Result<ToxiResponse> {
///     Ok(html("<h1>Hello</h1>"))
/// }
/// ```
pub mod helpers {
    use crate::types::ToxiResponse;

    /// Create a JSON response from any serializable value.
    ///
    /// Accepts any type that implements `Serialize`: structs, enums,
    /// `serde_json::Value`, strings, numbers, etc.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use toxi_core::response::helpers::json;
    /// use toxi_core::ToxiResponse;
    ///
    /// // With a struct
    /// #[derive(serde::Serialize)]
    /// struct MyData { message: String }
    /// async fn handler() -> ToxiResponse {
    ///     json(MyData { message: "Hello".into() })
    /// }
    ///
    /// // With a string
    /// async fn plain() -> ToxiResponse {
    ///     json("status ok")
    /// }
    ///
    /// // With inline JSON, use the json_response! macro instead (see below)
    /// ```
    #[inline]
    pub fn json<T: serde::Serialize>(data: T) -> ToxiResponse {
        ToxiResponse::json(data)
    }

    /// Create a plain text response.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use toxi_core::response::helpers::text;
    /// use toxi_core::ToxiResponse;
    ///
    /// async fn handler() -> ToxiResponse {
    ///     text("Hello, world!")
    /// }
    /// ```
    #[inline]
    pub fn text(body: impl Into<String>) -> ToxiResponse {
        ToxiResponse::text(body)
    }

    /// Create an HTML response.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use toxi_core::response::helpers::html;
    /// use toxi_core::ToxiResponse;
    ///
    /// async fn handler() -> ToxiResponse {
    ///     html("<h1>Hello</h1>")
    /// }
    /// ```
    #[inline]
    pub fn html(body: impl Into<String>) -> ToxiResponse {
        ToxiResponse::html(body)
    }

    /// Create an empty 200 OK response with no body.
    #[inline]
    pub fn ok() -> ToxiResponse {
        ToxiResponse::ok()
    }

    /// Create an empty 204 No Content response with no body.
    #[inline]
    pub fn no_content() -> ToxiResponse {
        ToxiResponse::no_content()
    }

    /// Create a JSON response from a pre-built `serde_json::Value`.
    ///
    /// See [`ToxiResponse::json_val`] for details.
    #[inline]
    pub fn json_val(value: serde_json::Value) -> ToxiResponse {
        ToxiResponse::json_val(value)
    }
}

/// Create a JSON response directly from an inline JSON expression.
///
/// This macro wraps `serde_json::json!()` and immediately converts the
/// result into a `ToxiResponse`. Use it when you want to return inline
/// JSON without defining a struct or importing `serde_json`.
///
/// # Examples
///
/// ```rust
/// use toxi_core::{json_response, Response, Result};
///
/// // Simple status response
/// async fn health() -> Result<Response> {
///     Ok(json_response!({ "status": "ok" }))
/// }
///
/// // With data
/// async fn get_user() -> Result<Response> {
///     Ok(json_response!({
///         "id": 1,
///         "name": "Alice",
///         "email": "alice@example.com"
///     }))
/// }
///
/// // Nested objects
/// async fn dashboard() -> Result<Response> {
///     Ok(json_response!({
///         "user": { "name": "Bob" },
///         "stats": { "posts": 42, "followers": 100 }
///     }))
/// }
/// ```
#[macro_export]
macro_rules! json_response {
    ($($tt:tt)*) => {
        $crate::ToxiResponse::json($crate::__private::serde_json::json!($($tt)*))
    };
}
