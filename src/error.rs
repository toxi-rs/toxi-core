//! What a handler returns when it cannot answer, and what the caller is told
//! about it.
//!
//! [`Error`] is the framework's own error. Each variant carries a status:
//! 400, 401, 403, 404, 405, 409, 413, 422, 429, 500 and 503, plus
//! [`Error::Foreign`] which carries whatever status
//! [`Error::with_status`] was given. [`Error::status_code`] is the mapping.
//!
//! ```rust
//! use toxi_core::{Error, StatusCode};
//!
//! assert_eq!(Error::NotFound("widget".into()).status_code(), StatusCode::NOT_FOUND);
//! assert_eq!(Error::Validation("empty".into()).status_code(), StatusCode::UNPROCESSABLE_ENTITY);
//! assert!(Error::RateLimited("slow down".into()).is_client_error());
//! ```
//!
//! A handler is not limited to it. It may return a bare `Response`, or
//! `Result<Response, E>` for any `E: Into<Error>`, and
//! [`AnyResult<Response>`](AnyResult) accepts every
//! `std::error::Error + Send + Sync + 'static` with no conversion written
//! anywhere. An [`AnyError`] answers 500, except that a Toxi [`Error`] put
//! through it keeps its own status.
//!
//! ```rust
//! use toxi_core::{AnyResult, Response};
//!
//! #[derive(Debug, thiserror::Error)]
//! #[error("the pool timed out")]
//! struct PoolTimeout;
//!
//! async fn show() -> AnyResult<Response> {
//!     let answer: std::result::Result<&str, PoolTimeout> = Err(PoolTimeout);
//!     let row = answer?; // not a Toxi error, and no From impl in sight
//!     Ok(Response::text(row))
//! }
//! ```
//!
//! ## What reaches the client
//!
//! [`error_body`](crate::error::error_body) is the one place that renders an error, and both the
//! HTTP/1.1 codec and the hyper paths call it, so the same failure reads
//! the same whichever protocol asked. [`client_message`](crate::error::client_message) decides what goes
//! in it.
//!
//! A 4xx keeps its message, because the caller is the one who has to act on
//! it. A 5xx carries the status and nothing else: the detail is already on
//! its way to the log, and a connection string or an internal host name in
//! a response body is somebody's first foothold.
//!
//! ```rust
//! use toxi_core::Error;
//! use toxi_core::error::{error_body, in_development};
//!
//! let shown = String::from_utf8(error_body(&Error::BadRequest("name is empty".into()))).unwrap();
//! assert!(shown.contains("name is empty"));
//!
//! if !in_development() {
//!     let hidden = Error::InternalServerError("postgres://user:pw@db:5432".into());
//!     assert_eq!(
//!         String::from_utf8(error_body(&hidden)).unwrap(),
//!         r#"{"error":"Internal Server Error"}"#
//!     );
//! }
//! ```
//!
//! The detail comes back only when `TOXI_ENV=development`. Unset means
//! production, so a deployment that sets no environment is the one that
//! says least. [`in_development`](crate::error::in_development) reads the variable once per process.

use thiserror::Error;

/// Error type for Toxi applications.
///
/// Covers common HTTP error conditions as well as low-level
/// errors from hyper, serde, I/O, and other dependencies.
/// Use [`Error::internal`] to wrap arbitrary errors while preserving
/// the original source chain.
#[derive(Error, Debug)]
pub enum Error {
    /// A generic internal server error with a message string.
    ///
    /// Prefer [`Error::internal`] when you have access to the original
    /// source error so its type information and backtrace are preserved.
    #[error("Internal server error: {0}")]
    InternalServerError(String),
    /// Internal server error that preserves the original source error for debugging.
    ///
    /// Prefer this variant when you want to chain the original error without losing
    /// its type information, source chain, or backtrace.
    #[error("Internal server error: {message}")]
    InternalServerErrorWithSource {
        message: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The requested resource could not be found.
    ///
    /// Maps to HTTP 404.
    #[error("Resource not found: {0}")]
    NotFound(String),
    /// The request was malformed or contains invalid parameters.
    ///
    /// Maps to HTTP 400.
    #[error("Bad request: {0}")]
    BadRequest(String),
    /// Authentication is required and has failed or not been provided.
    ///
    /// Maps to HTTP 401.
    #[error("Unauthorized access: {0}")]
    Unauthorized(String),
    /// The server understood the request but refuses to authorize it.
    ///
    /// Maps to HTTP 403.
    #[error("Forbidden: {0}")]
    Forbidden(String),
    /// The request conflicts with the current state of the resource.
    ///
    /// Maps to HTTP 409.
    #[error("Resource conflict: {0}")]
    Conflict(String),
    /// The request body is larger than the server will accept.
    ///
    /// Maps to HTTP 413.
    #[error("Payload too large: {0}")]
    PayloadTooLarge(String),
    /// Input validation failed.
    ///
    /// Maps to HTTP 422.
    #[error("Validation failed: {0}")]
    Validation(String),
    /// Too many requests have been made in a given time window.
    ///
    /// Maps to HTTP 429.
    #[error("Rate limit exceeded: {0}")]
    RateLimited(String),
    /// The server is temporarily unable to handle the request.
    ///
    /// Maps to HTTP 503.
    #[error("Service temporarily unavailable: {0}")]
    ServiceUnavailable(String),
    /// The HTTP method is not allowed for the requested resource.
    ///
    /// Maps to HTTP 405.
    #[error("Method not allowed: {0}")]
    MethodNotAllowed(String),
    /// An error from the underlying hyper HTTP library.
    #[error(transparent)]
    Hyper(#[from] hyper::Error),
    /// An I/O error (e.g. file not found, connection reset).
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// JSON serialization or deserialization error.
    #[error(transparent)]
    SerdeJson(#[from] serde_json::Error),
    /// URL-encoded form data deserialization error.
    #[error(transparent)]
    SerdeUrlEncoded(#[from] serde_urlencoded::de::Error),
    /// An error from the `http` crate (e.g. invalid header or status code).
    #[error(transparent)]
    Http(#[from] http::Error),
    /// A string could not be decoded as valid UTF-8.
    #[error(transparent)]
    Utf8(#[from] std::str::Utf8Error),
    /// An error from outside Toxi, carrying the status it should answer with.
    ///
    /// Built by [`Error::with_status`]. The source is kept, so a database
    /// driver's own error still shows up in the chain.
    #[error("{message}")]
    Foreign {
        status: http::StatusCode,
        message: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// A specialized Result type for Toxi applications.
///
/// The error defaults to [`Error`](enum@Error), so `Result<Response>` reads as before.
/// The second parameter exists so that this alias, which the prelude pulls
/// into scope, does not break code or derive macros that write a two
/// parameter `Result`.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Any error at all, so `?` works in a handler on errors Toxi has never
/// heard of.
///
/// Handlers may return `Result<Response, E>` for any `E: Into<Error>`, and
/// every `std::error::Error` converts into this one. So a handler written
/// against a database library Toxi knows nothing about needs no conversion:
///
/// ```rust
/// use toxi_core::{AnyResult, Response};
///
/// #[derive(Debug, thiserror::Error)]
/// #[error("the pool timed out")]
/// struct PoolTimeout;
///
/// async fn show() -> AnyResult<Response> {
///     // Not a Toxi error, and there is no `From` impl to write.
///     let row: std::result::Result<&str, PoolTimeout> = Err(PoolTimeout);
///     Ok(Response::json(row?))
/// }
/// ```
///
/// It answers 500. A Toxi [`Error`](enum@Error) put through it keeps its own status, so
/// `Err(Error::NotFound(..))?` inside such a handler is still a 404.
pub struct AnyError(Box<dyn std::error::Error + Send + Sync>);

/// `Result` for handlers that return [`AnyError`].
pub type AnyResult<T> = std::result::Result<T, AnyError>;

impl AnyError {
    /// The error underneath, for matching or downcasting.
    pub fn into_inner(self) -> Box<dyn std::error::Error + Send + Sync> {
        self.0
    }
}

impl std::fmt::Debug for AnyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::fmt::Display for AnyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

// Deliberately not `std::error::Error`: the blanket below would collide with
// the reflexive `From<T> for T` if it were.
impl<E: std::error::Error + Send + Sync + 'static> From<E> for AnyError {
    fn from(err: E) -> Self {
        AnyError(Box::new(err))
    }
}

impl From<AnyError> for Error {
    fn from(err: AnyError) -> Self {
        match err.0.downcast::<Error>() {
            Ok(inner) => *inner,
            Err(other) => Error::InternalServerErrorWithSource {
                message: other.to_string(),
                source: other,
            },
        }
    }
}

impl Error {
    /// Create a new `InternalServerError` while preserving the original source error.
    ///
    /// This is the recommended way to wrap external errors in handler code, the
    /// original error's type, source chain, and backtrace are retained for debugging
    /// while the `Display` message is still user-facing.
    ///
    /// # Example
    ///
    /// ```rust
    /// use toxi_core::{Error, Response, Result};
    ///
    /// async fn handler() -> Result<Response> {
    ///     let data = std::fs::read_to_string("config.toml")
    ///         .map_err(Error::internal)?;
    ///     Ok(Response::text(data))
    /// }
    /// ```
    pub fn internal<E: std::error::Error + Send + Sync + 'static>(err: E) -> Self {
        Error::InternalServerErrorWithSource {
            message: err.to_string(),
            source: Box::new(err),
        }
    }

    /// Wrap any error and pick the status it answers with.
    ///
    /// For errors Toxi has no variant for, which is every error from a
    /// database library it does not ship:
    ///
    /// ```rust
    /// use toxi_core::{Error, Response, Result, StatusCode};
    ///
    /// #[derive(Debug, thiserror::Error)]
    /// enum OrmError {
    ///     #[error("no such row")]
    ///     NotFound,
    ///     #[error("the pool timed out")]
    ///     PoolTimeout,
    /// }
    ///
    /// async fn show(found: std::result::Result<String, OrmError>) -> Result<Response> {
    ///     let row = found.map_err(|e| match e {
    ///         OrmError::NotFound => Error::with_status(StatusCode::NOT_FOUND, e),
    ///         other => Error::internal(other),
    ///     })?;
    ///     Ok(Response::text(row))
    /// }
    /// ```
    pub fn with_status<E: std::error::Error + Send + Sync + 'static>(
        status: http::StatusCode,
        err: E,
    ) -> Self {
        Error::Foreign {
            status,
            message: err.to_string(),
            source: Box::new(err),
        }
    }

    /// Get the HTTP status code for this error
    pub fn status_code(&self) -> hyper::StatusCode {
        match self {
            Error::NotFound(_) => hyper::StatusCode::NOT_FOUND,
            Error::BadRequest(_) | Error::SerdeJson(_) | Error::SerdeUrlEncoded(_) | Error::Utf8(_) => hyper::StatusCode::BAD_REQUEST,
            Error::Unauthorized(_) => hyper::StatusCode::UNAUTHORIZED,
            Error::Forbidden(_) => hyper::StatusCode::FORBIDDEN,
            Error::Conflict(_) => hyper::StatusCode::CONFLICT,
            Error::Validation(_) => hyper::StatusCode::UNPROCESSABLE_ENTITY,
            Error::RateLimited(_) => hyper::StatusCode::TOO_MANY_REQUESTS,
            Error::PayloadTooLarge(_) => hyper::StatusCode::PAYLOAD_TOO_LARGE,
            Error::ServiceUnavailable(_) => hyper::StatusCode::SERVICE_UNAVAILABLE,
            Error::MethodNotAllowed(_) => hyper::StatusCode::METHOD_NOT_ALLOWED,
            Error::Foreign { status, .. } => *status,
            Error::InternalServerError(_)
            | Error::InternalServerErrorWithSource { .. }
            | Error::Hyper(_)
            | Error::Io(_)
            | Error::Http(_) => hyper::StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Check if this is a client error (4xx status code)
    /// These errors are expected and should be logged at debug/trace level
    pub fn is_client_error(&self) -> bool {
        let status = self.status_code();
        status.is_client_error()
    }

    /// Check if this is a server error (5xx status code)
    /// These errors are unexpected and should be logged at error level
    pub fn is_server_error(&self) -> bool {
        let status = self.status_code();
        status.is_server_error()
    }
}

/// Whether this is a development run.
///
/// Read once, not per request. Unset means production, so a deployment
/// that sets nothing is the one that says least.
pub fn in_development() -> bool {
    static DEV: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *DEV.get_or_init(|| {
        std::env::var("TOXI_ENV")
            .map(|v| v == "development")
            .unwrap_or(false)
    })
}

/// What a client is allowed to be told about an error.
///
/// A 4xx carries its message, because the caller is the one who has to act
/// on it. A 5xx carries the status and nothing else: the detail is the
/// server's own, it is already on its way to the log, and a connection
/// string or a host name in a response body is somebody's first foothold.
/// `TOXI_ENV=development` hands the detail back for local work.
pub fn client_message(error: &Error) -> std::borrow::Cow<'_, str> {
    if error.is_server_error() && !in_development() {
        let status = error.status_code();
        return std::borrow::Cow::Borrowed(
            status.canonical_reason().unwrap_or("Internal Server Error"),
        );
    }
    std::borrow::Cow::Owned(error.to_string())
}

/// The one JSON body every error path answers with.
///
/// Both the built-in HTTP/1.1 codec and the hyper path call this, so the
/// same failure reads the same whichever protocol asked.
pub fn error_body(error: &Error) -> Vec<u8> {
    let message = client_message(error);
    serde_json::to_vec(&serde_json::json!({ "error": message.as_ref() })).unwrap_or_else(|_| {
        format!(r#"{{"error":"{}"}}"#, error.status_code()).into_bytes()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("a library Toxi has never heard of")]
    struct Foreign;

    #[test]
    fn any_error_takes_a_stranger() {
        let e: Error = AnyError::from(Foreign).into();
        assert_eq!(e.status_code(), http::StatusCode::INTERNAL_SERVER_ERROR);
        assert!(std::error::Error::source(&e).is_some());
    }

    // round tripping a Toxi error through the box must not turn a 404 into a 500
    #[test]
    fn any_error_keeps_a_toxi_status() {
        let e: Error = AnyError::from(Error::NotFound("widget".into())).into();
        assert_eq!(e.status_code(), http::StatusCode::NOT_FOUND);
    }

    #[test]
    fn with_status_picks_the_status_and_keeps_the_source() {
        let e = Error::with_status(http::StatusCode::CONFLICT, Foreign);
        assert_eq!(e.status_code(), http::StatusCode::CONFLICT);
        assert!(e.is_client_error());
        assert_eq!(e.to_string(), "a library Toxi has never heard of");
        assert!(std::error::Error::source(&e).is_some());
    }

    /// A 5xx body must not carry the thing that broke. This one came back
    /// from a real deployment with the database host in it.
    #[test]
    fn a_production_5xx_says_nothing_about_the_inside() {
        // in_development caches, so only assert the production branch here;
        // the development branch is covered by client_message directly.
        if in_development() {
            return;
        }
        let e = Error::InternalServerError(
            "error communicating with database: No route to host (os error 113)".into(),
        );
        let body = String::from_utf8(error_body(&e)).unwrap();
        assert_eq!(body, r#"{"error":"Internal Server Error"}"#);
        assert!(!body.contains("database"));
        assert!(!body.contains("113"));
    }

    /// A 4xx is the caller's problem to fix, so it keeps its message.
    #[test]
    fn a_4xx_still_explains_itself() {
        let e = Error::BadRequest("name must not be empty".into());
        let body = String::from_utf8(error_body(&e)).unwrap();
        assert!(body.contains("name must not be empty"), "body was {body}");
    }

    #[test]
    fn a_foreign_5xx_is_generic_too() {
        if in_development() {
            return;
        }
        let e = Error::with_status(http::StatusCode::BAD_GATEWAY, Foreign);
        let body = String::from_utf8(error_body(&e)).unwrap();
        assert_eq!(body, r#"{"error":"Bad Gateway"}"#);
    }

    #[test]
    fn result_still_defaults_to_the_toxi_error() {
        fn one() -> Result<u8> {
            Err(Error::BadRequest("no".into()))
        }
        fn two() -> Result<u8, Foreign> {
            Err(Foreign)
        }
        assert!(one().is_err());
        assert!(two().is_err());
    }
}

/// A request body that failed while being read. A limit set by a layer
/// under the router (tower-http's `RequestBodyLimitLayer`) is a 413, the
/// rest is a 500.
pub(crate) fn body_read_error(e: crate::types::BodyError) -> Error {
    match crate::service::classify(&e) {
        Some(http::StatusCode::PAYLOAD_TOO_LARGE) => {
            Error::PayloadTooLarge(format!("body is larger than the limit: {e}"))
        }
        _ => Error::InternalServerError(format!("Failed to read body: {e}")),
    }
}
