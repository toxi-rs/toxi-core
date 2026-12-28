//! The request, response and body types every handler sees.
//!
//! [`ToxiRequest`] is `http::Request<Body>` and nothing more.
//! [`ToxiResponse`] is a newtype over `http::Response<Body>` that adds the
//! constructors in [`response`](crate::response) and derefs to the inner
//! response, so the whole `http` API is still there. Both are re-exported
//! at the crate root as `Request` and `Response`.
//!
//! [`Body`] is a concrete enum rather than a trait object, so an empty
//! body, bytes already in hand and hyper's incoming stream each cost no
//! allocation. `BoxBody` and `ToxiBody` name the same type.
//!
//! ```rust
//! use toxi_core::{Body, Response};
//! use http_body::Body as _;
//!
//! assert!(Body::empty().is_end_stream());
//! assert_eq!(Body::from("hello").size_hint().exact(), Some(5));
//!
//! let (_tx, streamed) = Body::channel();
//! assert_eq!(streamed.size_hint().exact(), None);
//!
//! let res = Response::new(http::Response::new(Body::from("hi")));
//! assert_eq!(res.status(), http::StatusCode::OK);
//! ```
//!
//! A body that ends normally and one that fails are different things on the
//! wire: the first gets its terminator, the second withholds it and the
//! connection closes. [`BodyError`] is how a handler says the second one,
//! through [`BodySender::abort`] or an `Err` item from
//! [`Body::from_stream`]. [`BodyClosed`] is the other direction: nothing is
//! reading any more, which is usually the client hanging up.
//!
//! See `docs/responses.md`.

mod body;

pub use body::{Body, BodyClosed, BodyError, BodySender};

use hyper::{Request, Response};

/// The old name for [`Body`], kept so existing code keeps compiling.
pub type BoxBody = Body;

/// Alias for [`Body`], the body type carried by [`ToxiRequest`].
pub type ToxiBody = Body;

/// The Toxi HTTP request type.
///
/// Alias for `hyper::Request` parameterized with [`ToxiBody`].
pub type ToxiRequest = Request<ToxiBody>;

/// The Toxi HTTP response type.
///
/// A newtype wrapper around `hyper::Response<BoxBody>` that provides
/// convenience constructors (see [`ToxiResponse::json`], [`ToxiResponse::text`],
/// [`ToxiResponse::html`]) and implements `Into<hyper::Response<B>>` for
/// arbitrary body types via the `From` trait.
pub struct ToxiResponse(pub Response<BoxBody>);

impl ToxiResponse {
    /// Create a new `ToxiResponse` from a raw hyper response.
    pub fn new(response: Response<BoxBody>) -> Self {
        Self(response)
    }

    /// Consume the wrapper and return the inner `hyper::Response<BoxBody>`.
    pub fn into_inner(self) -> Response<BoxBody> {
        self.0
    }

    /// Convenience method to get the status code (avoids needing a full Into conversion in test code)
    pub fn status(&self) -> http::StatusCode {
        self.0.status()
    }

    /// Convenience method to get a reference to the response headers
    pub fn headers(&self) -> &http::HeaderMap {
        self.0.headers()
    }

    /// Convenience method to get a mutable reference to the response headers
    pub fn headers_mut(&mut self) -> &mut http::HeaderMap {
        self.0.headers_mut()
    }
}

/// Status, version, headers and a summary of the body: its kind and, when
/// it is already in memory, its length. Body bytes are never printed.
///
/// ```rust
/// let res = toxi_core::Response::text("hello");
/// let out = format!("{res:?}");
/// assert!(out.contains("200") && out.contains("5 bytes"));
/// assert!(!out.contains("hello"));
/// ```
impl std::fmt::Debug for ToxiResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToxiResponse")
            .field("status", &self.0.status())
            .field("version", &self.0.version())
            .field("headers", self.0.headers())
            .field("body", self.0.body())
            .finish()
    }
}

impl std::ops::Deref for ToxiResponse {
    type Target = Response<BoxBody>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ToxiResponse {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl From<Response<BoxBody>> for ToxiResponse {
    fn from(inner: Response<BoxBody>) -> Self {
        Self(inner)
    }
}

/// Generic conversion from `ToxiResponse` to any `hyper::Response<B>` where `B: Default + From<BoxBody>`
impl<B: Default + From<BoxBody>> From<ToxiResponse> for hyper::Response<B> {
    fn from(wrapper: ToxiResponse) -> Self {
        let (parts, body) = wrapper.0.into_parts();
        Self::from_parts(parts, B::from(body))
    }
}

/// Helper function to create an `Ok(Result<T>)` in closure contexts where
/// the compiler cannot infer the error type parameter `E` on `std::result::Result::Ok`.
///
/// This shadows `std::result::Result::Ok` when `crate::types::*` or `toxi::prelude::*`
/// is in scope, so you can write `Ok(value)` inside `.map()` closures without a
/// turbofish annotation.
///
/// # Example
///
/// ```rust
/// use toxi_core::Result;
///
/// let items = ["a", "b"];
/// let parsed: Result<Vec<String>> = items.into_iter().map(|s| Ok(s.to_string())).collect();
/// assert_eq!(parsed.unwrap(), ["a", "b"]);
/// ```
#[inline]
#[allow(non_snake_case)]
pub fn Ok<T>(value: T) -> crate::error::Result<T> {
    std::result::Result::Ok(value)
}

#[cfg(test)]
mod debug_tests {
    use super::*;

    #[test]
    fn debug_shows_the_head_and_not_the_body() {
        let mut res = ToxiResponse::new(
            Response::builder()
                .status(404)
                .header("content-type", "text/plain")
                .body(Body::from("secret ".repeat(1000)))
                .unwrap(),
        );
        res.headers_mut().insert("x-request-id", "abc".parse().unwrap());
        let out = format!("{res:?}");
        assert!(out.contains("404"), "{out}");
        assert!(out.contains("x-request-id"), "{out}");
        assert!(out.contains("7000 bytes"), "{out}");
        assert!(!out.contains("secret"), "{out}");
    }
}
