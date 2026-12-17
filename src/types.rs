use http_body_util::combinators::BoxBody as HttpBoxBody;
use bytes::Bytes;
use hyper::{Request, Response};

/// The body carried by every Toxi request and response.
///
/// This used to be `BoxBody`, a trait object, which meant hyper's incoming body
/// was boxed on the way in and every response body was boxed on the way out -
/// two heap allocations per request before a handler did anything. The common
/// cases are an empty body, some bytes we already have, or hyper's own stream,
/// so they are variants instead. `Boxed` is still there for anything else.
#[derive(Default)]
pub enum Body {
    /// No body at all.
    #[default]
    Empty,
    /// Bytes already in hand, handed over in one frame.
    Full(Option<Bytes>),
    /// Hyper's incoming request body, passed through untouched.
    Incoming(hyper::body::Incoming),
    /// Anything else, for the cases the variants above do not cover.
    Boxed(HttpBoxBody<Bytes, hyper::Error>),
}

impl Body {
    /// An empty body.
    pub fn empty() -> Self {
        Body::Empty
    }

    /// Hyper's incoming body, without boxing it.
    pub fn incoming(body: hyper::body::Incoming) -> Self {
        Body::Incoming(body)
    }

    /// Wrap any other body. Allocates; the variants above do not.
    pub fn new<B>(body: B) -> Self
    where
        B: http_body::Body<Data = Bytes, Error = hyper::Error> + Send + Sync + 'static,
    {
        use http_body_util::BodyExt;
        Body::Boxed(body.boxed())
    }
}



impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Body::Full(Some(bytes))
    }
}

impl From<Vec<u8>> for Body {
    fn from(bytes: Vec<u8>) -> Self {
        Body::Full(Some(Bytes::from(bytes)))
    }
}

impl From<String> for Body {
    fn from(text: String) -> Self {
        Body::Full(Some(Bytes::from(text)))
    }
}

impl From<&'static str> for Body {
    fn from(text: &'static str) -> Self {
        Body::Full(Some(Bytes::from_static(text.as_bytes())))
    }
}

impl std::fmt::Debug for Body {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Body::Empty => f.write_str("Body::Empty"),
            Body::Full(b) => write!(f, "Body::Full({} bytes)", b.as_ref().map_or(0, |b| b.len())),
            Body::Incoming(_) => f.write_str("Body::Incoming"),
            Body::Boxed(_) => f.write_str("Body::Boxed"),
        }
    }
}

impl http_body::Body for Body {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>>
    {
        use std::task::Poll;
        match self.get_mut() {
            Body::Empty => Poll::Ready(None),
            Body::Full(slot) => match slot.take() {
                Some(bytes) if !bytes.is_empty() => {
                    let frame = http_body::Frame::data(bytes);
                    let ok = std::result::Result::<http_body::Frame<Bytes>, hyper::Error>::Ok(frame);
                    Poll::Ready(Some(ok))
                }
                _ => Poll::Ready(None),
            },
            Body::Incoming(inner) => std::pin::Pin::new(inner).poll_frame(cx),
            Body::Boxed(inner) => std::pin::Pin::new(inner).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Body::Empty => true,
            Body::Full(slot) => slot.as_ref().is_none_or(|b| b.is_empty()),
            Body::Incoming(inner) => inner.is_end_stream(),
            Body::Boxed(inner) => inner.is_end_stream(),
        }
    }

    fn size_hint(&self) -> http_body::SizeHint {
        match self {
            Body::Empty => http_body::SizeHint::with_exact(0),
            Body::Full(slot) => {
                http_body::SizeHint::with_exact(slot.as_ref().map_or(0, |b| b.len()) as u64)
            }
            Body::Incoming(inner) => inner.size_hint(),
            Body::Boxed(inner) => inner.size_hint(),
        }
    }
}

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
/// ```rust,ignore
/// use toxi::prelude::*;
///
/// let parsed: Result<Vec<String>> = items.into_iter().map(|s| {
///     Ok(s.to_string())
/// }).collect();
/// ```
#[inline]
#[allow(non_snake_case)]
pub fn Ok<T>(value: T) -> crate::error::Result<T> {
    std::result::Result::Ok(value)
}
