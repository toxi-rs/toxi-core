//! Tower and tower-http around a Router or a Server.
//!
//! A [`Router`](crate::Router) is a `tower::Service` from
//! `http::Request<B>` to `http::Response<Body>`, for any request body `B`
//! that yields [`Bytes`]. That is the shape every tower-http layer expects,
//! so the layers wrap a router as it is:
//!
//! ```rust,ignore
//! use tower::ServiceBuilder;
//! use tower_http::{compression::CompressionLayer, trace::TraceLayer};
//!
//! let app = ServiceBuilder::new()
//!     .layer(TraceLayer::new_for_http())
//!     .layer(CompressionLayer::new())
//!     .service(router);
//!
//! Server::new(app).listen(8080).await
//! ```
//!
//! (`ignore` because tower-http is not a dependency of this crate; the
//! same code runs in `tests/tower_http.rs`.)
//!
//! [`Server`](crate::Server) takes any service whose response is an
//! `http::Response<B>` or a [`ToxiResponse`], and whose error converts into
//! a boxed error. A foreign body is boxed once on the way out; a router's
//! own response is passed through as it is, so a server with no layers
//! pays nothing for this.
//!
//! [`Router::layer`](crate::Router::layer) takes the same layers and puts
//! them around the whole router, routes and misses alike:
//!
//! ```rust,ignore
//! let mut router = Router::new()
//!     .layer(TraceLayer::new_for_http())
//!     .layer(CompressionLayer::new());
//! router.get("/", hello);
//! Server::new(router).listen(8080).await
//! ```
//!
//! The one difference is what the layers see when a request fails. Under
//! `Router::layer`, a 404, a 405 or a handler error has already become its
//! response, so CORS headers, compression and a trace span reach it like
//! any other. Around a router in `ServiceBuilder`, the failure passes
//! through the layers as an `Err` and the server writes it, so a layer that
//! only edits responses never sees it. For CORS that is why
//! `Router::layer` or [`Server::with_cors`](crate::Server::with_cors) is
//! the place for it.
//!
//! An error from a layer becomes a response with the status it means, see
//! [`into_error`]. A handler never sees any of this: it still returns a
//! [`Response`](crate::Response).

use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::StatusCode;
use tower_service::Service;

use crate::error::Error;
use crate::types::{Body, ToxiRequest, ToxiResponse};

/// What a router answers as a `tower::Service`, and what tower-http layers
/// expect from the service they wrap.
pub type HttpResponse = http::Response<Body>;

/// Any error, boxed. What tower layers return when they fail.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// `value` as a `U` when `T` and `U` are the same type, otherwise back.
/// The check is on types, so it folds away at compile time.
#[inline(always)]
pub(crate) fn same<T: 'static, U: 'static>(value: T) -> std::result::Result<U, T> {
    if std::any::TypeId::of::<T>() == std::any::TypeId::of::<U>() {
        let value = ManuallyDrop::new(value);
        // SAFETY: T and U are the same type, checked just above.
        Ok(unsafe { std::ptr::read(&*value as *const T as *const U) })
    } else {
        Err(value)
    }
}

/// A response a server or a toxi middleware can take from the service
/// under it: a [`ToxiResponse`], or an `http::Response<B>` with any body
/// of bytes.
pub trait IntoServiceResponse {
    /// Into the one response type the server writes.
    fn into_service_response(self) -> ToxiResponse;
}

impl IntoServiceResponse for ToxiResponse {
    #[inline(always)]
    fn into_service_response(self) -> ToxiResponse {
        self
    }
}

impl<B> IntoServiceResponse for http::Response<B>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    #[inline(always)]
    fn into_service_response(self) -> ToxiResponse {
        match same::<http::Response<B>, http::Response<Body>>(self) {
            Ok(own) => ToxiResponse(own),
            Err(other) => ToxiResponse(other.map(Body::wrap)),
        }
    }
}

/// Turn a service error into a toxi [`Error`], which knows its status.
///
/// | error | status |
/// | --- | --- |
/// | a toxi [`Error`] | its own |
/// | tower's timeout `Elapsed` | 408 |
/// | tower's load-shed `Overloaded` | 503 |
/// | `http_body_util::LengthLimitError`, from `RequestBodyLimitLayer` | 413 |
/// | anything else | 500 |
///
/// These are looked for down the source chain too.
#[inline]
pub fn into_error<E: Into<BoxError> + 'static>(error: E) -> Error {
    match same::<E, Error>(error) {
        Ok(own) => own,
        Err(other) => from_boxed(other.into()),
    }
}

#[cold]
fn from_boxed(error: BoxError) -> Error {
    let error = match error.downcast::<Error>() {
        Ok(own) => return *own,
        Err(error) => error,
    };
    match classify(&*error) {
        Some(status) => Error::Foreign {
            status,
            message: error.to_string(),
            source: error,
        },
        None => Error::InternalServerErrorWithSource {
            message: error.to_string(),
            source: error,
        },
    }
}

/// The status an error from a well known layer means, if it is one.
pub(crate) fn classify(error: &(dyn std::error::Error + 'static)) -> Option<StatusCode> {
    let mut cur = Some(error);
    while let Some(e) = cur {
        if e.is::<tower::timeout::error::Elapsed>() {
            return Some(StatusCode::REQUEST_TIMEOUT);
        }
        if e.is::<tower::load_shed::error::Overloaded>() {
            return Some(StatusCode::SERVICE_UNAVAILABLE);
        }
        if e.is::<http_body_util::LengthLimitError>() {
            return Some(StatusCode::PAYLOAD_TOO_LARGE);
        }
        if let Some(own) = e.downcast_ref::<Error>() {
            return Some(own.status_code());
        }
        cur = e.source();
    }
    None
}

/// Anything [`Server`](crate::Server) can serve.
///
/// Implemented for every `tower::Service<Request>` that is `Clone + Send +
/// Sync`, whose response is [`IntoServiceResponse`] and whose error is
/// `Into<BoxError>`. A [`Router`](crate::Router) is one, and so is a
/// router under any stack of tower or tower-http layers.
pub trait HttpService: Clone + Send + Sync + 'static {
    #[doc(hidden)]
    type Service: Service<ToxiRequest, Response = ToxiResponse, Error = Error, Future = Self::Fut>
        + Clone
        + Send
        + Sync
        + 'static;
    #[doc(hidden)]
    type Fut: Future<Output = Result<ToxiResponse, Error>> + Send + 'static;
    #[doc(hidden)]
    fn into_http_service(self) -> Self::Service;
}

impl<S> HttpService for S
where
    S: Service<ToxiRequest> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    S::Response: IntoServiceResponse,
    S::Error: Into<BoxError> + 'static,
{
    type Service = Normalized<S>;
    type Fut = NormalizedFuture<S::Future>;
    #[inline]
    fn into_http_service(self) -> Normalized<S> {
        Normalized(self)
    }
}

/// A service with its response and error turned into toxi's own.
#[doc(hidden)]
#[derive(Clone)]
pub struct Normalized<S>(S);

impl<S> Service<ToxiRequest> for Normalized<S>
where
    S: Service<ToxiRequest>,
    S::Response: IntoServiceResponse,
    S::Error: Into<BoxError> + 'static,
{
    type Response = ToxiResponse;
    type Error = Error;
    type Future = NormalizedFuture<S::Future>;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        self.0.poll_ready(cx).map_err(into_error)
    }

    #[inline]
    fn call(&mut self, req: ToxiRequest) -> Self::Future {
        NormalizedFuture(self.0.call(req))
    }
}

/// The future [`normalize`] returns.
pub struct NormalizedFuture<F>(F);

/// A service's future with its response turned into a [`ToxiResponse`] and
/// its error into an [`Error`]. For middleware that sits over a router, or
/// over anything else [`Server`](crate::Server) can serve:
///
/// ```rust
/// use std::future::Future;
/// use std::pin::Pin;
/// use std::task::{Context, Poll};
/// use toxi_core::service::{into_error, normalize, BoxError, IntoServiceResponse};
/// use toxi_core::{Body, Error, Request};
/// use tower_service::Service;
///
/// #[derive(Clone)]
/// struct Stamp<S>(S);
///
/// impl<S> Service<Request> for Stamp<S>
/// where
///     S: Service<Request>,
///     S::Future: Send + 'static,
///     S::Response: IntoServiceResponse,
///     S::Error: Into<BoxError> + 'static,
/// {
///     type Response = http::Response<Body>;
///     type Error = Error;
///     type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Error>> + Send>>;
///
///     fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
///         self.0.poll_ready(cx).map_err(into_error)
///     }
///
///     fn call(&mut self, req: Request) -> Self::Future {
///         let fut = normalize(self.0.call(req));
///         Box::pin(async move {
///             let mut res = fut.await?;
///             res.headers_mut().insert("x-stamp", "1".parse().unwrap());
///             Ok(res.into_inner())
///         })
///     }
/// }
/// ```
#[inline]
pub fn normalize<F, R, E>(future: F) -> NormalizedFuture<F>
where
    F: Future<Output = Result<R, E>>,
    R: IntoServiceResponse,
    E: Into<BoxError> + 'static,
{
    NormalizedFuture(future)
}

impl<F, R, E> Future for NormalizedFuture<F>
where
    F: Future<Output = Result<R, E>>,
    R: IntoServiceResponse,
    E: Into<BoxError> + 'static,
{
    type Output = Result<ToxiResponse, Error>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: plain structural projection, F is never moved out.
        let inner = unsafe { self.map_unchecked_mut(|s| &mut s.0) };
        match inner.poll(cx) {
            Poll::Ready(Ok(r)) => Poll::Ready(Ok(r.into_service_response())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(into_error(e))),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A request with any body as one with toxi's [`Body`]. A request that
/// already has one is moved, not rebuilt.
#[inline(always)]
pub(crate) fn into_toxi_request<B>(req: http::Request<B>) -> ToxiRequest
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    match same::<http::Request<B>, ToxiRequest>(req) {
        Ok(own) => own,
        Err(other) => other.map(Body::wrap),
    }
}

/// Wait for a service to be ready, as tower asks before every call.
#[inline]
pub(crate) async fn ready<S, R>(service: &mut S) -> Result<(), S::Error>
where
    S: Service<R>,
{
    std::future::poll_fn(|cx| service.poll_ready(cx)).await
}

/// Ready, then call: what a server does with each request.
#[allow(dead_code)] // unused with h1 and lambda both off
#[inline]
pub(crate) async fn ready_then_call<S, R>(service: &mut S, req: R) -> Result<S::Response, S::Error>
where
    S: Service<R>,
{
    ready(service).await?;
    service.call(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_moves_only_between_equal_types() {
        assert_eq!(same::<u32, u32>(7), Ok(7));
        assert_eq!(same::<u32, u64>(7), Err(7));
        let s = same::<String, String>("x".to_string()).unwrap();
        assert_eq!(s, "x");
    }

    #[test]
    fn layer_errors_have_their_status() {
        let e = into_error(tower::timeout::error::Elapsed::new());
        assert_eq!(e.status_code(), StatusCode::REQUEST_TIMEOUT);
        let e = into_error(tower::load_shed::error::Overloaded::new());
        assert_eq!(e.status_code(), StatusCode::SERVICE_UNAVAILABLE);
        let e = into_error(Error::NotFound("x".into()));
        assert_eq!(e.status_code(), StatusCode::NOT_FOUND);
        let e = into_error(std::io::Error::other("boom"));
        assert_eq!(e.status_code(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
