//! Turning async functions into something the route tree can store.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tower_service::Service;

use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};
#[cfg(feature = "openapi")]
use super::describe::{Input, Output};

/// The future an [`Endpoint`] returns.
pub type EndpointFuture = Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>>;

/// Trait for type-erased handlers stored in the router
pub trait Endpoint: Send + Sync + 'static {
    fn call(&self, req: ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>>;
}

impl Endpoint for Arc<dyn Endpoint> {
    fn call(&self, req: ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>> {
        (**self).call(req)
    }
}

/// A `tower::Service` wrapper around a type-erased [`Endpoint`].
///
/// Bridges the `Endpoint` trait with tower's `Service` trait so that
/// handlers can be used with tower middleware and hyper's server stack.
pub struct EndpointService(pub Arc<dyn Endpoint>);

impl Clone for EndpointService {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

/// Speaks `http::Request<B>` to `http::Response<Body>`, so a tower-http
/// layer given to [`Router::layer`](crate::Router::layer) can wrap it.
impl<B> Service<http::Request<B>> for EndpointService
where
    B: http_body::Body<Data = bytes::Bytes> + Send + 'static,
    B::Error: Into<crate::service::BoxError>,
{
    type Response = http::Response<crate::types::Body>;
    type Error = Error;
    type Future = futures_util::future::MapOk<EndpointFuture, fn(ToxiResponse) -> http::Response<crate::types::Body>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        use futures_util::TryFutureExt;
        let req = crate::service::into_toxi_request(req);
        Endpoint::call(&*self.0, req).map_ok(ToxiResponse::into_inner as fn(_) -> _)
    }
}

impl Endpoint for EndpointService {
    fn call(&self, req: ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>> {
        self.0.call(req)
    }
}

/// What a handler is allowed to return.
///
/// A handler may hand back a [`ToxiResponse`], or a `Result<ToxiResponse, E>`
/// for any error that converts into [`Error`]. That second one is how a
/// handler carries an error from a library Toxi does not ship: write
/// `impl From<MyError> for toxi::Error`, or use
/// [`AnyError`](crate::error::AnyError) and skip even that.
pub trait IntoHandlerResult {
    fn into_handler_result(self) -> Result<ToxiResponse>;

    #[cfg(feature = "openapi")]
    #[doc(hidden)]
    fn output() -> Output
    where
        Self: Sized,
    {
        Output::Response
    }
}

impl IntoHandlerResult for ToxiResponse {
    #[inline]
    fn into_handler_result(self) -> Result<ToxiResponse> {
        Ok(self)
    }
}

impl<E: Into<Error>> IntoHandlerResult for std::result::Result<ToxiResponse, E> {
    #[inline]
    fn into_handler_result(self) -> Result<ToxiResponse> {
        self.map_err(Into::into)
    }
}

/// A handler can return `Json(value)`: a 200 with the value as JSON.
impl<T: serde::Serialize> IntoHandlerResult for crate::extract::Json<T> {
    #[inline]
    fn into_handler_result(self) -> Result<ToxiResponse> {
        Ok(ToxiResponse::json(self.0))
    }

    #[cfg(feature = "openapi")]
    fn output() -> Output {
        Output::Json
    }
}

impl<T: serde::Serialize, E: Into<Error>> IntoHandlerResult
    for std::result::Result<crate::extract::Json<T>, E>
{
    #[inline]
    fn into_handler_result(self) -> Result<ToxiResponse> {
        self.map(|json| ToxiResponse::json(json.0)).map_err(Into::into)
    }

    #[cfg(feature = "openapi")]
    fn output() -> Output {
        Output::Json
    }
}

/// Trait for async functions that can be used as handlers
pub trait Handler<Args>: Clone + Send + Sync + 'static {
    fn call(&self, req: ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>>;

    #[cfg(feature = "openapi")]
    #[doc(hidden)]
    fn inputs() -> Vec<Input>
    where
        Self: Sized,
    {
        Vec::new()
    }

    #[cfg(feature = "openapi")]
    #[doc(hidden)]
    fn output() -> Output
    where
        Self: Sized,
    {
        Output::Response
    }
}

// Wrapper to convert Handler<Args> into Endpoint
pub(crate) struct HandlerService<H, Args> {
    handler: H,
    // fn() -> Args: the service never holds an Args, so it is Sync even
    // when an extractor (a pooled connection, say) is only Send.
    _marker: std::marker::PhantomData<fn() -> Args>,
}

impl<H, Args> HandlerService<H, Args> {
    pub(crate) fn new(handler: H) -> Self {
        Self {
            handler,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<H, Args> Endpoint for HandlerService<H, Args>
where
    H: Handler<Args>,
    Args: Send + 'static,
{
    fn call(&self, req: ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>> {
        self.handler.call(req)
    }
}

// Handler for Fn() -> Fut (no extractors)
impl<F, Fut, R> Handler<()> for F
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = R> + Send + 'static,
    R: IntoHandlerResult + 'static,
{
    fn call(&self, _req: ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>> {
        let fut = self();
        Box::pin(async move { fut.await.into_handler_result() })
    }

    #[cfg(feature = "openapi")]
    fn output() -> Output {
        R::output()
    }
}

// Handler for Fn(ToxiRequest) -> Fut (raw request)
impl<F, Fut, R> Handler<ToxiRequest> for F
where
    F: Fn(ToxiRequest) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = R> + Send + 'static,
    R: IntoHandlerResult + 'static,
{
    fn call(&self, req: ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>> {
        let fut = self(req);
        Box::pin(async move { fut.await.into_handler_result() })
    }

    #[cfg(feature = "openapi")]
    fn inputs() -> Vec<Input> {
        vec![Input::Request]
    }

    #[cfg(feature = "openapi")]
    fn output() -> Output {
        R::output()
    }
}

/// Generate [`Handler`] implementations for functions taking this many
/// extractors.
///
/// Internal to this crate, and it has to be: the impl it writes has an
/// uncovered type parameter in the self position, so the orphan rule
/// refuses it from anywhere else (E0210). The way past twelve extractors
/// is to bundle some of them into one type that implements
/// [`FromRequest`](crate::extract::FromRequest) and take that:
///
/// ```rust
/// use toxi_core::{Cookies, FromRequest, Request, Result, Trace};
///
/// struct Context {
///     cookies: Cookies,
///     trace: Trace,
/// }
///
/// impl FromRequest for Context {
///     async fn from_request(req: &mut Request) -> Result<Self> {
///         Ok(Self {
///             cookies: Cookies::from_request(req).await?,
///             trace: Trace::from_request(req).await?,
///         })
///     }
/// }
/// ```
macro_rules! impl_handler_for_fn {
    // impl_handler_for_fn!(T1, T2, T3): user-supplied type idents
    ($($T:ident),+) => {
        #[allow(non_snake_case)]
        impl<F, Fut, R, $($T,)*> Handler<($($T,)*)> for F
        where
            F: Fn($($T,)*) -> Fut + Clone + Send + Sync + 'static,
            Fut: Future<Output = R> + Send + 'static,
            R: $crate::router::IntoHandlerResult + 'static,
            $($T: $crate::extract::FromRequest + Send + 'static,)*
        {
            fn call(&self, mut req: ToxiRequest) -> Pin<Box<dyn Future<Output = $crate::Result<ToxiResponse>> + Send>> {
                let handler = self.clone();
                Box::pin(async move {
                    $(let $T = $T::from_request(&mut req).await?;)*
                    $crate::router::IntoHandlerResult::into_handler_result(handler($($T,)*).await)
                })
            }

            #[cfg(feature = "openapi")]
            fn inputs() -> Vec<Input> {
                vec![$(<$T as $crate::extract::FromRequest>::input(),)*]
            }

            #[cfg(feature = "openapi")]
            fn output() -> Output {
                <R as $crate::router::IntoHandlerResult>::output()
            }
        }
    };
}

// Handler arities 1 through 12. More can only be added here.
impl_handler_for_fn!(T1);
impl_handler_for_fn!(T1, T2);
impl_handler_for_fn!(T1, T2, T3);
impl_handler_for_fn!(T1, T2, T3, T4);
impl_handler_for_fn!(T1, T2, T3, T4, T5);
impl_handler_for_fn!(T1, T2, T3, T4, T5, T6);
impl_handler_for_fn!(T1, T2, T3, T4, T5, T6, T7);
impl_handler_for_fn!(T1, T2, T3, T4, T5, T6, T7, T8);
impl_handler_for_fn!(T1, T2, T3, T4, T5, T6, T7, T8, T9);
impl_handler_for_fn!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10);
impl_handler_for_fn!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11);
impl_handler_for_fn!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12);

/// Trait that provides compile-time verification that a function is a valid handler.
///
/// This is used by the [`handler_fn`] function to give clear, readable error messages
/// when a function doesn't satisfy the handler requirements, rather than the cryptic
/// trait-bound errors that would otherwise surface from the router.
///
/// # Example
///
/// ```rust
/// use std::sync::Arc;
/// use toxi_core::{handler_fn, Response, Result, Router, State};
///
/// #[derive(Clone)]
/// struct AppState;
///
/// async fn my_handler(State(_s): State<Arc<AppState>>) -> Result<Response> {
///     Ok(Response::text("users"))
/// }
///
/// // This compiles because the function matches Handler<(State<Arc<AppState>>,)>
/// let h = handler_fn(my_handler);
/// let mut router = Router::new();
/// router.get("/users", h);
///
/// // This would fail at compile time with a clear error if the function
/// // has extractors that don't implement FromRequest.
/// ```
pub trait IntoHandler<Args>: Handler<Args> + Sized {
    fn into_handler(self) -> Self {
        self
    }
}

impl<H, Args> IntoHandler<Args> for H where H: Handler<Args> {}

/// Compile-time handler verification helper.
///
/// Wraps a handler function and ensures at compile time that all its extractors
/// implement `FromRequest`. Provides clearer error messages than raw trait bounds.
///
/// # Example
///
/// ```rust
/// use std::sync::Arc;
/// use toxi_core::response::helpers;
/// use toxi_core::{handler_fn, json, Result, Router, State, ToxiResponse};
///
/// #[derive(Clone)]
/// struct AppState;
///
/// async fn index(State(_s): State<Arc<AppState>>) -> Result<ToxiResponse> {
///     Ok(helpers::json(json!({"ok": true})))
/// }
///
/// // Verified at compile time:
/// let mut router = Router::new();
/// router.get("/", handler_fn(index));
/// ```
pub fn handler_fn<H, Args>(handler: H) -> H
where
    H: IntoHandler<Args>,
    Args: Send + 'static,
{
    handler
}
