//! What `Router::layer` does with the layer it is given.
//!
//! Two kinds of layer go in: one whose service is a `tower::Service`,
//! which is every tower and tower-http layer, and one whose service is an
//! [`Endpoint`]. Both wrap the whole router: every route whenever it was
//! registered, and the misses too (404, 405, a CORS preflight). The
//! compiler picks between them from the layer's service type, so the call
//! site is `router.layer(x)` either way.
//!
//! `Router::route_layer` takes an Endpoint layer for the routes registered
//! after it only.

use std::sync::{Arc, OnceLock};

use tower_service::Service;

use super::handler::{Endpoint, EndpointService, EndpointFuture};
use super::Router;
use crate::service::{into_error, BoxError, IntoServiceResponse};
use crate::types::ToxiRequest;

/// One tower layer, kept so the stack can be built again after a route is
/// added.
pub(super) type Outer = Arc<dyn Fn(Arc<dyn Endpoint>) -> Arc<dyn Endpoint> + Send + Sync>;

/// The tower layers on a router and, once a request has needed it, the
/// stack they make around the router.
pub(super) struct OuterStack {
    pub(super) layers: Vec<Outer>,
    pub(super) built: OnceLock<Arc<dyn Endpoint>>,
}

impl OuterStack {
    /// Same layers, nothing built. Called whenever the router changes,
    /// because the built stack holds a copy of it.
    pub(super) fn fresh(&self) -> Self {
        Self { layers: self.layers.clone(), built: OnceLock::new() }
    }
}

/// A layer [`Router::layer`] accepts. `M` is a marker the compiler infers;
/// nobody writes it.
pub trait RouterLayer<M> {
    #[doc(hidden)]
    fn add_to(self, router: &mut Router);
}

/// Marker: the layer's service is an [`Endpoint`].
#[doc(hidden)]
pub enum EachRoute {}

/// Marker: the layer's service is a `tower::Service`.
#[doc(hidden)]
pub enum WholeRouter {}

impl<L> RouterLayer<EachRoute> for L
where
    L: tower::Layer<EndpointService> + Send + Sync + 'static,
    L::Service: Endpoint,
{
    fn add_to(self, router: &mut Router) {
        push_outer(router, Arc::new(move |inner| {
            Arc::new(self.layer(EndpointService(inner))) as Arc<dyn Endpoint>
        }));
    }
}

fn push_outer(router: &mut Router, outer: Outer) {
    let mut layers = router.outer.as_ref().map(|o| o.layers.clone()).unwrap_or_default();
    layers.push(outer);
    router.outer = Some(Arc::new(OuterStack { layers, built: OnceLock::new() }));
}

impl Router {
    /// Wrap each route registered after this call in an [`Endpoint`]
    /// layer, and nothing else: not the routes already there, and not a
    /// 404 or 405.
    ///
    /// For a guard on some routes and not others, register the open ones
    /// first. [`layer`](Self::layer) wraps the whole router instead.
    ///
    /// ```rust
    /// use std::future::Future;
    /// use std::pin::Pin;
    /// use toxi_core::router::{Endpoint, EndpointService};
    /// use toxi_core::{Error, Request, Response, Result, Router};
    ///
    /// struct RequireKey(EndpointService);
    ///
    /// impl Endpoint for RequireKey {
    ///     fn call(&self, req: Request) -> Pin<Box<dyn Future<Output = Result<Response>> + Send>> {
    ///         if req.headers().get("x-api-key").is_none() {
    ///             return Box::pin(async { Err(Error::Unauthorized("api key".into())) });
    ///         }
    ///         self.0.call(req)
    ///     }
    /// }
    ///
    /// struct RequireKeyLayer;
    ///
    /// impl tower::Layer<EndpointService> for RequireKeyLayer {
    ///     type Service = RequireKey;
    ///     fn layer(&self, inner: EndpointService) -> RequireKey {
    ///         RequireKey(inner)
    ///     }
    /// }
    ///
    /// # async fn health() -> Result<Response> { Ok(Response::text("ok")) }
    /// # async fn orders() -> Result<Response> { Ok(Response::text("[]")) }
    /// let mut router = Router::new();
    /// router.get("/health", health); // open
    /// let mut router = router.route_layer(RequireKeyLayer);
    /// router.get("/orders", orders); // needs a key
    /// ```
    pub fn route_layer<L>(mut self, layer: L) -> Self
    where
        L: tower::Layer<EndpointService> + Send + Sync + 'static,
        L::Service: Endpoint,
    {
        let layer = Arc::new(layer);
        Arc::make_mut(&mut self.middleware).push(Arc::new(move |endpoint| {
            Arc::new(layer.layer(EndpointService(endpoint)))
        }));
        self
    }
}

impl<L> RouterLayer<WholeRouter> for L
where
    L: tower::Layer<EndpointService> + Send + Sync + 'static,
    L::Service: Service<ToxiRequest> + Clone + Send + Sync + 'static,
    <L::Service as Service<ToxiRequest>>::Future: Send + 'static,
    <L::Service as Service<ToxiRequest>>::Response: IntoServiceResponse,
    <L::Service as Service<ToxiRequest>>::Error: Into<BoxError> + 'static,
{
    fn add_to(self, router: &mut Router) {
        push_outer(router, Arc::new(move |inner| {
            Arc::new(Layered(self.layer(EndpointService(inner)))) as Arc<dyn Endpoint>
        }));
    }
}

/// A tower service seen as an [`Endpoint`].
struct Layered<S>(S);

impl<S> Endpoint for Layered<S>
where
    S: Service<ToxiRequest> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    S::Response: IntoServiceResponse,
    S::Error: Into<BoxError> + 'static,
{
    fn call(&self, req: ToxiRequest) -> EndpointFuture {
        // tower's contract: a fresh clone, ready, then called
        let mut svc = self.0.clone();
        // most layers are ready at once; then only the call is boxed
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match svc.poll_ready(&mut cx) {
            std::task::Poll::Ready(Ok(())) => {
                let call = svc.call(req);
                Box::pin(async move {
                    call.await.map(IntoServiceResponse::into_service_response).map_err(into_error)
                })
            }
            std::task::Poll::Ready(Err(e)) => Box::pin(std::future::ready(Err(into_error(e)))),
            std::task::Poll::Pending => Box::pin(async move {
                crate::service::ready(&mut svc).await.map_err(into_error)?;
                svc.call(req)
                    .await
                    .map(IntoServiceResponse::into_service_response)
                    .map_err(into_error)
            }),
        }
    }
}

/// The router itself, with no tower layers, as the innermost service. A
/// miss or a handler error leaves it as a response, so the layers see it.
struct Dispatch(Router);

impl Endpoint for Dispatch {
    fn call(&self, req: ToxiRequest) -> EndpointFuture {
        // outer is None here, so this is the plain lookup
        let (method, uri) = (req.method().clone(), req.uri().clone());
        let answered = move |result: crate::error::Result<crate::types::ToxiResponse>| match result {
            Ok(res) => res,
            Err(e) => {
                crate::server::adapter::log_failure(&method, &uri, &e);
                crate::types::ToxiResponse::from(e)
            }
        };
        match self.0.route(req) {
            super::Routed::Call(call) => Box::pin(async move { Ok(answered(call.await)) }),
            super::Routed::Answer(answer) => {
                Box::pin(std::future::ready(Ok(answered(answer.expect("fresh")))))
            }
        }
    }
}

impl Router {
    /// The tower stack around this router, built on first use.
    pub(super) fn stack(&self, outer: &OuterStack) -> Arc<dyn Endpoint> {
        outer
            .built
            .get_or_init(|| {
                let mut bare = self.clone();
                bare.outer = None;
                let mut endpoint: Arc<dyn Endpoint> = Arc::new(Dispatch(bare));
                // first added ends up outermost, like the route layers
                for layer in outer.layers.iter().rev() {
                    endpoint = layer(endpoint);
                }
                endpoint
            })
            .clone()
    }

    /// Forget the built stack, which holds the router as it was.
    pub(super) fn touched(&mut self) {
        if let Some(outer) = &self.outer {
            self.outer = Some(Arc::new(outer.fresh()));
        }
    }
}
