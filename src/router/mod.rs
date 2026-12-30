//! The request router.
//!
//! [`Router`] holds a prefix tree over path segments. A request walks one
//! node per segment whatever the size of the table, so dispatch does not
//! get slower as an application grows.
//!
//! ```rust
//! use toxi_core::{Path, Response, Result, Router};
//!
//! async fn index() -> Result<Response> { Ok(Response::text("index")) }
//! async fn show(Path(id): Path<u64>) -> Result<Response> { Ok(Response::text(id.to_string())) }
//! async fn files(Path(rest): Path<String>) -> Result<Response> { Ok(Response::text(rest)) }
//!
//! let mut router = Router::new();
//! router.get("/posts", index);
//! router.get("/posts/:id", show);
//! router.get("/static/*path", files);
//! ```
//!
//! `get`, `post`, `put`, `delete` and `patch` are the registration methods.
//! There is no `head`: a `HEAD` is served by the `GET` handler for the same
//! path, and the codec sends the head without the body.
//!
//! ## What wins
//!
//! A literal segment beats a `:param`, and a `:param` beats a `*` catch-all,
//! whatever order they were registered in, with backtracking when the more
//! specific branch turns out to be a dead end. So `/users/me` is reachable
//! even when `/users/:id` was registered first. A `:param` matches exactly
//! one non-empty segment; a `*` has to be the last segment and takes the
//! whole remainder, slashes included. Registering the same method and path
//! twice keeps the last one.
//!
//! A malformed pattern panics at registration: a `*` that is not last, or a
//! `:` with no name. That is startup, not a request.
//!
//! ## Misses
//!
//! A path that exists under another method is a
//! [`MethodNotAllowed`](crate::Error::MethodNotAllowed) naming the methods
//! that would have worked, with `HEAD` listed whenever `GET` is. An
//! `OPTIONS` with no handler of its own is a CORS preflight and gets a bare
//! 204, with the headers added by the server from its
//! [`CorsConfig`]. Anything else is a
//! [`NotFound`](crate::Error::NotFound).
//!
//! ## State and middleware
//!
//! [`Router::with_state`] stores a value that the
//! [`State<T>`](crate::State) extractor reads back. It is fixed before the
//! first request and read without a lock, and a router that was never given
//! any skips the per-request insert entirely.
//!
//! ```rust
//! use toxi_core::{Response, Result, Router, State};
//!
//! #[derive(Clone)]
//! struct Pool(u32);
//!
//! async fn show(State(pool): State<Pool>) -> Result<Response> {
//!     Ok(Response::text(pool.0.to_string()))
//! }
//!
//! let mut router = Router::new();
//! router.with_state(Pool(7));
//! router.get("/", show);
//! ```
//!
//! [`Router::layer`] takes any tower or tower-http layer and wraps the
//! whole router in it: every route, whenever it was registered, and the
//! misses too. A layer whose service is an
//! [`Endpoint`](crate::router::Endpoint) instead wraps each route
//! registered after it. A router is also a `tower::Service` from
//! `http::Request<B>` to `http::Response<Body>`, so `ServiceBuilder` takes
//! it as it is. See [`service`](crate::service).

use std::sync::Arc;
use std::task::{Context, Poll};

use hyper::Method;
use tower_service::Service;

use crate::error::{Error, Result};
use crate::extract::PathParams;
use crate::types::{ToxiRequest, ToxiResponse};

mod cors;
mod future;
#[cfg(feature = "openapi")]
pub mod describe;
mod handler;
mod layer;
mod tree;

pub use cors::CorsConfig;
pub use future::RouterFuture;
pub use handler::{handler_fn, Endpoint, EndpointFuture, EndpointService, Handler, IntoHandler, IntoHandlerResult};
pub use layer::{EachRoute, RouterLayer, WholeRouter};
pub(crate) use handler::HandlerService;

use future::Routed;
use tree::{Lookup, Tree};

/// The central request router.
///
/// Holds a prefix tree of registered routes, router-wide middleware, shared
/// state, and an optional CORS configuration. Implements `tower::Service`, so
/// it plugs into hyper directly or sits under tower middleware.
/// A router-level middleware: wraps one endpoint in another.
type Middleware = Arc<dyn Fn(Arc<dyn Endpoint>) -> Arc<dyn Endpoint> + Send + Sync>;

#[derive(Clone)]
pub struct Router {
    // Shared by clone so that per-request `Service::call` clones cost one
    // atomic increment instead of reallocating the route table. Mutation
    // goes through `Arc::make_mut`, which clones only when shared.
    routes: Arc<Tree>,
    // None until with_state is called, so a router with no shared state skips
    // an extensions insert per request. Immutable once built: state used to
    // sit behind an RwLock and every request took a read lock on the same
    // cache line, which is fine on four cores and stops scaling on sixty.
    extensions: Option<Arc<http::Extensions>>,
    // Cloned once per request by `Service::call`, because hyper's Service
    // takes `&self` while tower's takes `&mut self`, so the future has to
    // own what it reads. Behind an Arc that clone is an atomic increment;
    // as a bare Vec it was a heap allocation per request.
    middleware: Arc<Vec<Middleware>>,
    // tower layers around the whole router. None, the common case, costs
    // nothing to clone.
    outer: Option<Arc<layer::OuterStack>>,
    #[cfg(feature = "openapi")]
    described: Arc<Vec<describe::RouteInfo>>,
}

impl Router {
    /// Create an empty router with no routes and no middleware.
    ///
    /// CORS is configured on the server, with
    /// [`Server::with_cors`](crate::server::Server::with_cors) or
    /// [`SecureServer::with_cors`](crate::tls::SecureServer::with_cors), so
    /// that it reaches error responses as well as handler responses.
    pub fn new() -> Self {
        Self {
            routes: Arc::new(Tree::new()),
            extensions: None,
            middleware: Arc::new(Vec::new()),
            outer: None,
            #[cfg(feature = "openapi")]
            described: Arc::new(Vec::new()),
        }
    }

    /// Every route registered so far, in order, behind `openapi`.
    ///
    /// See [`describe`] for what is in each one.
    #[cfg(feature = "openapi")]
    pub fn route_info(&self) -> &[describe::RouteInfo] {
        &self.described
    }

    /// Add a shared state to the router that will be available in all handlers
    pub fn with_state<T: Clone + Send + Sync + 'static>(&mut self, state: T) {
        let store = self
            .extensions
            .get_or_insert_with(|| Arc::new(http::Extensions::new()));
        Arc::make_mut(store).insert(state);
        self.touched();
    }

    /// Register a handler for `GET` requests at the given path.
    pub fn get<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + 'static,
    {
        self.add_route(Method::GET, path, handler);
    }
    
    /// Register a handler for `POST` requests at the given path.
    pub fn post<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + 'static,
    {
        self.add_route(Method::POST, path, handler);
    }

    /// Register a handler for `PUT` requests at the given path.
    pub fn put<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + 'static,
    {
        self.add_route(Method::PUT, path, handler);
    }

    /// Register a handler for `DELETE` requests at the given path.
    pub fn delete<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + 'static,
    {
        self.add_route(Method::DELETE, path, handler);
    }

    /// Register a handler for `PATCH` requests at the given path.
    pub fn patch<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + 'static,
    {
        self.add_route(Method::PATCH, path, handler);
    }

    /// Wrap the router in a layer.
    ///
    /// Any tower or tower-http layer works, and wraps the whole router:
    /// every route whenever it was registered, and the misses (404, 405,
    /// a CORS preflight) too. The first layer added is the outermost.
    ///
    /// ```rust,ignore
    /// use std::time::Duration;
    /// use tower_http::{compression::CompressionLayer, cors::CorsLayer, timeout::TimeoutLayer};
    ///
    /// let mut router = Router::new()
    ///     .layer(CorsLayer::permissive())
    ///     .layer(CompressionLayer::new())
    ///     .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, Duration::from_secs(10)));
    /// router.get("/", hello);
    /// Server::new(router).listen(8080).await
    /// ```
    ///
    /// (`ignore` only because tower-http is not a dependency of this
    /// crate; `tests/tower_http.rs` runs the same thing.)
    ///
    /// The layers see a miss or a handler error as the response it
    /// becomes, so CORS headers and compression reach a 404 too, and
    /// [`handle`](Self::handle) on a layered router answers it as `Ok`.
    ///
    /// A layer whose service implements [`Endpoint`] is the other kind:
    /// it wraps each route registered after it and nothing else. Tower
    /// layers always sit outside those.
    ///
    /// An error a layer returns, a timeout from `tower::timeout` say,
    /// becomes a response with the status it means; see
    /// [`service::into_error`](crate::service::into_error).
    pub fn layer<L, M>(mut self, layer: L) -> Self
    where
        L: RouterLayer<M>,
    {
        layer.add_to(&mut self);
        self.touched();
        self
    }

    /// Alias for `.layer()`.
    pub fn with_layer<L, M>(self, layer: L) -> Self
    where
        L: RouterLayer<M>,
    {
        self.layer(layer)
    }

    /// Internal: wrap the handler, apply router-level middleware, and register
    /// the result in the route tree.
    fn add_route<H, Args>(&mut self, method: Method, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + 'static,
    {
        let mut endpoint: Arc<dyn Endpoint> = Arc::new(HandlerService::new(handler));

        // Apply router-level middleware in reverse order (so the first added is the outermost)
        for mw in self.middleware.iter().rev() {
            endpoint = mw(endpoint);
        }

        #[cfg(feature = "openapi")]
        self.describe_route::<H, Args>(&method, path);

        Arc::make_mut(&mut self.routes).insert(method, path, endpoint);
        self.touched();
    }

    #[cfg(feature = "openapi")]
    fn describe_route<H, Args>(&mut self, method: &Method, path: &str)
    where
        H: Handler<Args>,
        Args: Send + 'static,
    {
        let info = describe::RouteInfo {
            method: method.clone(),
            path: path.to_string(),
            handler: std::any::TypeId::of::<H>(),
            handler_name: std::any::type_name::<H>(),
            inputs: H::inputs(),
            output: H::output(),
        };
        let list = Arc::make_mut(&mut self.described);
        // same method and path twice keeps the last, like the tree does
        list.retain(|r| !(r.method == *method && r.path == path));
        list.push(info);
    }

    /// Match the incoming request against the registered routes and dispatch
    /// to the corresponding handler.
    ///
    /// Produces `405 Method Not Allowed` when the path is routable under some
    /// other method, a bare `204` for an unhandled CORS preflight, and
    /// `404 Not Found` otherwise.
    pub async fn handle(&self, req: ToxiRequest) -> Result<ToxiResponse> {
        match &self.outer {
            None => self.dispatch(req).await,
            Some(outer) => self.stack(outer).call(req).await,
        }
    }

    /// [`handle`](Self::handle), with a failure turned into its response
    /// and logged. This is what a layer around the router sees, so a 404
    /// or a handler error gets its CORS headers, its compression, its
    /// trace span like any other response.
    pub(crate) async fn answer(&self, req: ToxiRequest) -> ToxiResponse {
        let method = req.method().clone();
        let uri = req.uri().clone();
        match self.handle(req).await {
            Ok(res) => res,
            Err(e) => {
                crate::server::adapter::log_failure(&method, &uri, &e);
                ToxiResponse::from(e)
            }
        }
    }

    /// The route lookup and the handler, with no tower layers.
    async fn dispatch(&self, req: ToxiRequest) -> Result<ToxiResponse> {
        match self.route(req) {
            Routed::Call(future) => future.await,
            Routed::Answer(answer) => answer.expect("fresh"),
        }
    }

    /// Find the handler and hand it the request, without awaiting it.
    fn route(&self, mut req: ToxiRequest) -> Routed {
        let method = req.method().clone();

        // The lookup borrows the route tree, not the request, so the borrow of
        // the URI path ends here and the request can be mutated below without
        // copying the path first.
        let outcome = match self.routes.lookup(&method, req.uri().path()) {
            Lookup::Found(hit) => Ok((hit.handler.clone(), hit.params)),
            Lookup::MethodNotAllowed(allowed) => Err(Some(allowed)),
            Lookup::NotFound => Err(None),
        };

        let (handler, params) = match outcome {
            Ok(found) => found,
            Err(allowed) => return Routed::Answer(Some(self.miss(&method, req.uri().path(), allowed))),
        };

        if !params.is_empty() {
            req.extensions_mut().insert(PathParams(params));
        }
        // Only routers that were given state need to carry it.
        if let Some(store) = &self.extensions {
            req.extensions_mut().insert(store.clone());
        }
        Routed::Call(handler.call(req))
    }

    /// Turn a failed match into a response.
    fn miss(
        &self,
        method: &Method,
        path: &str,
        allowed: Option<Vec<Method>>,
    ) -> Result<ToxiResponse> {
        // An OPTIONS request with no handler of its own is a CORS preflight.
        // The headers themselves are added by BodyAdapter at the server level.
        if *method == Method::OPTIONS {
            return Ok(ToxiResponse::new(
                http::Response::builder()
                    .status(http::StatusCode::NO_CONTENT)
                    .body(crate::types::BoxBody::default())
                    .expect("a 204 with an empty body is always valid"),
            ));
        }

        if let Some(allowed) = allowed {
            let names: Vec<&str> = allowed.iter().map(Method::as_str).collect();
            return Err(Error::MethodNotAllowed(format!(
                "{} {} (allowed: {})",
                method,
                path,
                names.join(", ")
            )));
        }

        Err(Error::NotFound("Route not found".to_string()))
    }
}

/// A router is a `tower::Service` from `http::Request<B>`, for any body
/// of bytes, to `http::Response<Body>`: the shape tower-http layers wrap.
/// A request that already carries a [`Body`](crate::Body) is not rebuilt.
impl<B> Service<http::Request<B>> for Router
where
    B: http_body::Body<Data = bytes::Bytes> + Send + 'static,
    B::Error: Into<crate::service::BoxError>,
{
    type Response = http::Response<crate::types::Body>;
    type Error = Error;
    type Future = RouterFuture;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let req = crate::service::into_toxi_request(req);
        // no clone of the router and no box of our own: the handler's
        // future is the whole of it
        RouterFuture(match &self.outer {
            None => self.route(req),
            Some(outer) => Routed::Call(self.stack(outer).call(req)),
        })
    }
}

impl Default for Router {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;
