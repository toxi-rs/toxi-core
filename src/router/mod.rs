//! The request router.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use hyper::Method;
use tower_service::Service;

use crate::error::{Error, Result};
use crate::extract::PathParams;
use crate::types::{ToxiRequest, ToxiResponse};

mod cors;
mod handler;
mod tree;

pub use cors::CorsConfig;
pub use handler::{handler_fn, Endpoint, EndpointService, Handler, IntoHandler, IntoHandlerResult};
pub(crate) use handler::HandlerService;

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
    // Both are cloned once per request by `Service::call`, because hyper's
    // Service takes `&self` while tower's takes `&mut self`, so the future has
    // to own what it reads. Behind an Arc that clone is an atomic increment;
    // as a bare Vec it was a heap allocation per request, and CorsConfig
    // carries four Vec<String> that were deep-copied with it.
    middleware: Arc<Vec<Middleware>>,
    cors_config: Option<Arc<CorsConfig>>,
}

impl Router {
    /// Create an empty router with no routes, middleware, or CORS configuration.
    pub fn new() -> Self {
        Self {
            routes: Arc::new(Tree::new()),
            extensions: None,
            middleware: Arc::new(Vec::new()),
            cors_config: None,
        }
    }

    /// Add a shared state to the router that will be available in all handlers
    pub fn with_state<T: Clone + Send + Sync + 'static>(&mut self, state: T) {
        let store = self
            .extensions
            .get_or_insert_with(|| Arc::new(http::Extensions::new()));
        Arc::make_mut(store).insert(state);
    }

    /// Register a handler for `GET` requests at the given path.
    pub fn get<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + Sync + 'static,
    {
        self.add_route(Method::GET, path, handler);
    }
    
    /// Register a handler for `POST` requests at the given path.
    pub fn post<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + Sync + 'static,
    {
        self.add_route(Method::POST, path, handler);
    }

    /// Register a handler for `PUT` requests at the given path.
    pub fn put<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + Sync + 'static,
    {
        self.add_route(Method::PUT, path, handler);
    }

    /// Register a handler for `DELETE` requests at the given path.
    pub fn delete<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + Sync + 'static,
    {
        self.add_route(Method::DELETE, path, handler);
    }

    /// Register a handler for `PATCH` requests at the given path.
    pub fn patch<H, Args>(&mut self, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + Sync + 'static,
    {
        self.add_route(Method::PATCH, path, handler);
    }

    /// Add a middleware layer to all routes in the router.
    ///
    /// The layer must implement `tower::Layer<EndpointService>` and return a new `Endpoint`.
    ///
    /// # Limitations
    ///
    /// Body-type-changing middleware (like `CorsLayer` and `CompressionLayer` from tower-http)
    /// **cannot** be used with this method. These middleware change the HTTP response body type,
    /// which is incompatible with the `Endpoint` trait that expects `ToxiResponse`.
    ///
    /// For such middleware, use `ServiceBuilder` instead:
    /// ```rust,ignore
    /// let service = ServiceBuilder::new()
    ///     .layer(CorsLayer::permissive())
    ///     .layer(CompressionLayer::new())
    ///     .service(router);
    /// ```
    pub fn layer<L>(mut self, layer: L) -> Self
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

    /// Alias for `.layer()`.
    pub fn with_layer<L>(self, layer: L) -> Self
    where
        L: tower::Layer<EndpointService> + Send + Sync + 'static,
        L::Service: Endpoint,
    {
        self.layer(layer)
    }

    /// Configure CORS for this router.
    ///
    /// This adds CORS headers to all responses, including preflight OPTIONS requests.
    /// This is a framework-level CORS implementation that doesn't require tower-http.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use toxi::prelude::*;
    ///
    /// let router = Router::new()
    ///     .with_cors(CorsConfig {
    ///         allowed_origins: vec!["http://localhost:3000".to_string()],
    ///         allowed_methods: vec!["GET".to_string(), "POST".to_string()],
    ///         allowed_headers: vec!["Content-Type".to_string(), "Authorization".to_string()],
    ///         allow_credentials: true,
    ///         max_age: 3600,
    ///     });
    /// ```
    ///
    /// For development, you can use the permissive config:
    ///
    /// ```rust,ignore
    /// let router = Router::new()
    ///     .with_cors(CorsConfig::permissive());
    /// ```
    pub fn with_cors(mut self, config: CorsConfig) -> Self {
        self.cors_config = Some(Arc::new(config));
        self
    }

    /// Internal: wrap the handler, apply router-level middleware, and register
    /// the result in the route tree.
    fn add_route<H, Args>(&mut self, method: Method, path: &str, handler: H)
    where
        H: Handler<Args>,
        Args: Send + Sync + 'static,
    {
        let mut endpoint: Arc<dyn Endpoint> = Arc::new(HandlerService::new(handler));

        // Apply router-level middleware in reverse order (so the first added is the outermost)
        for mw in self.middleware.iter().rev() {
            endpoint = mw(endpoint);
        }

        Arc::make_mut(&mut self.routes).insert(method, path, endpoint);
    }

    /// Match the incoming request against the registered routes and dispatch
    /// to the corresponding handler.
    ///
    /// Produces `405 Method Not Allowed` when the path is routable under some
    /// other method, a bare `204` for an unhandled CORS preflight, and
    /// `404 Not Found` otherwise.
    pub async fn handle(&self, mut req: ToxiRequest) -> Result<ToxiResponse> {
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
            Err(allowed) => return self.miss(&method, req.uri().path(), allowed),
        };

        if !params.is_empty() {
            req.extensions_mut().insert(PathParams(params));
        }
        // Only routers that were given state need to carry it.
        if let Some(store) = &self.extensions {
            req.extensions_mut().insert(store.clone());
        }
        handler.call(req).await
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

impl Service<ToxiRequest> for Router {
    type Response = ToxiResponse;
    type Error = Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: ToxiRequest) -> Self::Future {
        let router = self.clone();
        Box::pin(async move {
            router.handle(req).await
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
