//! # Toxi Core
//!
//! The HTTP server and the router. Everything else in Toxi is built on this.
//!
//! A prefix-tree router, typed extractors, Toxi's own HTTP/1.1 codec with
//! hyper behind it for HTTP/2 and upgrades, TLS, HTTP/3, streaming response
//! bodies, WebSocket, multipart uploads, a pooled HTTP client, a gRPC client
//! and server, W3C trace propagation and an AWS Lambda runtime. Most of that
//! is behind a feature flag; a default build is the first three.
//!
//! ## The smallest server
//!
//! ```rust,no_run
//! use toxi_core::{Response, Result, Router, Server};
//!
//! async fn hello() -> Result<Response> {
//!     Ok(Response::text("Hello, Toxi!"))
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<()> {
//!     let mut router = Router::new();
//!     router.get("/", hello);
//!     Server::new(router).listen(8080).await
//! }
//! ```
//!
//! [`Server::listen`] takes anything that reads like an address, so `8080`,
//! `"0.0.0.0:8080"`, `"localhost:3000"` and a `SocketAddr` all work. See
//! [`ListenAddr`]. [`Server::run`] takes the address from `toxi.toml` and the
//! environment instead.
//!
//! ## How a request travels
//!
//! A connection is accepted by one of the per-core accept loops in
//! [`server::accept`](server), which share the address through SO_REUSEPORT.
//! With the `h1` feature on, Toxi's own codec reads the head; an HTTP/2
//! preface or anything carrying `Upgrade` is replayed into hyper instead.
//! The request reaches [`Router::handle`], which walks the prefix tree one
//! path segment at a time, stores the captured parameters in the request
//! extensions and calls the handler. The handler's arguments are extractors,
//! each one a [`FromRequest`] implementation that runs in declaration order.
//! What comes back is a [`Response`], framed with a content-length when the
//! body is already bytes and as chunks when it is still being produced.
//!
//! ## Handlers
//!
//! A handler is an async function taking up to twelve extractors and
//! returning either a [`Response`] or a `Result<Response, E>` for any `E`
//! that converts into [`Error`]. Past twelve, bundle some of them into one
//! type that implements [`FromRequest`].
//!
//! ```rust
//! use toxi_core::{Json, Path, Query, Response, Result, Router};
//! use serde::Deserialize;
//!
//! #[derive(Deserialize)]
//! struct Page { limit: u32 }
//!
//! #[derive(Deserialize)]
//! struct NewPost { title: String }
//!
//! async fn show(Path(id): Path<u64>, Query(page): Query<Page>) -> Result<Response> {
//!     Ok(Response::json(serde_json::json!({ "id": id, "limit": page.limit })))
//! }
//!
//! async fn create(Json(post): Json<NewPost>) -> Result<Response> {
//!     Ok(Response::json(serde_json::json!({ "title": post.title })))
//! }
//!
//! let mut router = Router::new();
//! router.get("/posts/:id", show);
//! router.post("/posts", create);
//! ```
//!
//! ## Reading further
//!
//! The crate's own reference lives beside the source, under `docs/`:
//! feature flags, routing and extractors, responses and bodies, the server
//! builder and its operational behaviour, errors, gRPC, the HTTP client,
//! WebSocket, multipart, Lambda, and the deadline and trace a call carries
//! across a hop.

// rustls is not optional here, so the build needs one of its providers.
#[cfg(not(any(feature = "tls-ring", feature = "tls-aws-lc")))]
compile_error!(
    "toxi-core needs a rustls crypto provider: keep default features, or pass \
     --features tls-ring or --features tls-aws-lc"
);

// ── Module declarations ──────────────────────────────────────────────

/// Application boot coordinator and configuration.
///
/// [`Application`] orchestrates the startup sequence: Config → Router → Middleware → Server.
pub mod app;

/// The deadline a call carries across a hop.
///
/// One header, `grpc-timeout`, whatever the protocol under it, so a
/// deadline set at the edge reaches the service three hops in instead of
/// leaving it working on an answer nobody is waiting for.
pub mod deadline;

/// The trace id a request carries across a hop.
///
/// W3C `traceparent`: read it when the caller sent one, mint one when
/// nobody did, and hand the next hop its own span. Propagation only, no
/// collector and no extra dependency.
pub mod trace;

/// Error types and the `Result` alias.
///
/// [`Error`] covers common HTTP error conditions (400, 401, 403, 404, 405, 409, 422, 429, 500, 503)
/// as well as low-level errors from hyper, serde, and I/O.
pub mod error;

/// Request extractors for pulling typed data from incoming requests.
///
/// Built-in extractors: [`Json<T>`](extract::Json), [`Path<T>`](extract::Path),
/// [`Query<T>`](extract::Query), [`State<T>`](extract::State),
/// [`Form<T>`](extract::Form), [`Cookies`](extract::Cookies),
/// [`Body<T>`](extract::Body), [`WebSocketUpgrade`](extract::WebSocketUpgrade).
///
/// Custom extractors implement the [`FromRequest`](extract::FromRequest) trait.
pub mod addr;
pub mod extract;
pub mod json;
pub mod params;

/// Extension trait for `Request` with body-reading helpers.
pub mod request;

/// Response constructors and helpers.
///
/// Provides [`ToxiResponse::json`], [`ToxiResponse::text`], [`ToxiResponse::html`],
/// and convenience functions in the [`helpers`] module.
pub mod response;

/// HTTP router with path parameters, middleware, and CORS support.
///
/// The [`Router`] maps HTTP methods + path patterns to handler endpoints.
/// Supports `:param` segments, `*` wildcards, Tower middleware layers,
/// and CORS preflight handling.
pub mod router;

/// HTTP/1.1 and HTTP/2 server loop and body adapter.
///
/// The [`Server`] binds a TCP listener, adapts incoming hyper requests via
/// [`BodyAdapter`](server::BodyAdapter), and dispatches to the router.
/// Supports HTTP/2 via [`HttpVersion`].
pub mod server;

#[cfg(feature = "grpc")]
pub mod grpc;

/// An HTTP client, behind the `client` feature.
///
/// A pooled, keep-alive client on the same hyper the server runs on, with
/// the same [`Body`](types::Body) on both sides. Deadlines are on by
/// default; retry and the circuit breaker are one line each.
#[cfg(feature = "client")]
pub mod client;

#[cfg(feature = "lambda")]
pub mod serverless;

/// TLS/HTTPS support and `SecureServer`.
///
/// Provides [`TlsConfig`](tls::TlsConfig) for loading certificates and
/// [`SecureServer`](tls::SecureServer) for serving over HTTPS with ALPN negotiation.
pub mod tls;

/// The request, response and body types every handler sees.
///
/// - [`Body`](types::Body), a concrete enum: `Empty`, `Full`, hyper's
///   `Incoming`, or `Boxed` for anything else. The common cases cost no
///   allocation. `BoxBody` and `ToxiBody` are aliases for it.
/// - [`ToxiRequest`], `http::Request<Body>`
/// - [`ToxiResponse`], a newtype over `http::Response<Body>` that adds
///   constructors and derefs to the inner response
pub mod types;

/// API versioning with [`ApiVersion`] and [`VersionedRouter`].
pub mod versioning;

/// Backwards-compatible re-exports for cookies and form data.
pub mod cookie;

/// WebSocket sockets, behind the `ws` feature.
#[cfg(feature = "ws")]
pub mod ws;

/// `multipart/form-data` uploads, behind the `multipart` feature.
#[cfg(feature = "multipart")]
pub mod multipart;

// ── Re-exports ───────────────────────────────────────────────────────

/// Core error and result types.
pub use error::{AnyError, AnyResult, Error, Result};

/// Common request extractors.
pub use extract::{FromRequest, Json, Path, Query, State, Form, Cookies, RawBody, Trace, WebSocketUpgrade, PathParams};
pub use addr::ListenAddr;
pub use json::Value;
pub use params::{ParamValue, Params};

/// Re-exports from the `http` crate.
pub use http::{StatusCode, Method, HeaderMap, HeaderValue};

/// Re-export of `tokio::sync::mpsc` for channel-based communication.
pub use tokio::sync::mpsc;

/// Re-export of `http_body_util::BodyExt` for body-reading utilities.
pub use http_body_util::BodyExt;

/// The application boot coordinator.
pub use app::Application;

/// Router and handler types.
pub use router::{Handler, Router, IntoHandler, handler_fn, CorsConfig};

/// The HTTP server.
pub use server::{Server, HttpVersion};

/// Core request and response types.
pub use types::{Body, BodyClosed, BodyError, BodySender, ToxiRequest, ToxiResponse};

/// Convenience alias: `ToxiResponse` as `Response`.
pub use types::ToxiResponse as Response;

/// Convenience alias: `ToxiRequest` as `Request`.
pub use types::ToxiRequest as Request;

/// API versioning types.
pub use versioning::{ApiVersion, VersionedRouter};

/// Re-export response helpers for convenient access.
///
/// These provide cleaner syntax: `json!({...})`, `text("...")`, `html("...")`
pub use response::helpers::{json, text, html};

#[doc(hidden)]
pub mod __private {
    // macros reach serde_json through here so user crates don't need it
    pub use serde_json;
}

// The README and the pages under docs/ are compiled as doctests, so an
// example that stops matching the code fails the build instead of sitting
// there misleading someone. Each page is gated on the feature its
// examples need, so every combination CI runs compiles the pages it has.
#[cfg(doctest)]
mod prose {
    #[doc = include_str!("../README.md")]
    pub struct Readme;

    #[doc = include_str!("../docs/features.md")]
    pub struct Features;

    #[doc = include_str!("../docs/routing.md")]
    pub struct Routing;

    #[doc = include_str!("../docs/responses.md")]
    pub struct Responses;

    #[doc = include_str!("../docs/errors.md")]
    pub struct Errors;

    #[doc = include_str!("../docs/context.md")]
    pub struct Context;

    #[doc = include_str!("../docs/server.md")]
    pub struct TheServer;

    #[doc = include_str!("../docs/tls.md")]
    pub struct Tls;

    #[cfg(feature = "client")]
    #[doc = include_str!("../docs/client.md")]
    pub struct HttpClient;

    #[cfg(feature = "grpc")]
    #[doc = include_str!("../docs/grpc.md")]
    pub struct Grpc;

    #[cfg(feature = "ws")]
    #[doc = include_str!("../docs/websocket.md")]
    pub struct WebSocket;

    #[cfg(feature = "multipart")]
    #[doc = include_str!("../docs/multipart.md")]
    pub struct Multipart;

    #[cfg(feature = "lambda")]
    #[doc = include_str!("../docs/lambda.md")]
    pub struct Lambda;
}
