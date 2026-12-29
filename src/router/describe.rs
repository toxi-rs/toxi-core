//! What the router remembers about each route, behind the `openapi`
//! feature.
//!
//! A documentation generator such as `toxi-openapi` reads this to list the
//! routes without being told them again. The router only knows the shape of
//! a handler here, not the types inside its extractors: that a handler reads
//! a JSON body, say, but not what is in it.
//!
//! ```rust
//! use toxi_core::router::describe::Input;
//! use toxi_core::{Json, Path, Response, Router};
//!
//! async fn rename(Path(_id): Path<u64>, Json(_name): Json<String>) -> Response {
//!     Response::text("ok")
//! }
//!
//! let mut router = Router::new();
//! router.put("/boards/:id", rename);
//!
//! let route = &router.route_info()[0];
//! assert_eq!(route.path, "/boards/:id");
//! assert_eq!(route.inputs, [Input::Path, Input::Json]);
//! ```

use std::any::TypeId;

use hyper::Method;

/// One argument of a handler, as far as the router can tell.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Input {
    /// `Path<T>`.
    Path,
    /// `Query<T>`.
    Query,
    /// `Json<T>`: a JSON body.
    Json,
    /// `Form<T>`: a urlencoded body.
    Form,
    /// `RawBody<String>`.
    Text,
    /// `RawBody<Bytes>` or `RawBody<Vec<u8>>`.
    Bytes,
    /// `Multipart`.
    Multipart,
    /// `WebSocketUpgrade`.
    WebSocket,
    /// The whole `Request`.
    Request,
    /// Reads nothing a client sends on purpose: `State`, `Cookies`, `Trace`.
    None,
    /// An extractor this crate does not know.
    Other,
}

/// What a handler returns, as far as the router can tell.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Output {
    /// `Json<T>`, bare or in a `Result`.
    Json,
    /// A `Response`, or anything else.
    Response,
}

/// One registered route.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct RouteInfo {
    /// The method it was registered under.
    pub method: Method,
    /// The pattern as written, `/users/:id`.
    pub path: String,
    /// The handler's type. Unique per function item.
    pub handler: TypeId,
    /// The handler's type name, `my_app::users::show` for a function.
    pub handler_name: &'static str,
    /// Its arguments, in order.
    pub inputs: Vec<Input>,
    /// Its return type.
    pub output: Output,
}
