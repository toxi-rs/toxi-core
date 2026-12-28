//! The typed arguments a handler takes.
//!
//! Each one implements [`FromRequest`] and runs in the order it is declared,
//! so an extractor that reads the body has to be the only one that does. The
//! built-in set:
//!
//! | Extractor | Reads | Fails with |
//! | --- | --- | --- |
//! | [`Path<T>`](Path) | the segments the route captured | 400 |
//! | [`Query<T>`](Query) | the query string, through `serde_urlencoded` | 400 |
//! | [`Json<T>`](Json) | the body as JSON | 400, or 413 past the body limit |
//! | [`Form<T>`](Form) | the body as `application/x-www-form-urlencoded` | 400 |
//! | [`RawBody<T>`](RawBody) | the body as `String`, `Bytes` or `Vec<u8>` | 400 or 413 |
//! | [`Cookies`] | the `Cookie` header | never |
//! | [`State<T>`](State) | whatever `Router::with_state` was given | 500 |
//! | [`Trace`] | the W3C `traceparent`, minting one when absent | never |
//! | [`WebSocketUpgrade`] | the upgrade handshake, behind `ws` | 400 |
//!
//! `Path<T>` deserializes from the captured segments as strings, so
//! `Path<String>` on `/docs/:version` hands back `"3.2"` rather than a
//! number, and a single scalar works on a single-parameter route:
//!
//! ```rust
//! use toxi_core::{Path, Response, Result, Router};
//!
//! async fn show(Path(id): Path<i64>) -> Result<Response> {
//!     Ok(Response::text(id.to_string()))
//! }
//!
//! let mut router = Router::new();
//! router.get("/boards/:id", show);
//! ```
//!
//! `RawBody<Bytes>` hands the body over without copying it. `RawBody<Vec<u8>>`
//! copies.
//!
//! ## Writing one
//!
//! ```rust
//! use toxi_core::{Error, FromRequest, Request, Result};
//!
//! struct ApiKey(String);
//!
//! impl FromRequest for ApiKey {
//!     async fn from_request(req: &mut Request) -> Result<Self> {
//!         req.headers()
//!             .get("x-api-key")
//!             .and_then(|v| v.to_str().ok())
//!             .map(|v| ApiKey(v.to_string()))
//!             .ok_or_else(|| Error::Unauthorized("no api key".into()))
//!     }
//! }
//! ```

use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse as Response};
use serde::de::DeserializeOwned;

/// Extract typed path parameters from the request
///
/// # Example
/// ```rust
/// use serde::Deserialize;
/// use toxi_core::{json, Path, Response, Result};
///
/// #[derive(Deserialize)]
/// struct UserPath {
///     id: u64,
/// }
///
/// async fn get_user(Path(params): Path<UserPath>) -> Result<Response> {
///     Ok(Response::json(json!({ "id": params.id })))
/// }
/// ```
pub struct Path<T>(pub T);

/// Extract typed query parameters from the request
///
/// # Example
/// ```rust
/// use serde::Deserialize;
/// use toxi_core::{json, Query, Response, Result};
///
/// #[derive(Deserialize)]
/// struct Pagination {
///     page: u32,
///     limit: u32,
/// }
///
/// async fn list_users(Query(params): Query<Pagination>) -> Result<Response> {
///     Ok(Response::json(json!({ "page": params.page, "limit": params.limit })))
/// }
/// ```
pub struct Query<T>(pub T);

/// Extract and deserialize JSON request body
///
/// # Example
/// ```rust
/// use serde::Deserialize;
/// use toxi_core::{json, Json, Response, Result};
///
/// #[derive(Deserialize)]
/// struct CreateUser {
///     name: String,
///     email: String,
/// }
///
/// async fn create_user(Json(data): Json<CreateUser>) -> Result<Response> {
///     Ok(Response::json(json!({ "name": data.name, "email": data.email })))
/// }
/// ```
pub struct Json<T>(pub T);

/// Extractor trait - allows types to be extracted from requests.
///
/// Types implementing this trait can be used as arguments in handler functions.
///
/// # Example
///
/// ```rust
/// use toxi_core::{Error, FromRequest, Request, Response, Result};
///
/// struct MyExtractor(String);
///
/// impl FromRequest for MyExtractor {
///     async fn from_request(req: &mut Request) -> Result<Self> {
///         let header = req.headers()
///             .get("X-Custom-Header")
///             .and_then(|h| h.to_str().ok())
///             .ok_or_else(|| Error::BadRequest("Missing X-Custom-Header".to_string()))?;
///
///         Ok(MyExtractor(header.to_string()))
///     }
/// }
///
/// async fn handler(MyExtractor(val): MyExtractor) -> Result<Response> {
///     Ok(Response::text(format!("Received: {}", val)))
/// }
/// ```
pub trait FromRequest: Sized {
    /// Perform the extraction from the request.
    fn from_request(req: &mut ToxiRequest) -> impl std::future::Future<Output = Result<Self>> + Send;
}

impl<T: DeserializeOwned + Send> FromRequest for Path<T> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        // Path params are stored in request extensions after routing.
        // Deserialize borrows the stored value instead of cloning the
        // whole map first; `serde_json::Value` deserializes from a
        // reference with identical semantics to `from_value`.
        req.extensions()
            .get::<PathParams>()
            .ok_or_else(|| Error::BadRequest("No path parameters found".to_string()))
            .and_then(|params| {
                T::deserialize(&params.0)
                    .map(Path)
                    .map_err(|e| Error::BadRequest(format!("Invalid path parameters: {}", e)))
            })
    }
}

impl<T: DeserializeOwned + Send> FromRequest for Query<T> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        let query = req.uri().query().unwrap_or("");
        serde_urlencoded::from_str(query)
            .map(Query)
            .map_err(|e| Error::BadRequest(format!("Invalid query parameters: {}", e)))
    }
}

/// How much request body the server will read, put here by the server.
/// Absent means no limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodyLimit(pub usize);

/// How long a request body may go without delivering a byte, put here by
/// the server. Absent means no idle limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodyIdle(pub std::time::Duration);

/// Read the whole body, refusing anything over the configured limit.
///
/// Counts as it streams rather than collecting first, so a chunked body that
/// never declares a length is held to the same limit as one that does. An
/// upload that stops arriving is cut off after the configured idle window;
/// one that keeps arriving is never cut off, however long it takes.
pub(crate) async fn read_body(req: &mut ToxiRequest) -> Result<bytes::Bytes> {
    use http_body_util::BodyExt;

    let limit = req.extensions().get::<BodyLimit>().map(|l| l.0);
    let idle = req.extensions().get::<BodyIdle>().map(|i| i.0);

    // A declared length over the limit is refused before a byte is read.
    if let Some(max) = limit {
        let declared = req
            .headers()
            .get(http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok());
        if let Some(len) = declared {
            if len > max {
                return Err(Error::PayloadTooLarge(format!(
                    "body declares {len} bytes, limit is {max}"
                )));
            }
        }
    }

    // A body that arrives in one frame is handed straight back. The HTTP/1.1
    // codec always produces one, so this is the difference between copying
    // every request body once and not copying it at all.
    let mut single: Option<bytes::Bytes> = None;
    let mut collected: Option<bytes::BytesMut> = None;
    let mut seen = 0usize;
    let body = req.body_mut();
    loop {
        let next = match idle {
            Some(window) => match tokio::time::timeout(window, body.frame()).await {
                Ok(next) => next,
                Err(_) => {
                    return Err(Error::BadRequest(format!(
                        "request body stalled for more than {window:?}"
                    )))
                }
            },
            None => body.frame().await,
        };
        let Some(frame) = next else { break };
        let frame = frame
            .map_err(|e| Error::InternalServerError(format!("Failed to read body: {e}")))?;
        let Some(chunk) = frame.data_ref() else {
            continue; // trailers
        };
        if let Some(max) = limit {
            if seen + chunk.len() > max {
                return Err(Error::PayloadTooLarge(format!(
                    "body is larger than the {max} byte limit"
                )));
            }
        }
        seen += chunk.len();

        if let Some(buf) = collected.as_mut() {
            buf.extend_from_slice(chunk);
        } else if let Some(first) = single.take() {
            let mut buf = bytes::BytesMut::with_capacity(first.len() + chunk.len());
            buf.extend_from_slice(&first);
            buf.extend_from_slice(chunk);
            collected = Some(buf);
        } else {
            // Bytes is refcounted; this is a pointer, not the body.
            single = Some(chunk.clone());
        }
    }

    Ok(match (collected, single) {
        (Some(buf), _) => buf.freeze(),
        (None, Some(one)) => one,
        (None, None) => bytes::Bytes::new(),
    })
}

impl<T: DeserializeOwned + Send> FromRequest for Json<T> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        // `from_slice` parses from a contiguous buffer in a single pass,
        // whereas `from_reader` pulls byte by byte and measured two orders
        // of magnitude slower on a 10 KB payload.
        let bytes = read_body(req).await?;

        serde_json::from_slice(&bytes)
            .map(Json)
            .map_err(|e| Error::BadRequest(format!("Invalid JSON: {}", e)))
    }
}

/// Storage for path parameters extracted during routing.
///
/// Populated by the router when a route with dynamic segments (e.g. `/users/:id`)
/// is matched. The [`Path`] extractor reads these parameters from request extensions.
#[derive(Clone)]
pub struct PathParams(pub crate::params::Params);

// Helper to serialize responses as JSON
impl<T: serde::Serialize> Json<T> {
    /// Convert the JSON extractor value into an HTTP response body.
    ///
    /// Serializes the wrapped value to a JSON byte buffer that can be
    /// used directly as a hyper body.
    pub fn into_response(self) -> Result<http_body_util::Full<bytes::Bytes>> {
        let body = serde_json::to_vec(&self.0)
            .map_err(|e| Error::InternalServerError(format!("Failed to serialize JSON: {}", e)))?;
        Ok(http_body_util::Full::new(bytes::Bytes::from(body)))
    }
}

/// Extract application state from request extensions
///
/// # Example
/// ```rust
/// use std::sync::Arc;
/// use toxi_core::{Response, Result, State};
///
/// #[derive(Clone)]
/// struct AppState { name: String }
///
/// async fn handler(State(state): State<Arc<AppState>>) -> Result<Response> {
///     Ok(Response::text(state.name.clone()))
/// }
/// ```
pub struct State<T>(pub T);

impl<T: Clone + Send + Sync + 'static> FromRequest for State<T> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        // 1. Check direct request extensions
        if let Some(state) = req.extensions().get::<T>() {
            return Ok(State(state.clone()));
        }

        // 2. Router state. No lock: it is fixed before the first request.
        if let Some(router_exts) = req.extensions().get::<std::sync::Arc<http::Extensions>>() {
            if let Some(state) = router_exts.get::<T>() {
                return Ok(State(state.clone()));
            }
        }

        Err(Error::InternalServerError(format!(
            "Application state of type {} not found in request or router extensions",
            std::any::type_name::<T>()
        )))
    }
}

/// Extract form data from the request body
///
/// # Example
/// ```rust
/// use serde::Deserialize;
/// use toxi_core::{Form, Response, Result};
///
/// #[derive(Deserialize)]
/// struct LoginForm {
///     username: String,
///     password: String,
/// }
///
/// async fn login(Form(data): Form<LoginForm>) -> Result<Response> {
///     let _ = data.password;
///     Ok(Response::text(data.username))
/// }
/// ```
pub struct Form<T>(pub T);

impl<T: DeserializeOwned + Send> FromRequest for Form<T> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        
        // Check content type
        let content_type = req.headers()
            .get("content-type")
            .and_then(|ct| ct.to_str().ok())
            .unwrap_or("");
            
        if !content_type.starts_with("application/x-www-form-urlencoded") {
            return Err(Error::BadRequest(
                "Expected application/x-www-form-urlencoded content type".to_string()
            ));
        }
        
        let bytes = read_body(req).await?;

        let body_str = std::str::from_utf8(&bytes)
            .map_err(|e| Error::BadRequest(format!("Invalid UTF-8 in form data: {}", e)))?;
        
        serde_urlencoded::from_str(body_str)
            .map(Form)
            .map_err(|e| Error::BadRequest(format!("Invalid form data: {}", e)))
    }
}

/// Extract cookies from the request
///
/// # Example
/// ```rust
/// use toxi_core::{Cookies, Response, Result};
///
/// async fn handler(cookies: Cookies) -> Result<Response> {
///     if let Some(token) = cookies.get("auth_token") {
///         return Ok(Response::text(token.to_string()));
///     }
///     Ok(Response::text("OK"))
/// }
/// ```
pub struct Cookies {
    cookies: std::collections::HashMap<String, String>,
}

impl Cookies {
    /// Get a cookie value by name.
    pub fn get(&self, name: &str) -> Option<&String> {
        self.cookies.get(name)
    }
    
    /// Check whether a cookie with the given name exists.
    pub fn contains_key(&self, name: &str) -> bool {
        self.cookies.contains_key(name)
    }
    
    /// Iterate over all cookie name-value pairs.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.cookies.iter()
    }
}

impl FromRequest for Cookies {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        // Pre-size the map from the separator count so cookie-heavy
        // requests do not rehash while inserting.
        if let Some(cookie_header) = req.headers().get(http::header::COOKIE) {
            if let Ok(cookie_str) = cookie_header.to_str() {
                let count = cookie_str.bytes().filter(|&b| b == b';').count() + 1;
                let mut cookies_map = std::collections::HashMap::with_capacity(count);
                for cookie_pair in cookie_str.split(';') {
                    let trimmed = cookie_pair.trim();
                    if let Some((name, value)) = trimmed.split_once('=') {
                        cookies_map.insert(name.trim().to_string(), value.trim().to_string());
                    }
                }
                return Ok(Cookies { cookies: cookies_map });
            }
        }

        Ok(Cookies { cookies: std::collections::HashMap::new() })
    }
}

/// Extract raw request body as string
///
/// # Example
/// ```rust
/// use toxi_core::{RawBody, Response, Result};
///
/// async fn webhook_handler(RawBody(raw): RawBody<String>) -> Result<Response> {
///     let _ = raw.len();
///     Ok(Response::text("Received"))
/// }
/// ```
pub struct RawBody<T>(pub T);

impl FromRequest for RawBody<String> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        let bytes = read_body(req).await?;

        let body_str = std::str::from_utf8(&bytes)
            .map_err(|e| Error::InternalServerError(format!("Invalid UTF-8 in body: {}", e)))?
            .to_string();
        
        Ok(RawBody(body_str))
    }
}

/// Extract raw request body as `Vec<u8>`
impl FromRequest for RawBody<bytes::Bytes> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        Ok(RawBody(read_body(req).await?))
    }
}

/// Copies the body. `RawBody<Bytes>` hands it back without copying.
impl FromRequest for RawBody<Vec<u8>> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        let bytes = read_body(req).await?;

        Ok(RawBody(bytes.to_vec()))
    }
}

/// Extractor for WebSocket upgrade requests
///
/// # Example
/// ```rust
/// use toxi_core::{Response, Result, WebSocketUpgrade};
///
/// async fn ws_handler(ws: WebSocketUpgrade) -> Result<Response> {
///     Ok(ws.on_upgrade(|_socket, _extensions| async move {
///         // talk to the client here
///     }))
/// }
/// ```
pub struct WebSocketUpgrade {
    pub key: String,
    pub on_upgrade: Option<hyper::upgrade::OnUpgrade>,
    pub extensions: http::Extensions,
}

impl WebSocketUpgrade {
    /// Create the required 101 Switching Protocols response for the upgrade
    pub fn response(&self) -> Response {
        use sha1::{Sha1, Digest};
        use base64::{Engine as _, engine::general_purpose};
        
        let mut hasher = Sha1::new();
        hasher.update(self.key.as_bytes());
        hasher.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
        let accept = general_purpose::STANDARD.encode(hasher.finalize());

        let res = http::Response::builder()
            .status(http::StatusCode::SWITCHING_PROTOCOLS)
            .header(http::header::UPGRADE, "websocket")
            .header(http::header::CONNECTION, "upgrade")
            .header(http::header::SEC_WEBSOCKET_ACCEPT, accept)
            .body(crate::types::Body::empty())
            .unwrap();
            
        Response::new(res)
    }

    /// Perform the upgrade and call the handler with the socket and captured extensions
    pub fn on_upgrade<F, Fut>(self, callback: F) -> Response
    where
        F: FnOnce(hyper::upgrade::Upgraded, http::Extensions) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let response = self.response();
        if let Some(on_upgrade) = self.on_upgrade {
            let extensions = self.extensions;
            tokio::spawn(async move {
                match on_upgrade.await {
                    Ok(upgraded) => {
                        callback(upgraded, extensions).await;
                    }
                    Err(e) => {
                        log::debug!("WebSocket upgrade failed: {e}");
                    }
                }
            });
        }
        response
    }
}

impl FromRequest for WebSocketUpgrade {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        let (upgrade, key) = {
            let headers = req.headers();
            let upgrade = headers.get(http::header::UPGRADE).and_then(|h| h.to_str().ok()).map(|s| s.to_string());
            let key = headers.get(http::header::SEC_WEBSOCKET_KEY).and_then(|h| h.to_str().ok()).map(|s| s.to_string());
            (upgrade, key)
        };

        // RFC 6455 makes the token case-insensitive, and real clients send
        // "WebSocket".
        let is_websocket = upgrade
            .as_deref()
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("websocket"));

        if let (true, Some(key)) = (is_websocket, key) {
            let on_upgrade = req.extensions_mut().remove::<hyper::upgrade::OnUpgrade>();
            let extensions = req.extensions().clone();

            Ok(WebSocketUpgrade {
                key,
                on_upgrade,
                extensions,
            })
        } else {
            Err(Error::BadRequest("Expected WebSocket upgrade".to_string()))
        }
    }
}

/// The trace this request belongs to.
///
/// Built from the `traceparent` header when the caller sent one and minted
/// when nobody did, so a handler always has a trace id to log and a
/// [`TraceContext::apply`](crate::trace::TraceContext::apply) to put on
/// whatever it calls next.
///
/// Built on demand rather than stashed on every request, so a handler that
/// does not ask pays nothing.
///
/// ```rust
/// use toxi_core::{json, Response, Result, Trace};
///
/// async fn handler(Trace(trace): Trace) -> Result<Response> {
///     log::info!(target: "shop", "trace={} checkout", trace.trace_id());
///     Ok(Response::json(json!({ "ok": true })))
/// }
/// ```
pub struct Trace(pub crate::trace::TraceContext);

impl FromRequest for Trace {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        Ok(Trace(crate::trace::TraceContext::from_headers(req.headers())))
    }
}

#[cfg(test)]
#[path = "extract_tests.rs"]
mod tests;
