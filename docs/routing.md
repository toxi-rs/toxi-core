# Routing and extractors

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

## Registering routes

```rust
use toxi_core::{Path, Response, Result, Router};

async fn index() -> Result<Response> { Ok(Response::text("posts")) }
async fn show(Path(id): Path<u64>) -> Result<Response> { Ok(Response::text(id.to_string())) }

let mut router = Router::new();
router.get("/posts", index);
router.post("/posts", index);
router.put("/posts/:id", show);
router.patch("/posts/:id", show);
router.delete("/posts/:id", show);
```

Each takes `(&mut self, path: &str, handler: H)` where `H: Handler<Args>`
and `Args: Send + Sync + 'static`. `get`, `post`, `put`, `delete` and
`patch` are the whole set.

There is no `head` and no `options`. A `HEAD` request resolves to the `GET`
handler for the same path and the codec writes the head without the body,
keeping the handler's own `content-length` if it set one. An `OPTIONS` with
no handler of its own is treated as a CORS preflight.

## Patterns

| Pattern | Matches |
| --- | --- |
| `/users` | exactly that path |
| `/users/:id` | one non-empty segment, captured as `id` |
| `/static/*path` | the whole remainder, slashes included, captured as `path` |
| `/static/*` | the same, captured as `*` |

The tree prefers a literal segment, then a `:param`, then a `*` catch-all,
and backtracks when the more specific branch dead-ends. Registration order
does not come into it, so `/users/me` is reachable whether or not
`/users/:id` was registered first. Registering the same method and path
twice keeps the last one.

Two patterns may name the same position differently: `/users/:id` and
`/users/:user_id/posts` coexist, because the names live on the route rather
than on the node.

A malformed pattern panics at registration, which is startup rather than
anything a request can reach: a `*` that is not the last segment, or a `:`
with no name after it.

## Misses

| Situation | Result |
| --- | --- |
| no such path | `Error::NotFound`, 404 |
| path exists under another method | `Error::MethodNotAllowed`, 405 |
| `OPTIONS` with no handler | bare 204, CORS headers added by the server |

The 405 message names the methods that would have worked, and lists `HEAD`
whenever `GET` is registered.

## Handlers

A handler is an async function taking up to twelve extractors. It may return
a bare `Response`, or `Result<Response, E>` for any `E: Into<Error>`. The
trait behind that is `IntoHandlerResult`, and it is public, so a type can
opt in:

```rust,ignore
pub trait IntoHandlerResult {
    fn into_handler_result(self) -> Result<ToxiResponse>;
}
```

`Result<Response>` is the common spelling and means `Result<Response, Error>`.
`AnyResult<Response>` accepts any error at all; see `docs/errors.md`.

Taking the whole request instead of extractors works too, as a handler of
one argument typed `Request`:

```rust
use toxi_core::{Request, Response, Result, Router};
use toxi_core::request::RequestExt;

async fn raw(mut req: Request) -> Result<Response> {
    let body = req.body_string().await?;
    Ok(Response::text(body))
}

let mut router = Router::new();
router.post("/echo", raw);
```

`RequestExt` adds `body_string`, `body_bytes` and `json::<T>()`. These
collect the whole body and are not governed by `with_body_limit`, which the
extractors are.

Past twelve extractors, bundle some of them into one type that implements
`FromRequest` and take that. The arity limit is a set of macro-generated
impls and cannot be extended from outside the crate: the impl has an
uncovered type parameter in the self position, so the orphan rule refuses it
anywhere else.

`handler_fn(f)` is an identity function with the handler bounds attached, for
turning an unhelpful trait-bound error into a clear one at the point of the
function rather than the point of registration.

## Extractors

Each one implements:

```rust,ignore
pub trait FromRequest: Sized {
    fn from_request(req: &mut ToxiRequest) -> impl Future<Output = Result<Self>> + Send;
}
```

They run in the order declared, so only one of them may read the body.

| Extractor | Signature | Source | Failure |
| --- | --- | --- | --- |
| `Path<T>` | `pub struct Path<T>(pub T)` | captured segments | 400 |
| `Query<T>` | `pub struct Query<T>(pub T)` | query string | 400 |
| `Json<T>` | `pub struct Json<T>(pub T)` | body | 400, 413 |
| `Form<T>` | `pub struct Form<T>(pub T)` | body | 400, 413 |
| `RawBody<T>` | `pub struct RawBody<T>(pub T)` | body | 400, 413 |
| `Cookies` | `pub struct Cookies { .. }` | `Cookie` header | never |
| `State<T>` | `pub struct State<T>(pub T)` | router state | 500 |
| `Trace` | `pub struct Trace(pub TraceContext)` | `traceparent` | never |
| `PathParams` | `pub struct PathParams(pub Params)` | request extensions | n/a |
| `WebSocketUpgrade` | see `docs/websocket.md` | upgrade headers | 400 |
| `Multipart` | see `docs/multipart.md` | body | 400 |

`T` is `DeserializeOwned + Send` for the four that deserialize.

### Path

Captured segments are strings and stay strings until a handler asks for a
type, so `/docs/3.2` read as `Path<String>` is `"3.2"` and not a number. A
single-parameter route deserializes into a bare scalar:

```rust
use toxi_core::{Path, Response, Result};
use serde::Deserialize;

async fn one(Path(id): Path<i64>) -> Result<Response> {
    Ok(Response::text(id.to_string()))
}

#[derive(Deserialize)]
struct Two { org: String, repo: String }

async fn two(Path(p): Path<Two>) -> Result<Response> {
    Ok(Response::text(format!("{}/{}", p.org, p.repo)))
}
```

A scalar against a route that captured a different number of parameters
fails with a message saying so. A route that captured nothing at all gives
`Error::BadRequest("No path parameters found")`, because the extension is
only inserted when there is something in it.

`PathParams` is the raw map, a `Params` of name and value pairs in the order
the pattern declares them. `Params::get` returns a `ParamValue`, which
derefs to `str`, has `get()` and `parse::<T>()`, and keeps an `as_str()`
returning `Option` that is always `Some`.

### Query

`serde_urlencoded::from_str` over `uri().query()`, with an absent query
string treated as empty. A struct of optional fields therefore extracts
successfully from a request with no query at all.

### Json and Form

Both read the body through the same path, which counts bytes as they stream
rather than collecting first. A declared `Content-Length` over
`with_body_limit` is refused before a byte is read; a chunked body that
declares no length is held to the same limit as it arrives. Either is a
`PayloadTooLarge`, 413.

A body that stops arriving for longer than `with_body_idle_timeout` is a
`BadRequest`. The window is between bytes, not in total, so an upload that
keeps arriving is never cut off.

`Form<T>` additionally requires a content type starting
`application/x-www-form-urlencoded`.

### RawBody

`RawBody<Bytes>` hands the body over without copying it. `RawBody<Vec<u8>>`
copies. `RawBody<String>` validates UTF-8 and fails with a 500 if it is not
valid, which is worth knowing when the endpoint takes arbitrary bytes.

### State

`State<T>` needs `T: Clone + Send + Sync + 'static`. It looks in the
request's own extensions first, then in the router's. The router's are fixed
before the first request and read without a lock, and a router that was
never given state skips the per-request insert entirely. A type that was
never registered is a 500 naming the type.

```rust
use std::sync::Arc;
use toxi_core::{Response, Result, Router, State};

#[derive(Clone)]
struct App { name: Arc<str> }

async fn show(State(app): State<App>) -> Result<Response> {
    Ok(Response::text(app.name.to_string()))
}

let mut router = Router::new();
router.with_state(App { name: "shop".into() });
router.get("/", show);
```

### Writing one

```rust
use toxi_core::{Error, FromRequest, Request, Response, Result, Router};

struct Tenant(String);

impl FromRequest for Tenant {
    async fn from_request(req: &mut Request) -> Result<Self> {
        req.headers()
            .get("x-tenant")
            .and_then(|v| v.to_str().ok())
            .map(|v| Tenant(v.to_string()))
            .ok_or_else(|| Error::BadRequest("x-tenant is required".into()))
    }
}

async fn show(Tenant(t): Tenant) -> Result<Response> {
    Ok(Response::text(t))
}

let mut router = Router::new();
router.get("/", show);
```

## State, layers and CORS

`Router::with_state(&mut self, state: T)` stores one value per type.

`Router::layer(self, layer: L) -> Self` takes a `tower::Layer<EndpointService>`
whose `Service` is an `Endpoint`, and applies it to every route registered
after the call. `with_layer` is the same thing under another name. A layer
that changes the response body type cannot be an `Endpoint`, so
`tower-http`'s compression goes around the whole router with
`ServiceBuilder` instead.

CORS belongs on the server rather than the router, because the server is
where it also reaches error responses:

```rust
use toxi_core::{CorsConfig, Router, Server};

let server = Server::new(Router::new()).with_cors(
    CorsConfig::default()
        .allow_origin("https://app.example.com")
        .allow_header("authorization")
        .credentials()
        .max_age(600),
);
```

`CorsConfig::default()` and `CorsConfig::permissive()` are the same thing:
`*` origins, the six common methods, `*` headers, no credentials, a 3600
second max age. `CorsConfig::restrictive()` starts with no origins at all,
`GET` and `POST`, and `Content-Type`. The fields are public, so a config can
also be written out rather than built.

## Versioning

`VersionedRouter::new(default_version)` holds a `Router` per `ApiVersion`,
added with `version(&mut self, version, router)` and read back with
`get_router(&self, version) -> Option<&Router>`. `extract_version(&self,
req)` reads the version from the first path segment beginning `v`, then
from an `Accept` header containing `;version=`, then from a `version` query
parameter, falling back to the default. `ApiVersion` is `V1`, `V2`, `V3` or
`Custom(u8)`, and `ApiVersion::from_str` accepts `"v1"` or `"1"`.

It is a holder, not a service: it does not implement `tower::Service`, so
dispatch is the application's, through `extract_version` and `get_router`.

`DeprecationMiddleware::new(versions)`, with an optional
`with_sunset_date(date)`, adds `Deprecation: true`, `Sunset` and a `Link`
pointing at `/api/docs` to a response whose version is in the list. It is
applied by calling `add_headers(version, &mut response)`.
