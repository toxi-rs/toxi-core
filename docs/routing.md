# Routing and extractors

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

The methods are `get`, `post`, `put`, `patch` and `delete`.

A `HEAD` request runs the `GET` handler and sends only the headers. An
`OPTIONS` request with no handler of its own is answered as a CORS
preflight.

## Path patterns

| Pattern | Matches |
| --- | --- |
| `/users` | exactly that path |
| `/users/:id` | one segment, captured as `id` |
| `/static/*path` | the rest of the path, slashes included, captured as `path` |
| `/static/*` | the same, captured as `*` |

Static segments win over `:param`, and `:param` wins over `*`, whatever
order you register them in. Registering the same method and path twice
keeps the last one. Different routes can use different names at the same
position, such as `/users/:id` and `/users/:user_id/posts`.

A bad pattern (a `*` that is not last, or a `:` with no name) panics when
you register it, so you find out at startup.

## When nothing matches

| Situation | Response |
| --- | --- |
| no such path | 404 |
| path exists under another method | 405, listing the allowed methods |
| `OPTIONS` with no handler | 204 with CORS headers |

## Handlers

A handler is an async function taking up to twelve extractors. It returns a
`Response`, or `Result<Response, E>` for any `E: Into<Error>`.
`Result<Response>` means `Result<Response, Error>`. `AnyResult<Response>`
accepts any error type; see [errors.md](errors.md).

To work with the whole request, take a single `Request` argument:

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

`RequestExt` adds `body_string`, `body_bytes` and `json::<T>()`. These read
the whole body and do not apply the server's body size limit; the
extractors do.

If you need more than twelve extractors, group some into one type that
implements `FromRequest`.

If the compiler gives a confusing trait error when registering a handler,
wrap it in `handler_fn(f)` to get the error at the function instead.

## Extractors

Extractors run in the order you declare them, so only one of them may read
the body.

| Extractor | Reads | Fails with |
| --- | --- | --- |
| `Path<T>` | path parameters | 400 |
| `Query<T>` | query string | 400 |
| `Json<T>` | JSON body | 400, 413 |
| `Form<T>` | URL-encoded form body | 400, 413 |
| `RawBody<T>` | raw body as `Bytes`, `Vec<u8>` or `String` | 400, 413 |
| `Cookies` | `Cookie` header | never fails |
| `State<T>` | shared state on the router | 500 if not registered |
| `Trace` | W3C `traceparent` header | never fails |
| `PathParams` | all path parameters as a map | never fails |
| `WebSocketUpgrade` | upgrade headers, see [websocket.md](websocket.md) | 400 |
| `Multipart` | multipart body, see [multipart.md](multipart.md) | 400 |

### Path

A route with one parameter can extract a plain value. A route with several
extracts into a struct:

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

`PathParams` gives you the raw parameters in pattern order. `Params::get`
returns a `ParamValue`, which works like a `&str` and has `parse::<T>()`.

### Query

A missing query string counts as empty, so a struct of `Option` fields
always extracts.

### Json and Form

The body size limit is set with `Server::with_body_limit`. A larger body
gets 413. A body that stalls longer than `with_body_idle_timeout` between
bytes gets 400. `Form<T>` also requires the content type
`application/x-www-form-urlencoded`.

### RawBody

`RawBody<Bytes>` hands over the body without copying. `RawBody<Vec<u8>>`
copies it. `RawBody<String>` requires valid UTF-8 and returns 500 if it is
not.

### State

`State<T>` needs `T: Clone + Send + Sync + 'static`. Register one value per
type with `with_state`:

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

### Writing your own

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

## Middleware layers

A router is a `tower::Service` from `http::Request<B>` to
`http::Response<Body>`, so tower and tower-http layers wrap it as it is.
`Router::layer` takes one and puts it around the whole router: every route,
whenever it was registered, and the misses too. The first layer added is
the outermost. `with_layer` is an alias.

```rust,ignore
use std::time::Duration;
use tower_http::{
    compression::CompressionLayer, cors::CorsLayer, limit::RequestBodyLimitLayer,
    timeout::TimeoutLayer, trace::TraceLayer,
};

let mut router = Router::new()
    .layer(TraceLayer::new_for_http())
    .layer(CorsLayer::permissive())
    .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, Duration::from_secs(10)))
    .layer(RequestBodyLimitLayer::new(1024 * 1024))
    .layer(CompressionLayer::new());
router.get("/", hello);

Server::new(router).listen(8080).await
```

The same layers work in a `ServiceBuilder` around the router, and
`Server::new` takes the result:

```rust,ignore
let app = tower::ServiceBuilder::new()
    .layer(TraceLayer::new_for_http())
    .layer(CompressionLayer::new())
    .service(router);

Server::new(app).listen(8080).await
```

The difference is what happens when a request fails. Under
`Router::layer`, a 404, a 405 or a handler error has already become its
response, so CORS headers and compression reach it like any other. In a
`ServiceBuilder`, the failure passes the layers as an error and the server
writes it afterwards.

An error a layer returns is answered with the status it means: tower's
timeout is a 408, load shedding a 503, a body over
`RequestBodyLimitLayer`'s limit a 413 (whether it declared its length or
not), anything else a 500.

Handlers do not change: they return a `Response` as before.

A router takes a request with any body, so tower's `ServiceExt`
adapters called on one need the request type named:
`ServiceExt::<Request>::map_response(router, |res| ..)`. `ServiceBuilder`
and `Server::new` need nothing extra.

A layer whose service implements `Endpoint` goes on `Router::layer` the
same way, and wraps the whole router too. The first layer added is the
outermost, whatever its kind.

For a guard on some routes but not others, use `Router::route_layer`. It
takes an `Endpoint` layer and wraps each route registered after it and
nothing else, so register the open routes first:

```rust,ignore
let mut router = Router::new();
router.get("/health", health); // open
let mut router = router.route_layer(RequireKeyLayer);
router.get("/orders", orders); // needs a key
```

(The examples are `ignore` because tower-http is not a dependency of this
crate. `tests/tower_http.rs` runs every one of these layers both ways over
a real socket.)

## CORS

Set CORS on the server so it also applies to error responses:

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

`CorsConfig::default()` (same as `permissive()`) allows any origin, the six
common methods and any header, without credentials, with a one hour max
age. `CorsConfig::restrictive()` starts with no origins, `GET` and `POST`,
and only `Content-Type`.

Each response is matched against the request's `Origin`:

- A listed origin is sent back in `Access-Control-Allow-Origin`, with
  `Vary: Origin` so caches keep one copy per origin. List as many as you
  need.
- An origin that is not listed gets no CORS headers at all, and the
  browser refuses the response.
- `"*"` in the list allows every origin and is sent as `*`. With
  `credentials()` the request's own origin is sent instead, because
  browsers reject `*` alongside credentials. `"*"` in the methods or
  headers lists works the same way: with credentials, the preflight's
  requested methods or headers are sent back.
- `allow_origin` with a specific origin removes the `"*"` that `default()`
  and `permissive()` start with, so the example above allows only
  `https://app.example.com`.

## API versioning

`VersionedRouter::new(default_version)` holds one `Router` per `ApiVersion`.
Add one with `version(version, router)` and look it up with
`get_router(version)`. `extract_version(req)` finds the version in the
first path segment (`/v2/...`), then an `Accept` header with `;version=`,
then a `version` query parameter, and falls back to the default.
`ApiVersion` is `V1`, `V2`, `V3` or `Custom(u8)`.

`VersionedRouter` does not dispatch requests itself; call
`extract_version` and `get_router` from your own handler.

`DeprecationMiddleware::new(versions)` with an optional
`with_sunset_date(date)` adds `Deprecation`, `Sunset` and `Link` headers to
responses for the listed versions. Call `add_headers(version, &mut
response)` to apply them.
