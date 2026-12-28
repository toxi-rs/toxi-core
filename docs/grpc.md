# gRPC

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

Behind the `grpc` feature. Framing, status trailers, all four call shapes
on both halves, server reflection and the health service, over the HTTP/2
the server already serves. It pulls in `prost`, hyper's client half and the
Mozilla root set, and nothing else. No tonic.

A gRPC server needs h2, so the listener has to be
`HttpVersion::Auto` for h2c or a `SecureServer` for h2 over TLS.

```rust,ignore
pub use client::{GrpcClient, GrpcSink, GrpcStatus};
pub use context::{GrpcContext, PROPAGATED};
pub use frames::GrpcStream;
pub use reflection::ServerReflection;
pub use stream::{bidi_stream, client_stream, server_stream};
pub use crate::deadline::{encode_timeout, parse_timeout};
```

`DEADLINE_HEADER` and `remaining_from_headers` are not re-exported here;
they are `toxi_core::deadline::*`.

## Serving

Each helper turns a function into something `router.post` takes. The route
is the gRPC method path.

```rust,ignore
pub fn unary<Req, Res, F, Fut>(f: F) -> impl Fn(ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>> + Clone + Send + Sync + 'static
where
    Req: prost::Message + Default + 'static,
    Res: prost::Message + 'static,
    F: Fn(Req) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Res>> + Send + 'static;

pub fn unary_ctx<Req, Res, F, Fut>(f: F) -> ...
where F: Fn(GrpcContext, Req) -> Fut + Clone + Send + Sync + 'static;

pub fn server_stream<Req, Res, F, S>(f: F) -> ...
where
    F: Fn(GrpcContext, Req) -> S + Clone + Send + Sync + 'static,
    S: Stream<Item = Result<Res>> + Send + 'static;

pub fn client_stream<Req, Res, F, Fut>(f: F) -> ...
where
    Req: prost::Message + Default + Send + 'static,
    F: Fn(GrpcContext, GrpcStream<Req>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Res>> + Send + 'static;

pub fn bidi_stream<Req, Res, F, S>(f: F) -> ...
where
    Req: prost::Message + Default + Send + 'static,
    F: Fn(GrpcContext, GrpcStream<Req>) -> S + Clone + Send + Sync + 'static,
    S: Stream<Item = Result<Res>> + Send + 'static;
```

`unary` is `unary_ctx` with the context dropped. The two streaming
producers return a `Stream`, not a future, so their closure bodies are not
`async`.

```rust
use futures_util::StreamExt;
use toxi_core::grpc::{self, GrpcContext, GrpcStream};
use toxi_core::{Result, Router};

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(string, tag = "1")]
    sku: String,
    #[prost(uint32, tag = "2")]
    count: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Item {
    #[prost(string, tag = "1")]
    sku: String,
    #[prost(uint32, tag = "2")]
    n: u32,
}

let mut router = Router::new();

router.post(
    "/shop.Catalog/GetItem",
    grpc::unary_ctx(|_ctx: GrpcContext, req: Ask| async move {
        Result::Ok(Item { sku: req.sku, n: req.count })
    }),
);

router.post(
    "/shop.Catalog/Watch",
    grpc::server_stream(|_ctx: GrpcContext, req: Ask| {
        futures_util::stream::iter(
            (0..req.count).map(move |n| Result::Ok(Item { sku: req.sku.clone(), n })),
        )
    }),
);

router.post(
    "/shop.Catalog/Bulk",
    grpc::client_stream(|_ctx: GrpcContext, mut asks: GrpcStream<Ask>| async move {
        let mut total = 0;
        while let Some(ask) = asks.next().await {
            total += ask?.count;
        }
        Result::Ok(Item { sku: String::new(), n: total })
    }),
);

router.post(
    "/shop.Catalog/Chat",
    grpc::bidi_stream(|_ctx: GrpcContext, asks: GrpcStream<Ask>| {
        asks.map(|ask| ask.map(|ask| Item { sku: ask.sku, n: ask.count * 2 }))
    }),
);
```

Write `Result::Ok(..)` rather than a bare `Ok(..)` so inference pins the
error type.

A bidi handler's reply stream is polled immediately, with no coupling to
the request half, so a reply can go out while the caller is still sending.

### What the caller sees

A request whose `content-type` does not start `application/grpc` gets HTTP
415 with an empty body, before anything is decoded. That is what a browser
gets when it GETs a gRPC path.

Everything else is HTTP 200, because gRPC puts failure in the trailers. A
message that will not decode is `grpc-status: 3`. A handler error maps:

| Handler returns | `grpc-status` | `grpc-message` |
| --- | --- | --- |
| `Error::NotFound(m)` | 5 | `m` |
| `Error::BadRequest(m)` | 3 | `m` |
| `Error::ServiceUnavailable(m)` | 14 | `m` |
| `Error::Unauthorized(_)` | 16 | `unauthenticated` |
| `Error::Forbidden(_)` | 7 | `permission denied` |
| anything else | 13 | `internal error` |

The last three discard the error's own text deliberately, so an internal
failure cannot carry process internals to the caller. The real text goes
to `log::error!`. `grpc-message` is percent-escaped on the way out and
unescaped on the way in.

A stream that fails partway says so in the trailers, behind the messages
that did go out, so a truncated stream is not read as a short but complete
one.

### Deadlines

A handler is bounded by the deadline the call carried in `grpc-timeout`. No
header means no bound.

For `unary`, `unary_ctx` and `client_stream`, the whole decode and handler
future is wrapped: on expiry the handler future is dropped and the reply is
`grpc-status: 4`, `grpc-message: deadline exceeded`. For `server_stream`
and `bidi_stream`, each pull on the handler's stream is wrapped against the
same absolute instant, so whatever already went out stands and the trailers
carry status 4.

On the client side, running out of the deadline before anything comes back
is a local `Error::ServiceUnavailable` naming the authority, path and
duration, not a status 4.

### Framing primitives

For a handler that wants the framing itself.

```rust,ignore
pub const MAX_MESSAGE: usize = 4 * 1024 * 1024;

pub async fn decode<T: prost::Message + Default>(req: ToxiRequest) -> Result<T>;
pub fn decode_frame<T: prost::Message + Default>(buf: &[u8]) -> Result<T>;
pub fn encode_frame<T: prost::Message>(msg: &T) -> Bytes;
pub fn reply<T: prost::Message>(msg: &T) -> ToxiResponse;
pub fn status(code: u16, message: &str) -> ToxiResponse;
```

`code` holds the ones a server actually returns, as `u16`: `OK` 0,
`CANCELLED` 1, `INVALID_ARGUMENT` 3, `DEADLINE_EXCEEDED` 4, `NOT_FOUND` 5,
`PERMISSION_DENIED` 7, `RESOURCE_EXHAUSTED` 8, `UNIMPLEMENTED` 12,
`INTERNAL` 13, `UNAVAILABLE` 14, `UNAUTHENTICATED` 16.

`MAX_MESSAGE` is 4 MiB and is checked against the declared length before
anything is allocated. A frame is refused when it is shorter than five
bytes, carries a non-zero compression flag (nothing here negotiates an
encoding), declares more than `MAX_MESSAGE`, or is shorter than it
declares. Bytes past the declared length are ignored.

`decode` collects the whole body and decodes the first message, so a body
carrying two yields only the first.

## Calling

```rust,ignore
impl GrpcClient {
    pub fn new(authority: impl AsRef<str>) -> Result<Self>;
    pub fn with_tls(self, tls: ClientTls) -> Result<Self>;
    pub fn server_name(self, name: impl Into<String>) -> Result<Self>;
    pub fn is_tls(&self) -> bool;
    pub fn timeout(self, timeout: Duration) -> Self;          // default 10 s
    pub fn stream_timeout(self, timeout: Duration) -> Self;   // default none
    pub fn authority(&self) -> &str;

    pub async fn unary<Req, Res>(&self, path: &str, msg: &Req) -> Result<Res>;
    pub async fn unary_with<Req, Res>(&self, path: &str, msg: &Req, metadata: &HeaderMap) -> Result<Res>;
    pub async fn server_stream<Req, Res>(&self, path: &str, msg: &Req) -> Result<GrpcStream<Res>>;
    pub async fn server_stream_with<Req, Res>(&self, path: &str, msg: &Req, metadata: &HeaderMap) -> Result<GrpcStream<Res>>;
    pub async fn bidi<Req, Res>(&self, path: &str) -> Result<(GrpcSink<Req>, GrpcStream<Res>)>;
    pub async fn bidi_with<Req, Res>(&self, path: &str, metadata: &HeaderMap) -> Result<(GrpcSink<Req>, GrpcStream<Res>)>;
    pub async fn health_check(&self, service: &str) -> Result<ServingStatus>;
}
```

`Req: prost::Message`, `Res: prost::Message + Default`, plus `Send +
'static` on `Res` for the streaming shapes.

`new` takes `https://host` for TLS with a default port of 443,
`http://host` or a bare `host:port` for cleartext h2 with a default of 80.
It trims whitespace and a trailing slash, and handles IPv6 literals. The
connection is opened lazily, cached and reused while it is live.

**There is no `client_stream` method.** A client-streaming call is `bidi`,
send everything, `finish()` the sink, then read the single reply. The
client deliberately does not wait for the response head before handing back
the sink, because a client-streaming callee only answers once it has read
everything, and a caller that could not send until the answer arrived would
be waiting for itself.

```rust
use toxi_core::grpc::GrpcClient;
use toxi_core::Result;

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(string, tag = "1")]
    sku: String,
    #[prost(uint32, tag = "2")]
    count: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Item {
    #[prost(string, tag = "1")]
    sku: String,
    #[prost(uint32, tag = "2")]
    n: u32,
}

async fn call(client: &GrpcClient, ask: Ask, asks: Vec<Ask>) -> Result<()> {
    // unary
    let _item: Item = client.unary("/shop.Catalog/GetItem", &ask).await?;

    // server stream
    let _items: Vec<Item> = client
        .server_stream::<_, Item>("/shop.Catalog/Watch", &ask)
        .await?
        .collect_all()
        .await?;

    // client stream: send everything, finish, then read the one reply
    let (sink, mut replies) = client.bidi::<Ask, Item>("/shop.Catalog/Bulk").await?;
    for one in asks {
        sink.send(&one).await?;
    }
    sink.finish();
    let _total: Option<Item> = replies.next().await.transpose()?;

    // bidi: the reply comes back while the sink is still open
    let (sink, mut replies) = client.bidi::<Ask, Item>("/shop.Catalog/Chat").await?;
    sink.send(&ask).await?;
    let _reply: Option<Item> = replies.next().await.transpose()?;
    sink.finish();

    Ok(())
}
```

`GrpcSink::send` takes `&self`, so the sink does not need to be `mut`, and
it applies backpressure by awaiting when the callee is behind.
`finish(self)` exists to move and drop the sink, which is what closes the
request stream. The returned `GrpcStream` does need `mut`.

`GrpcStream<T>` has an inherent `next()` and also implements `Stream`, so
`futures_util::StreamExt` combinators work on it. `collect_all()` consumes
it and short-circuits on the first error. A client-side stream ends in an
error when the trailers carried a non-OK status, when there were no
trailers at all, or when the body stopped mid-message.

### Status back out

```rust,ignore
pub struct GrpcStatus { pub code: u16, pub message: String }
```

| `grpc-status` | `Error` |
| --- | --- |
| 3 `INVALID_ARGUMENT` | `BadRequest` |
| 5 `NOT_FOUND` | `NotFound` |
| 7 `PERMISSION_DENIED` | `Forbidden` |
| 8 `RESOURCE_EXHAUSTED` | `RateLimited` |
| 14 `UNAVAILABLE` | `ServiceUnavailable` |
| 4 `DEADLINE_EXCEEDED` | `ServiceUnavailable` |
| 16 `UNAUTHENTICATED` | `Unauthorized` |
| anything else | `InternalServerError`, with the code in the message |

4 is `ServiceUnavailable` rather than a variant of its own because it means
the dependency was too slow, not that this process broke.

Note the asymmetry with the server table above: a handler's
`Error::Unauthorized("no such token")` becomes status 16 with the message
`unauthenticated`, and the caller turns that back into
`Error::Unauthorized("unauthenticated")`. The original text does not
travel, which is the point.

### TLS

`with_tls(ClientTls)` takes a private CA or a client certificate for mTLS,
from the same rustls stack the server and the HTTP client use, so a binary
that serves gRPC and calls gRPC carries one TLS implementation.

The client offers exactly one ALPN protocol, `h2`. A call that negotiated
`http/1.1` would have nowhere to put its trailers, so a peer that does not
agree on h2 is refused at the handshake rather than answering a POST whose
status never arrives.

`server_name` sets the SNI and the name the certificate is checked
against, for connecting to a pod by address while the certificate names the
service. Without it, the host part of the authority is used, with IPv6
brackets stripped. Both `with_tls` and `server_name` discard any open
connection, since it was handshaken under the old settings.

### Headers

The client always sends `content-type: application/grpc`, `te: trailers`,
`grpc-accept-encoding: identity`, plus `grpc-timeout` when there is a
deadline, and mints a `traceparent` when there is none. Caller metadata is
appended except for the reserved names `content-type`, `te`,
`grpc-encoding`, `grpc-accept-encoding` and `grpc-timeout`, the last of
which is forwarded when no deadline was computed.

`unary_with` takes the shorter of its own timeout and any deadline
inherited through the metadata, so a deadline only ever tightens as it
travels and no hop can extend one set in front of it.

`stream_timeout` is deliberately not defaulted to the unary ten seconds,
because a watch stream is often open for hours. The unary timeout still
bounds getting the stream started.

## GrpcContext

```rust,ignore
pub const PROPAGATED: &[&str] =
    &["x-request-id", "x-correlation-id", "traceparent", "tracestate", "baggage"];

impl GrpcContext {
    pub fn from_headers(headers: &HeaderMap) -> Self;
    pub fn from_request<B>(req: &http::Request<B>) -> Self;
    pub fn with_timeout(timeout: Duration) -> Self;
    pub fn empty() -> Self;
    pub fn metadata(&self) -> &HeaderMap;
    pub fn get(&self, name: &str) -> Option<&str>;
    pub fn trace(&self) -> &TraceContext;
    pub fn deadline(&self) -> Option<Instant>;
    pub fn remaining(&self) -> Option<Duration>;
    pub fn expired(&self) -> bool;
    pub fn outgoing(&self) -> HeaderMap;
}
```

`from_headers` turns the relative `grpc-timeout` into an absolute `Instant`
and keeps the whole inbound header map, `authorization` included.
`from_request` is generic over the body type, so an HTTP gateway in front
of a gRPC service can build one from the request it is serving.
`with_timeout` starts a fresh deadline and a fresh trace at the edge of a
mesh.

`outgoing()` is the filter: only the five `PROPAGATED` names cross, with a
re-encoded `grpc-timeout` holding what is left and a `traceparent` carrying
this hop's own span id. That is what a handler hands to the next call:

```rust
use std::sync::Arc;
use toxi_core::grpc::{self, GrpcClient, GrpcContext};
use toxi_core::Result;

# const GET_ITEM: &str = "/shop.Catalog/GetItem";
# #[derive(Clone, PartialEq, prost::Message)]
# struct Ask { #[prost(string, tag = "1")] sku: String }
# #[derive(Clone, PartialEq, prost::Message)]
# struct Reply { #[prost(string, tag = "1")] sku: String }
# fn example(catalog: Arc<GrpcClient>) {
# let _ =
grpc::unary_ctx(move |ctx: GrpcContext, req: Ask| {
    let catalog = catalog.clone();
    async move {
        let item: Reply = catalog.unary_with(GET_ITEM, &req, &ctx.outgoing()).await?;
        Result::Ok(item)
    }
})
# ;
# }
```

`remaining()` saturates at zero rather than going negative, and `expired()`
is false when there is no deadline at all.

## Server reflection

`grpcurl` against a server with no reflection answers "server does not
support the reflection API", and every call has to name the method path by
hand and carry the `.proto` with it.

```rust,ignore
pub const INFO: &str = "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo";
pub const INFO_V1ALPHA: &str = "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo";

impl ServerReflection {
    pub fn from_descriptor_set(bytes: &[u8]) -> Result<Self>;
    pub fn services(&self) -> Vec<String>;
    pub fn handler(&self) -> impl Fn(ToxiRequest) -> ... + Clone + Send + Sync + 'static;
}
```

This one stays `ignore`, because it needs a `shop.pb` that only `protoc`
can write and there is nothing in the repository for the build to compile
it against.

```rust,ignore
// protoc --include_imports --descriptor_set_out=shop.pb shop.proto
const DESCRIPTOR_SET: &[u8] = include_bytes!("shop.pb");

let reflection = ServerReflection::from_descriptor_set(DESCRIPTOR_SET)?;
router.post(reflection::INFO, reflection.handler());
router.post(reflection::INFO_V1ALPHA, reflection.handler());
```

Register both paths: the older `v1alpha` package name is what some clients
still ask for.

With it registered, `grpcurl 127.0.0.1:18080 list` prints the services and
`describe` prints each method with its streaming markers, over cleartext
and over TLS, with nothing but the address.

Descriptors are handed back byte for byte as `protoc` wrote them, never
decoded and re-encoded, because re-encoding drops any field this crate does
not model and hands the client a descriptor its author never compiled. A
file comes back with everything it imports, transitively, so a client is
not sent back for each one, which is why `--include_imports` is required.

The handler is a `bidi_stream`, so one HTTP/2 stream answers many requests
in order.

Extensions are not reflected. `FileContainingExtension` and
`AllExtensionNumbersOfType` answer with an `ErrorResponse` carrying
`UNIMPLEMENTED`, inside a call whose own `grpc-status` is 0.
`ExtensionNumberResponse` is therefore never produced, although the type
exists. An unknown file or symbol answers `ErrorResponse` with code 5, and
an empty request with code 5 and "empty reflection request".

`from_descriptor_set` refuses a truncated or garbage set, an unknown
protobuf wire type, a file with no name, and a set with no files at all.

## Health

```rust,ignore
pub const CHECK: &str = "/grpc.health.v1.Health/Check";

pub enum ServingStatus { Unknown = 0, Serving = 1, NotServing = 2, ServiceUnknown = 3 }
impl ServingStatus { pub fn is_serving(self) -> bool; }

impl HealthRegistry {
    pub fn new() -> Self;
    pub fn set_serving(&self, service: &str);
    pub fn set_not_serving(&self, service: &str);
    pub fn set(&self, service: &str, status: ServingStatus);
    pub fn set_all_not_serving(&self);
    pub fn status(&self, service: &str) -> ServingStatus;
    pub fn handler(&self) -> impl Fn(ToxiRequest) -> ... + Clone + Send + Sync + 'static;
}
```

`Check` only; there is no `Watch`.

```rust
use toxi_core::grpc::health::{self, HealthRegistry};
use toxi_core::Router;

# let mut router = Router::new();
let health = HealthRegistry::new();
health.set_serving("shop.Catalog");
router.post(health::CHECK, health.handler());

// on SIGTERM, before the drain:
health.set_all_not_serving();
```

Every method takes `&self` and clones share one table, so the registry can
be handed to a signal handler. `new()` pre-registers the empty service name
as `Serving`, which is what a probe configured with no service name asks
for, and `set_all_not_serving()` flips that one too. A poisoned lock is
recovered rather than propagated, so a panicking handler elsewhere never
makes health checks start panicking.

An unregistered service name does not claim health. `HealthRegistry::status`
returns `ServiceUnknown`, but the wire handler answers `grpc-status: 5`, so
`GrpcClient::health_check("shop.Nope")` is `Err(Error::NotFound(..))`
rather than `Ok(ServiceUnknown)`.

`is_serving()` is `== Serving` exactly: `Unknown` and `ServiceUnknown` are
both false.
