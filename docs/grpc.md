# gRPC

Needs the `grpc` feature. Serve and call gRPC services on Toxi's own HTTP/2,
with all four call shapes, server reflection and the standard health
service. Messages are `prost` types.

gRPC needs HTTP/2, so serve it with `HttpVersion::Auto` (plain HTTP/2) or
with a `SecureServer` (HTTP/2 over TLS).

## Serving

Wrap a function with `grpc::unary`, `unary_ctx`, `server_stream`,
`client_stream` or `bidi_stream`, and register it with `router.post` at the
gRPC method path:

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

Write `Result::Ok(..)` rather than `Ok(..)` so the compiler knows the error
type. `unary` is `unary_ctx` without the context. The streaming handlers
return a `Stream`, so their closures are not `async`.

### Errors and status codes

A handler error becomes a gRPC status:

| Handler returns | `grpc-status` | Message sent |
| --- | --- | --- |
| `Error::NotFound(m)` | 5 | `m` |
| `Error::BadRequest(m)` | 3 | `m` |
| `Error::ServiceUnavailable(m)` | 14 | `m` |
| `Error::Unauthorized(_)` | 16 | `unauthenticated` |
| `Error::Forbidden(_)` | 7 | `permission denied` |
| anything else | 13 | `internal error` |

For the last three the original message is logged, not sent. A request
that is not `application/grpc` gets HTTP 415. A message that fails to
decode gets status 3. A stream that fails partway reports the error after
the messages already sent.

To build replies by hand, use `grpc::reply(&msg)` and
`grpc::status(code, message)`; `grpc::code` has the status constants.
Messages are limited to 4 MiB (`grpc::MAX_MESSAGE`), and compression is not
supported.

### Deadlines

If the call carries a `grpc-timeout`, the handler is stopped when it runs
out and the caller gets status 4 (`DEADLINE_EXCEEDED`). For streams,
messages already sent stay sent.

## Calling

`GrpcClient::new` takes `https://host` (TLS, port 443 by default),
`http://host` or `host:port` (plain HTTP/2). The connection opens on first
use and is reused.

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

There is no separate client-streaming method: use `bidi`, send every
message, call `finish()`, then read the one reply. `GrpcSink::send` waits
when the server is behind. `GrpcStream` has `next()`, `collect_all()` and
implements `Stream`.

Each method has a `_with` variant (`unary_with`, `server_stream_with`,
`bidi_with`) that takes extra metadata headers.

| Setting | Default |
| --- | --- |
| `timeout(d)` | 10 s per unary call, and to start a stream |
| `stream_timeout(d)` | none, so long-lived streams stay open |
| `with_tls(ClientTls)` | public roots for `https://` |
| `server_name(name)` | host from the address; sets SNI and the name checked on the certificate |

A non-OK status comes back as an `Error`:

| `grpc-status` | `Error` |
| --- | --- |
| 3 | `BadRequest` |
| 4, 14 | `ServiceUnavailable` |
| 5 | `NotFound` |
| 7 | `Forbidden` |
| 8 | `RateLimited` |
| 16 | `Unauthorized` |
| anything else | `InternalServerError` |

## Passing context to the next call

`GrpcContext` holds the incoming metadata, the deadline and the trace.
`ctx.outgoing()` returns the headers to send on your next call: the time
left on the deadline, the trace, and `x-request-id`, `x-correlation-id`,
`tracestate` and `baggage` if present. Other headers, such as
`authorization`, are not forwarded.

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

`ctx.remaining()` and `ctx.expired()` tell you how much time is left.
`GrpcContext::with_timeout(d)` starts a new deadline, and
`GrpcContext::from_request(&req)` builds one from an HTTP request in a
gateway. The client always uses the shorter of its own timeout and the
deadline it was given.

## Server reflection

Reflection lets tools like `grpcurl` list and describe your services
without the `.proto` files. Generate a descriptor set with `protoc` and
register the handler at both paths (some clients still use `v1alpha`).

The example is `ignore` because it needs a `shop.pb` file generated by
`protoc`.

```rust,ignore
// protoc --include_imports --descriptor_set_out=shop.pb shop.proto
const DESCRIPTOR_SET: &[u8] = include_bytes!("shop.pb");

let reflection = ServerReflection::from_descriptor_set(DESCRIPTOR_SET)?;
router.post(reflection::INFO, reflection.handler());
router.post(reflection::INFO_V1ALPHA, reflection.handler());
```

`--include_imports` is required. Extensions are not reflected.

## Health checks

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

The empty service name (what most probes ask for) starts as serving.
Clones share the same table, so you can pass the registry to a shutdown
handler. Only `Check` is supported, not `Watch`. Asking about an unknown
service returns status 5, which `GrpcClient::health_check` reports as
`Error::NotFound`.
