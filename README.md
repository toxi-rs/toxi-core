# toxi-core

The HTTP server and the router. A prefix-tree router, typed extractors, and
servers for HTTP/1.1, HTTP/2, TLS and HTTP/3. Everything else in Toxi is
built on this.

```toml
[dependencies]
toxi-core = "4"
toxi-config = "4"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use toxi_core::{Application, Request, Response, Result};

async fn hello(_req: Request) -> Result<Response> {
    Ok(Response::text("Hello, Toxi!"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut app = Application::new(toxi_config::Config::default());
    app.router_mut().get("/", hello);
    app.run().await
}
```

A handler is an async function whose arguments are extractors: `Json<T>`,
`Path<T>`, `Query<T>`, `State<T>`, `Form<T>`, `Cookies`, `Body`, `Trace`,
`WebSocketUpgrade`, up to twelve of them. `Server::listen` takes anything
that looks like an address, so `listen("127.0.0.1:3000")`, `listen(3000)` and
`listen((Ipv4Addr::LOCALHOST, 3000))` all work.

`HEAD` falls back to `GET` routes. A path that exists under another method
returns `MethodNotAllowed` rather than `NotFound`.

## Features

`h1` is on by default and is Toxi's own HTTP/1.1 codec. Turn it off and
hyper serves everything. `tls-ring` and `tls-aws-lc` pick the rustls crypto
backend and are mutually exclusive; ring is the default because it needs no
C toolchain.

`grpc` is new in 4.0.0 and off by default. `grpc::unary` wraps an async
`fn(Req) -> Result<Res>` into a handler `router.post` takes, over the
existing HTTP/2 paths, pulling in prost and nothing else. The other three
call shapes are `grpc::server_stream`, `grpc::client_stream` and
`grpc::bidi_stream`. `GrpcClient` is the calling half, cleartext h2 inside a
cluster or TLS across a boundary, with `unary`, `server_stream` and `bidi`.
`grpc::ServerReflection` serves `grpc.reflection.v1.ServerReflection` from a
`FileDescriptorSet`, so `grpcurl` works against a Toxi server with no
`.proto` in hand. No tonic.

`trace` is always compiled and needs no feature. `TraceContext` reads the
W3C `traceparent` a request arrived with, mints one when the caller sent
none, and gives the next hop this service's own span. Both clients put it on
every call and the `Trace` extractor is how a handler reads it. Propagation
only: no collector, no OpenTelemetry, no extra dependency.

`http3` is off by default and is deliberately not in the facade's `full`,
because quinn and h3 dominate a cold build. It works correctly as of 4.0.0
but it is not finished: one UDP socket with no SO_REUSEPORT fan out, no
graceful shutdown or GOAWAY, no h3spec coverage, no 0-RTT and no datagrams.

## Stricter in 4.0.0

These HTTP/1.1 requests were served before and are now 400: an absolute-form
target whose authority disagrees with `Host`, `Transfer-Encoding` split
across lines where `chunked` is not last, a chunk size with a leading `+` or
surrounding whitespace, an over-long chunk extension, `TRACE` with a body,
`CONNECT`, `*` as a target for anything but `OPTIONS`, a missing or repeated
`Host`, and trailers past 8 KiB.

A handler's own `Content-Length` is dropped and recomputed, except on `HEAD`.
`with_body_limit` is now enforced on the codec path, and oversized requests
get 413 instead of being read in full. `SecureServer` picked up the body
limit, head timeout, read buffer cap and HTTP/2 windows that `Server`
already had, so a TLS listener is no longer the soft target.

[Docs](https://rust-toxi.dev/docs/toxi-core) ·
[Repo](https://github.com/toxi-rs/toxi-core) ·
[Changelog](https://github.com/toxi-rs/toxi-core/blob/main/CHANGELOG.md)
