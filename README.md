# toxi-core

The HTTP server and the router. Everything else in Toxi is built on this.

A prefix-tree router, typed extractors, Toxi's own HTTP/1.1 codec with hyper
behind it for HTTP/2 and upgrades, TLS, HTTP/3, streaming response bodies,
WebSocket, multipart uploads, a pooled HTTP client, a gRPC client and server,
W3C trace propagation and an AWS Lambda runtime. Most of that is behind a
feature flag. A default build is the first three.

```toml
[dependencies]
toxi-core = "4"
toxi-config = "4"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,no_run
use toxi_core::{Response, Result, Router, Server};

async fn hello() -> Result<Response> {
    Ok(Response::text("Hello, Toxi!"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/", hello);
    Server::new(router).listen(8080).await
}
```

`listen` takes anything that reads like an address: `8080`,
`"0.0.0.0:8080"`, `"localhost:3000"`, `([0, 0, 0, 0], 80)`, a `SocketAddr`.
Drop the argument and call `run()` to take the address from `toxi.toml` and
the environment instead, so a container host setting `PORT` is obeyed
without the application mentioning it.

## Reference

| | |
| --- | --- |
| [Feature flags](docs/features.md) | every flag, what it pulls in, what it costs, which pair conflicts |
| [Routing and extractors](docs/routing.md) | patterns, precedence, the extractor set, writing one |
| [Responses and bodies](docs/responses.md) | constructors, streaming, SSE, wire framing |
| [Errors](docs/errors.md) | `Error`, `AnyError`, what a client is told, `TOXI_ENV` |
| [The server](docs/server.md) | the builder, workers, limits, shutdown, timeouts, HTTP/1.1 strictness, HTTP/3 |
| [TLS](docs/tls.md) | `SecureServer`, certificates, ALPN, crypto providers |
| [gRPC](docs/grpc.md) | four call shapes both ways, deadlines, reflection, health |
| [HTTP client](docs/client.md) | the pooled client, retries, circuit breaker |
| [WebSocket](docs/websocket.md) | the upgrade and the socket |
| [Multipart](docs/multipart.md) | streamed uploads and their limits |
| [Lambda](docs/lambda.md) | the custom runtime |
| [Deadline and trace](docs/context.md) | `grpc-timeout` and W3C `traceparent` |

## Handlers

A handler is an async function whose arguments are extractors, up to twelve
of them, returning a `Response` or a `Result<Response, E>` for any `E` that
converts into `Error`.

```rust
use toxi_core::{Json, Path, Query, Response, Result, Router, State};
use serde::Deserialize;

#[derive(Clone)]
struct Db;

#[derive(Deserialize)]
struct Page { limit: u32 }

#[derive(Deserialize)]
struct NewPost { title: String }

async fn show(
    State(_db): State<Db>,
    Path(id): Path<u64>,
    Query(page): Query<Page>,
) -> Result<Response> {
    Ok(Response::json(serde_json::json!({ "id": id, "limit": page.limit })))
}

async fn create(Json(post): Json<NewPost>) -> Result<Response> {
    Ok(Response::json(serde_json::json!({ "title": post.title })))
}

let mut router = Router::new();
router.with_state(Db);
router.get("/posts/:id", show);
router.post("/posts", create);
```

The built-in set is `Path<T>`, `Query<T>`, `Json<T>`, `Form<T>`,
`RawBody<T>`, `Cookies`, `State<T>`, `Trace`, `PathParams`,
`WebSocketUpgrade` and `Multipart`. Anything implementing `FromRequest`
joins them.

A literal route segment wins over a `:param` and a `:param` over a `*`
catch-all, whatever order they were registered in, so `/users/me` is
reachable alongside `/users/:id`. `HEAD` falls back to `GET`. A path that
exists under another method is a 405 rather than a 404.

## Feature flags

`default = ["h1", "tls-ring"]`: Toxi's own HTTP/1.1 codec and the ring
crypto provider. Turn `h1` off and hyper serves everything; even with it
on, hyper gets any HTTP/2 preface or `Upgrade` with the bytes already read
replayed into it.

| Flag | Brings | Crates over the 87 a default build resolves |
| --- | --- | --- |
| `ws` | WebSocket frames | +13 |
| `grpc` | gRPC both halves, reflection, health | +9 |
| `multipart` | streamed `multipart/form-data` | +8 |
| `client` | a pooled HTTP client | +4 |
| `lambda` | an AWS Lambda custom runtime | +0 |
| `http3` | HTTP/3 over QUIC | +26 |
| `tls-ring` | the ring crypto provider | base |
| `tls-aws-lc` | the aws-lc-rs crypto provider | +2, ring out |

`http3` is the expensive one, which is why it is not in the facade's `full`
either.

**`tls-ring` and `tls-aws-lc` are the pair to read carefully.** `rustls` is
a non-optional dependency, but no provider is named in its declaration, so
the provider is whichever of the two features is on and a build with
neither stops at a `compile_error!`. `tls-ring` is in `default`, and
aws-lc-rs therefore means default features off:

```text
cargo build --no-default-features --features h1,tls-aws-lc
```

Cargo features add rather than replace, so naming `tls-aws-lc` with the
defaults left on compiles ring beside it. That build works and chooses
aws-lc-rs, but it is the case where rustls can no longer work out a
provider from crate features and panics the first time something builds a
config without naming one. Everything in this crate goes through
`tls::default_provider()`, which returns aws-lc-rs when `tls-aws-lc` is on
and ring otherwise and installs it as the process default. Code outside the
crate that builds a rustls config by hand has to do the same. See
[docs/features.md](docs/features.md).

ring builds anywhere with no C toolchain. aws-lc-rs is quicker at AES-GCM
and wants cmake and a C compiler.

## Streaming

```rust
use toxi_core::{Body, BodyError, Response, Result};

async fn export(mut rows: Vec<std::result::Result<String, std::io::Error>>) -> Result<Response> {
    let (tx, body) = Body::channel();
    tokio::spawn(async move {
        for row in rows.drain(..) {
            match row {
                Ok(line) => {
                    if tx.send(line).await.is_err() {
                        return; // the client hung up
                    }
                }
                Err(e) => return tx.abort(BodyError::new(e)).await,
            }
        }
    });
    Ok(Response::stream("text/csv", body))
}
```

The head goes out as soon as the handler returns and nothing is buffered
after it. The channel is bounded at sixteen chunks, so a client that stops
reading stops the producer rather than letting the export queue in memory.
`Response::event_stream` is the same with the three headers an SSE endpoint
needs, including the one that stops nginx holding every event until the
stream ends. `BodySender::abort` ends a body as a failure, withholding the
chunked terminator, so a truncated export is not read as a short but
complete one.

## Errors

`Error` covers 400, 401, 403, 404, 405, 409, 413, 422, 429, 500 and 503,
plus `Error::with_status` for anything else. A handler may also return
`AnyResult<Response>` and `?` on an error type Toxi has never heard of,
with no `From` impl written anywhere.

`error_body` is the one place an error becomes a response body, so the same
failure reads the same over HTTP/1.1, HTTP/2 and HTTP/3. A 4xx keeps its
message. A 5xx carries the status and nothing else, with the detail going
to the log.

**An unset `TOXI_ENV` means production.** The debug detail comes back only
when `TOXI_ENV=development`, so a deployment that sets no environment is
the one that says least.

## Operational behaviour

The soft descriptor limit is raised toward the hard limit at startup, and
the connection cap is derived from it: 256 reserved, three quarters of the
rest, a ceiling of 16,384. The ceiling is memory, not descriptors, at about
10 KB resident per established connection. Past the cap a connection is
accepted and closed, which the client sees as a reset while the server
keeps serving the ones it holds. `max_connections` is a process total, not
a per-worker figure, because the workers share one semaphore.

Workers are per listener: one accept loop per core, each with its own
runtime and its own listener over SO_REUSEPORT, so a connection is served
on the core that accepted it. Two listeners in one process means two sets.

Shutdown closes the listener, which releases the port for a replacement
process, tells every live connection to finish its current exchange, and
waits for the last one. `drain_delay` keeps accepting for a while first, for
a load balancer that has not yet routed away. `shutdown_timeout` is 30
seconds.

A request head gets 75 seconds in total, `with_head_timeout`, which is what
closes a slowloris: the clock starts at the first byte and a dribbled byte
does not reset it, and a head that runs out of time gets a 408. A request
body gets 30 seconds between bytes rather than in total.
`with_write_idle_timeout` bounds time blocked writing, which is the one to
set on anything that streams.

The HTTP/1.1 codec refuses rather than guesses: both framing headers,
disagreeing `Content-Length`s, a `Transfer-Encoding` where `chunked` is not
last, a chunk size with a leading `+` or surrounding space, trailers past
8 KiB, a missing or repeated `Host`, an absolute-form target that disagrees
with `Host`, `CONNECT`, `TRACE` with a body, and `*` for anything but
`OPTIONS`. Each is a 400. A handler's own `Content-Length` is dropped and
recomputed except on `HEAD`.

## Building and testing

The 4 series is unpublished, so the sibling crates come from git. That
cannot live in the manifest: a path patch is a hard error when one crate is
checked out on its own, and a git patch would follow the crate to
crates.io. CI generates it instead:

```toml
# .cargo/config.toml, not committed
[patch.crates-io]
toxi-config = { git = "https://github.com/toxi-rs/toxi-config.git", branch = "main" }
```

The TLS tests skip themselves without certificates, so `bash
battletest/make-certs.sh` comes before `cargo test` or the run looks green
while testing none of it.

```text
cargo check --all-targets
cargo check --all-targets --no-default-features --features tls-ring
cargo check --all-targets --no-default-features --features tls-aws-lc
cargo check --all-targets --features ws,grpc,multipart,client,lambda
cargo test --features ws,grpc,multipart,client,lambda
cargo test --no-default-features --features http3,tls-aws-lc --test http3_tls
```

[Docs](https://rust-toxi.dev/docs/toxi-core) ·
[Repo](https://github.com/toxi-rs/toxi-core) ·
[Changelog](CHANGELOG.md)
