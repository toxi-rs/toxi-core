# toxi-core

The HTTP server and router at the heart of Toxi. Use it directly when you
want a small, fast server without the rest of the framework, or through the
`toxi` crate, which re-exports it.

It gives you routing with typed extractors, HTTP/1.1 and HTTP/2, TLS,
streaming responses, and optional WebSocket, multipart uploads, an HTTP
client, gRPC, HTTP/3 and an AWS Lambda runtime.

## Install

```toml
[dependencies]
toxi-core = "4"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
serde = { version = "1", features = ["derive"] }
```

Optional features: `ws`, `grpc`, `multipart`, `client`, `lambda`, `serverless`, `idle-exit`, `http3`,
`webtransport`, `acme`, `tls-aws-lc`. See [Feature flags](#feature-flags).

## Quick start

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

`listen` accepts `8080`, `"0.0.0.0:8080"`, `"localhost:3000"`,
`([0, 0, 0, 0], 80)` or a `SocketAddr`. Call `run()` instead to read the
address from `toxi.toml` and the environment (including `PORT`).

## Handlers and extractors

A handler is an async function. Its arguments are extractors (up to twelve)
and it returns a `Response` or a `Result<Response, E>` where `E` converts
into `Error`.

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

Built-in extractors: `Path<T>`, `Query<T>`, `Json<T>`, `Form<T>`,
`RawBody<T>`, `Cookies`, `State<T>`, `Trace`, `PathParams`, `PeerAddr`
(the client's address, on every listener), `WebSocketUpgrade` and
`Multipart`. Implement `FromRequest` to add your own.

Static segments beat `:param`, and `:param` beats a `*` catch-all, in any
registration order. So `/users/me` and `/users/:id` can live side by side.
`HEAD` falls back to `GET`, and a path that exists under another method
answers 405.

## Streaming a response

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

The headers go out as soon as the handler returns. The channel holds sixteen
chunks, so a slow client slows the producer down. `abort` ends the body as a
failure so the client can tell it was cut short. For server-sent events use
`Response::event_stream`.

## Errors

`Error` has a constructor for each common status (400, 401, 403, 404, 405,
409, 413, 422, 429, 500, 503) and `Error::with_status` for the rest.
Return `AnyResult<Response>` to use `?` on any error type without writing a
`From` impl.

A 4xx response keeps its message. A 5xx response shows only the status; the
detail goes to the log. Set `TOXI_ENV=development` to see debug detail in
responses. When `TOXI_ENV` is unset, Toxi behaves as production.

## Server settings

```rust,no_run
use std::time::Duration;
use toxi_core::{Result, Router, Server};

# async fn run() -> Result<()> {
Server::new(Router::new())
    .with_head_timeout(Duration::from_secs(10))
    .with_write_idle_timeout(Duration::from_secs(30))
    .listen(8080)
    .await
# }
```

By default the server runs one accept loop per core, caps connections based
on the process file descriptor limit, and shuts down gracefully on Ctrl-C or
SIGTERM (finishing in-flight requests, up to 30 seconds).
`with_graceful_shutdown(future)` adds a trigger of your own, and a
`ShutdownHandle` lets background tasks stop with the server. On unix,
`listen("unix:/run/app.sock")` serves a unix domain socket the same way. See
[docs/server.md](https://github.com/toxi-rs/toxi-core/blob/main/docs/server.md) for every setting.

## Feature flags

| Flag | Default | What it adds |
| --- | --- | --- |
| `h1` | yes | Toxi's own HTTP/1.1 parser (turn off to use hyper for everything) |
| `tls-ring` | yes | TLS using the ring crypto provider |
| `tls-aws-lc` | no | TLS using aws-lc-rs instead of ring |
| `ws` | no | WebSocket |
| `multipart` | no | Streamed `multipart/form-data` uploads |
| `client` | no | A pooled HTTP client |
| `grpc` | no | gRPC client and server, reflection, health |
| `lambda` | no | AWS Lambda runtime |
| `serverless` | no | Vercel Functions runtime |
| `idle-exit` | no | Exit after a quiet spell, for hosts that restart on demand |
| `http3` | no | HTTP/3 over QUIC |
| `webtransport` | no | WebTransport sessions on HTTP/3 |
| `acme` | no | Automatic HTTPS: certificates from Let's Encrypt, renewed for you |

One TLS provider must be on. To use aws-lc-rs, turn default features off:

```toml
toxi-core = { version = "4", default-features = false, features = ["h1", "tls-aws-lc"] }
```

aws-lc-rs needs cmake and a C compiler; ring does not.

## Documentation

| Page | Covers |
| --- | --- |
| [Feature flags](https://github.com/toxi-rs/toxi-core/blob/main/docs/features.md) | every flag in detail |
| [Routing and extractors](https://github.com/toxi-rs/toxi-core/blob/main/docs/routing.md) | patterns, extractors, layers, CORS, versioning |
| [Responses and bodies](https://github.com/toxi-rs/toxi-core/blob/main/docs/responses.md) | constructors, streaming, SSE |
| [Errors](https://github.com/toxi-rs/toxi-core/blob/main/docs/errors.md) | error types and what clients see |
| [The server](https://github.com/toxi-rs/toxi-core/blob/main/docs/server.md) | workers, limits, timeouts, shutdown, HTTP/3 |
| [TLS](https://github.com/toxi-rs/toxi-core/blob/main/docs/tls.md) | serving HTTPS |
| [Automatic HTTPS](https://github.com/toxi-rs/toxi-core/blob/main/docs/acme.md) | certificates from Let's Encrypt, renewal |
| [WebTransport](https://github.com/toxi-rs/toxi-core/blob/main/docs/webtransport.md) | sessions, streams and datagrams over HTTP/3 |
| [gRPC](https://github.com/toxi-rs/toxi-core/blob/main/docs/grpc.md) | services, clients, reflection, health |
| [HTTP client](https://github.com/toxi-rs/toxi-core/blob/main/docs/client.md) | requests, retries, circuit breaker |
| [WebSocket](https://github.com/toxi-rs/toxi-core/blob/main/docs/websocket.md) | upgrading and using a socket |
| [Multipart](https://github.com/toxi-rs/toxi-core/blob/main/docs/multipart.md) | file uploads |
| [Lambda](https://github.com/toxi-rs/toxi-core/blob/main/docs/lambda.md) | running on AWS Lambda |
| [Vercel](https://github.com/toxi-rs/toxi-core/blob/main/docs/vercel.md) | running as a Vercel Function |
| [Deadlines and tracing](https://github.com/toxi-rs/toxi-core/blob/main/docs/context.md) | passing deadlines and trace ids between services |

[API docs](https://rust-toxi.dev/docs/toxi-core) ·
[Repo](https://github.com/toxi-rs/toxi-core) ·
[Changelog](https://github.com/toxi-rs/toxi-core/blob/main/CHANGELOG.md)
