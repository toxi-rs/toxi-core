# Vercel Functions

Needs the `serverless` feature. Run the same `Router` as a Vercel Function or as
a normal server.

A function only costs money while it is answering a request. A container
service on Vercel is billed for as long as its instance is up, and an
instance stays up for five minutes after its last request, so a site that
gets a visit every few minutes pays for a 2 GB machine around the clock.
Deploy toxi as a function instead.

```rust,no_run
use toxi_core::{Response, Result, Router, Server};
use toxi_core::serverless::vercel;

async fn hello() -> Result<Response> {
    Ok(Response::text("hello"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/", hello);

    if vercel::in_vercel() {
        vercel::serve(router).await
    } else {
        Server::new(router).listen(3000).await
    }
}
```

`vercel::serve` works out where it is running:

- Inside a function it connects to the runtime's socket (`VERCEL_IPC_PATH`),
  listens on `127.0.0.1:3000` and tells the runtime when each request is
  done, which is when billing for it stops.
- With `PORT` set, which is how Vercel starts a plain Rust server behind its
  own proxy, it serves plain HTTP on `0.0.0.0:$PORT`. A container that sets
  `PORT` gets the same.
- With neither, it serves plain HTTP on `127.0.0.1:3000`, for trying it on
  your machine.

It runs one accept loop with no worker threads: a function instance has
one vCPU.

To keep your own settings (body limit, CORS, timeouts), build the `Server`
and hand it over:

```rust,no_run
# use toxi_core::{Result, Router, Server};
# async fn example(router: Router) -> Result<()> {
let server = Server::new(router).with_body_limit(1024 * 1024);
toxi_core::serverless::vercel::serve_with(server).await
# }
```

## Project setup

Vercel builds Rust with its Rust runtime. Two layouts work.

**A whole app in `src/main.rs`.** Vercel finds `Cargo.toml` and
`src/main.rs`, builds the binary and runs it behind a small proxy that sets
`PORT`. No `vercel.json` is needed. This is the simplest layout and the one
`toxi new --serverless vercel` writes. Files under `public/` are served
from Vercel's CDN without starting the function at all.

**One function in `api/index.rs`.** The binary talks to the runtime
itself, with no proxy process in front of it. That starts about 50 ms
sooner and takes a little less per request. Declare the binary and send
every path to it:

```toml
[[bin]]
name = "index"
path = "api/index.rs"
```

```json
{
  "framework": null,
  "functions": { "api/index.rs": { "includeFiles": "templates/**" } },
  "rewrites": [{ "source": "/(.*)", "destination": "/api/index" }]
}
```

Either way, anything the app reads from disk at run time, such as templates
or Markdown, has to be listed in `includeFiles`, or it is not in the
function. In the first layout the key is `"src/main.rs"`.

## Keeping it cheap

Vercel bills memory for the whole time a request is in flight, including
waiting on a database, and starts that clock at the request that wakes an
instance. So:

- Open the database pool lazily. `DbPool::connect_lazy` opens nothing until
  the first query, so pages that never touch the database never wait for a
  connection, and a cold start does not pay for one.
- Keep `max_connections` small. Every instance has its own pool, and one
  request at a time needs one or two connections.
- Do expensive setup once, at startup, not per request. A warm instance is
  reused for the requests that follow.
- Send `Cache-Control` headers on pages that are the same for everyone.
  A response the CDN can serve never reaches the function.

Background work started with `tokio::spawn` after the response is gone may
be frozen with the instance, so finish anything that matters before
answering.
