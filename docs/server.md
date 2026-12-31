# The server

`Server` serves a `Router` (or any `tower::Service` from `Request` to
`Response` with `Error = toxi_core::Error`).

## Settings

| Method | Default | What it does |
| --- | --- | --- |
| `bind(addr)` | none | sets the address, for use with `run()` |
| `workers(n)` | one per core | number of accept loops |
| `max_connections(n)` | based on the file limit | concurrent connections for the whole process |
| `with_body_limit(bytes)` | 10 MB | largest request body |
| `with_body_idle_timeout(d)` | 30 s | longest gap between request body bytes |
| `with_write_idle_timeout(d)` | off | longest time blocked writing to a client |
| `with_head_timeout(d)` | 75 s | total time allowed to send the request headers |
| `reuse_port(bool)` | `true` | SO_REUSEPORT on the listener |
| `raise_file_limit(bool)` | `true` | raise the open file limit at startup |
| `drain_delay(d)` | 0 | keep accepting this long after a shutdown signal |
| `shutdown_timeout(d)` | 30 s | how long to wait for in-flight requests |
| `with_http_version(v)` | `Http1` | `Http1`, `Http2` or `Auto` |
| `with_cors(config)` | none | CORS on every response, errors included |
| `listen(addr)` | | bind and serve |
| `run()` | | bind to the configured address and serve |

```rust,no_run
use std::time::Duration;
use toxi_core::{Response, Result, Router, Server};

async fn hello() -> Result<Response> { Ok(Response::text("hi")) }

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/", hello);

    Server::new(router)
        .workers(4)
        .max_connections(20_000)
        .with_body_limit(2 * 1024 * 1024)
        .with_body_idle_timeout(Duration::from_secs(15))
        .with_write_idle_timeout(Duration::from_secs(30))
        .with_head_timeout(Duration::from_secs(20))
        .drain_delay(Duration::from_secs(5))
        .shutdown_timeout(Duration::from_secs(45))
        .listen("0.0.0.0:8080")
        .await
}
```

## Addresses

`listen` and `bind` accept a `SocketAddr`, a port number, a string, or a
tuple of host and port. Strings can be `"0.0.0.0:8080"`, `"8080"`,
`"[::1]:8080"` or a name like `"localhost:3000"`.

A bare port listens on `127.0.0.1` only. Use `"0.0.0.0:8080"` to accept
connections from other machines.

`run()` without `bind` reads the address from `toxi.toml` and environment
variables (including `PORT`), and falls back to `127.0.0.1:3000`.

## Unix domain sockets

On unix, `listen("unix:/run/app/app.sock")`, or a `Path` or `PathBuf`,
serves on a unix domain socket. It goes through the same connection
handling as TCP: the connection cap, the head, body and write timeouts,
graceful shutdown with the drain delay, and HTTP/1.1, HTTP/2 or both as
`with_http_version` says. HTTP/2 here is cleartext with prior knowledge,
since there is no TLS on this path.

```rust,no_run
# async fn example(router: toxi_core::Router) -> toxi_core::Result<()> {
toxi_core::Server::new(router)
    .unix_socket_mode(0o660)
    .listen("unix:/run/app/app.sock")
    .await
# }
```

When the socket file is already there:

- If nothing is listening on it, it was left by a process that is gone.
  It is removed and the server binds in its place.
- If a server is listening on it, `listen` returns an error and leaves it
  alone.
- If the path is not a socket at all, `listen` returns an error and the
  file is not touched.

The socket file is removed when the listener closes at shutdown, unless
another process has bound a new socket at the same path by then.

Permissions: unset, the process umask decides. With the usual umask of 022
only the owning user can connect, because connecting needs write
permission on the file. `unix_socket_mode(0o660)` sets the mode right after
the bind, which lets a proxy in the same group connect. To keep anyone
from connecting before the mode is applied, put the socket in a directory
only the intended users can enter.

A unix socket is served by one accept loop on the runtime that called
`listen`. `workers` and `reuse_port` do not apply to it.

A unix connection has no IP address. Its requests still carry a
`PeerAddr`, one where `is_unix()` is true and `ip()` is `None` (see
[Client address](#client-address)). When a proxy sits in front, the client
address is in the header it sets, such as `X-Forwarded-For`, and that is
what to key logging or rate limiting on.

## Client address

Every request carries the address of the connection it came in on, as a
`PeerAddr` in its extensions. That holds for plain TCP, TLS, HTTP/2,
HTTP/3 and unix sockets. Take it as an extractor:

```rust
use toxi_core::{PeerAddr, Response, Result};

async fn whoami(peer: PeerAddr) -> Result<Response> {
    Ok(Response::text(match peer.ip() {
        Some(ip) => ip.to_string(),
        None => "unix socket".to_string(),
    }))
}
```

A layer or middleware reads it with `req.extensions().get::<PeerAddr>()`.
On a unix socket `ip()` is `None` and `unix_path()` is the client's socket
file, which most clients do not bind, so it is usually `None` as well.

A router called directly, as in a unit test, has no connection and so no
`PeerAddr`. The `PeerAddr` extractor answers 500 there; take
`Option<PeerAddr>` to handle that case yourself.

This is the address of the socket's other end. Behind a proxy that is the
proxy; read the client from the header the proxy sets instead.

## Workers

Each worker is a thread with its own accept loop and runtime. A connection
is served start to finish by one worker. The default is one worker per
core.

The kernel picks which worker accepts a connection, and its spread is
uneven over a few connections per worker. A worker that already has more
connections than the least busy one hands the new one over, so the counts
stay within one or two of each other and no single core ends up carrying
far more than its share.

The worker count is per listener. If one process runs a plain listener and
a TLS listener, each gets its own set.

A client opened in `main` runs on the main runtime, not on the workers.
That costs little for a client that does its I/O inside the call, but one
that drives its socket from a background task, like tokio-postgres or a
redis multiplexed connection, makes every call cross between threads
twice. Open those per worker with `worker::PerWorker`, which makes the
value on each worker the first time that worker asks for it:

```rust,no_run
use std::sync::Arc;
use toxi_core::worker::{self, PerWorker};

struct Pool; // your driver's connections
async fn open(_connections: usize) -> Option<Pool> { Some(Pool) }

// 64 connections for the process, shared out between the workers
let each = 64usize.div_ceil(worker::default_count());
let pool = PerWorker::new(move || async move { open(each).await.map(Arc::new) });
// router.with_state(pool), then in a handler: State(pool): State<PerWorker<Arc<Pool>>>
// and pool.get().await
```

`reuse_port(false)` makes startup fail if another process already holds the
port.

## Connection limit

At startup the server raises the process open file limit as far as the
system allows (turn this off with `raise_file_limit(false)`). It then sets
the connection limit to the smaller of two figures: three quarters of the
available descriptors, and what a quarter of the available memory can
hold at about 8 KiB a connection. When memory cannot be read the limit is
at most 16,384. Set `max_connections` to choose your own.

In a container, available memory is the container's memory limit when one
is set and it is lower than what the host has free (cgroup v2
`memory.max`, or cgroup v1 `memory.limit_in_bytes`). A 128 MB container
gets a limit sized for 128 MB, not for the host.

When the limit is reached, new connections are closed right away while
existing ones keep being served.

## Graceful shutdown

Ctrl-C or SIGTERM starts a shutdown:

1. If `drain_delay` is set, the server keeps accepting for that long. Use
   this behind a load balancer so it has time to stop sending traffic.
2. The listener closes and the port is released, so a new process can bind
   it.
3. Each connection finishes its current request and closes.
4. Anything still running after `shutdown_timeout` is closed.

`listen` returns after step 4, so code after `.await` runs once the
requests are done.

To stop the server from your own code, pass a future to
`with_graceful_shutdown`. The shutdown starts when it finishes, and Ctrl-C
and SIGTERM still work.

To tie background tasks to the stop, use a `ShutdownHandle`. Give a clone
to `with_shutdown_handle` and keep the rest:

```rust,no_run
use toxi_core::server::ShutdownHandle;
use toxi_core::{Result, Router, Server};

# async fn example(router: Router) -> Result<()> {
let handle = ShutdownHandle::new();

let jobs = {
    let handle = handle.clone();
    tokio::spawn(async move {
        // run until the server begins to stop, whatever started it
        handle.stopping().await;
        // then wait for the last request before closing what it uses
        handle.stopped().await;
    })
};

// from anywhere: handle.shutdown() starts the stop, like SIGTERM
Server::new(router)
    .with_shutdown_handle(handle.clone())
    .listen("0.0.0.0:8080")
    .await?;
jobs.await.ok();
# Ok(())
# }
```

- `handle.shutdown()` starts a graceful shutdown.
- `handle.stopping()` resolves when a shutdown begins: from the handle, a
  signal, or the `with_graceful_shutdown` future.
- `handle.stopped()` resolves once the listener is closed and the requests
  in flight are done, or `shutdown_timeout` cut them off.

`SecureServer` and `Http3Server` take the same `with_shutdown_handle`, and
`SecureServer` takes `with_graceful_shutdown` too. One handle given to
several listeners stops them together.

## Timeouts

| Timeout | Default | Meaning |
| --- | --- | --- |
| `with_head_timeout` | 75 s | total time to receive the request headers; slow clients get 408 |
| `with_body_idle_timeout` | 30 s | gap between body bytes; a slow but steady upload is never cut off |
| `with_write_idle_timeout` | off | time blocked writing to a client that has stopped reading |

Idle keep-alive connections are closed after 75 seconds.

Set `with_write_idle_timeout` on servers that stream responses. Otherwise a
client that disappears without closing the connection can hold it open for
a long time.

## HTTP versions

`HttpVersion::Http1` is the default. It serves HTTP/1.1, WebSocket
upgrades included. A client that opens with the HTTP/2 preface is not
served on it: the connection is closed.

Cleartext HTTP/2 (h2c with prior knowledge) needs `Http2` or `Auto`.
`Http2` serves HTTP/2 only, for use behind a proxy that handles TLS. `Auto`
looks at the first bytes of each connection and serves HTTP/2 or HTTP/1.1
to match.

Over TLS, `SecureServer` picks the version through ALPN instead; see
[tls.md](tls.md).

## Request validation

The server rejects ambiguous or malformed HTTP/1.1 requests with 400 and
closes the connection. This includes conflicting `Content-Length` and
`Transfer-Encoding` headers, a missing or repeated `Host` header, request
headers over 64 KiB or more than 96 headers, and `CONNECT` requests.

A request whose `Content-Length` is over the body limit gets 413 before any
of the body is read.

## HTTP/3

HTTP/3 needs the `http3` feature. Run an `Http3Server` next to a
`SecureServer` on the same address (TCP and UDP do not collide):

The example is `ignore` because the doctests are not built with the
`http3` feature.

```rust,ignore
use toxi_core::server::{http3_server::create_tls_config, Http3Server};
use toxi_core::tls::{SecureServer, TlsConfig};
use toxi_core::HttpVersion;

let addr = "0.0.0.0:443".parse().unwrap();
let h3 = Http3Server::new(router.clone())
    .with_body_limit(2 * 1024 * 1024)
    .max_connections(20_000)
    .listen(addr, create_tls_config(cert_pem, key_pem)?);
let tcp = SecureServer::new(router)
    .with_tls(TlsConfig::new("cert.pem", "key.pem"))
    .with_http_version(HttpVersion::Auto)
    .with_body_limit(2 * 1024 * 1024)
    .listen(addr);

// both drain on Ctrl-C or SIGTERM; a bind failure ends both
tokio::try_join!(tcp, h3).map(|_| ())
```

`create_tls_config` takes PEM text, and the key must be PKCS#8.
`Http3Server::listen_tls(addr, &tls_config)` takes the same `TlsConfig` as
`SecureServer` instead, file paths and client certificate settings
included. See [tls.md](tls.md#client-certificates-mtls).

On Ctrl-C or SIGTERM, or when the future given to
`with_shutdown_signal` finishes, the HTTP/3 listener stops taking new
connections, sends each open connection a GOAWAY, waits up to
`shutdown_timeout` (30 s by default) for requests in flight, and returns.
An open WebTransport session hears about the stop through
`session.stopping()`; one still open when `shutdown_timeout` runs out is
closed by the server. `max_connections(n)` caps concurrent QUIC connections;
a client past the cap is refused during the handshake. Unset, there is no
cap.

Request and response bodies stream over HTTP/3 as they do over TCP: a
handler can read an upload before it has all arrived, and a streamed
response, server-sent events included, goes out as it is produced. The
body limit (`with_body_limit`, 10 MB by default) holds for a body read
through an extractor, and a declared length over it is answered 413 before
anything is read.

Limits of HTTP/3 today:

- One UDP socket per listener.
- No drain delay: new connections are refused as soon as shutdown starts.
- No 0-RTT. Datagrams are available to WebTransport sessions only.

With the `webtransport` feature, `Http3Server::webtransport(path, handler)`
accepts WebTransport sessions: streams both ways and datagrams. See
[webtransport.md](webtransport.md).

With the `acme` feature, `AutoTls::rustls_config(&[b"h3"])` gives the HTTP/3
listener the same automatic certificate as the TCP one. See
[acme.md](acme.md#http3-with-the-same-certificate).

`Server::listen_h3` is deprecated; use the two listeners shown above.
