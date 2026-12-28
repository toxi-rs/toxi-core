# The server

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

`Server<S>` wraps anything that is a `tower::Service` from `ToxiRequest` to
`ToxiResponse` with `Error = Error`, which a `Router` is.

```rust,ignore
impl<S> Server<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
```

## Builder

| Method | Default | What it does |
| --- | --- | --- |
| `new(service)` | | |
| `bind(impl ListenAddr)` | none | chooses the address and keeps building |
| `workers(usize)` | one per core | accept loops, per listener |
| `max_connections(usize)` | derived | concurrent connections, whole process |
| `with_body_limit(usize)` | 10 MB | request body ceiling |
| `with_body_idle_timeout(Duration)` | 30 s | between body bytes |
| `with_write_idle_timeout(Duration)` | unset | blocked on the socket writing |
| `with_head_timeout(Duration)` | 75 s | total time to deliver a request head |
| `reuse_port(bool)` | `true` | SO_REUSEPORT on the listener |
| `raise_file_limit(bool)` | `true` | raise `RLIMIT_NOFILE` at startup |
| `drain_delay(Duration)` | zero | keep accepting after the signal |
| `shutdown_timeout(Duration)` | 30 s | wait for in-flight requests |
| `with_http_version(HttpVersion)` | `Http1` | `Http1`, `Http2` or `Auto` |
| `with_cors(CorsConfig)` | none | applied to every response, errors too |
| `listen(impl ListenAddr)` | | binds and serves |
| `run()` | | the same, address from config |
| `listen_h3(addr, cert_pem, key_pem)` | | behind `http3`, deprecated |

`bind` stores whatever the address resolved to, errors included, and
reports the failure from `run` rather than at the call, so the builder
chain stays unbroken.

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

`ListenAddr` is implemented for `SocketAddr`, `u16`, `&str`, `String`,
`&String`, `(&str, u16)`, `(IpAddr, u16)`, `(Ipv4Addr, u16)`,
`(Ipv6Addr, u16)`, `([u8; 4], u16)` and `([u16; 8], u16)`.

A bare port listens on loopback, which is what a development run wants;
`"0.0.0.0:8080"` is how to accept traffic from elsewhere. A string may be
a full address, a bare port, an IPv6 address in brackets, or a name that
needs resolving such as `"localhost:3000"`, and surrounding space is
ignored. A name that resolves to several addresses takes the first.

`run()` with no `bind` loads `toxi.toml` through `toxi_config::Config`,
which layers real environment variables over the file, so a container host
setting `PORT` is obeyed without the application mentioning it. Failing
everything, `127.0.0.1:3000`.

## Workers

Each worker is a thread with its own single-threaded runtime and its own
listener sharing the address through SO_REUSEPORT, so a connection is
served on the core that accepted it. A worker is a serving thread as well
as an accepting one: a connection's task runs on the runtime that accepted
it.

The count is **per listener**, not per process. A process running a
cleartext and a TLS listener gets two sets, and they multiply. The default
is `available_parallelism()` where SO_REUSEPORT exists, and 1 where it does
not, which is Solaris, illumos and anything not Unix.

`workers(1)` runs a single accept loop on the surrounding runtime, and it
still takes SO_REUSEPORT. That matters because `available_parallelism()` is
1 on a single-vCPU container, so one worker is the default on the most
common small deployment, and without SO_REUSEPORT a restarting process
cannot rebind while the one it replaces is letting go.

`reuse_port(false)` makes a bind fail loudly when something else already
holds the port, which is worth having if a stale process answering requests
would be worse than a failed start. Either way, a bind onto a port another
socket already holds is logged at warn, because a successful bind no longer
proves the port was free.

The listen backlog is 1024 on every listener.

## Descriptors and the connection cap

`toxi_core::server::limits`:

```rust,ignore
pub struct Descriptors { pub was: u64, pub soft: u64, pub hard: u64 }
impl Descriptors { pub fn raised(&self) -> bool; }

pub fn raise() -> Descriptors;
pub fn current() -> Descriptors;
pub fn default_total_connections(soft: u64) -> usize;
pub fn default_max_connections(soft: u64, workers: usize) -> usize;
```

At startup, unless `raise_file_limit(false)` says otherwise, the soft
`RLIMIT_NOFILE` is raised toward the hard limit, once per process. It needs
no privilege, never touches the hard limit and never lowers anything, so a
container or unit file that set a deliberate ceiling keeps it. On a hard
limit of `RLIM_INFINITY` it walks down 1,048,576, 262,144, 65,536, 10,240
until one is accepted, because macOS refuses infinity and silently caps at
`kern.maxfilesperproc`. On a platform without `RLIMIT_NOFILE` the figures
are reported as 16,384 and nothing is changed.

`default_total_connections(soft)` reserves 256 descriptors for everything
that is not a connection, takes three quarters of the rest, and clamps the
result between 64 and 16,384.

That ceiling is memory, not descriptors. An established HTTP/1.1 connection
that has sent a request measures about 10 KB resident, so 16,384 is roughly
160 MB, where the 786,240 the descriptor budget alone would allow on a
systemd default of 1,048,576 is about 7.5 GB.

The workers share one semaphore, so this is the figure both servers use and
`max_connections` is a process total. `default_max_connections(soft,
workers)` is the same budget divided by a worker count, kept for anyone
sizing a single worker; `src/server/limits.rs` holds three unit tests on
the invariant that a worker's share times the workers is the total and that
the total does not move as workers are added.

Past the cap a connection is accepted and closed immediately, which the
client sees as a reset while the server keeps serving the ones it holds.
That is ordinary overload back pressure rather than EMFILE or the OOM
killer. One throttled debug line is logged.

An explicit `max_connections` always wins.

### Out of descriptors

An `accept()` that fails with EMFILE or ENFILE does not end the loop. It
logs, sleeps 100 ms to let in-flight connections hand theirs back, and
carries on. The log line is throttled to one a second process-wide, across
every accept loop, carrying the number suppressed since the last one,
because the descriptor table they are all running out of is shared and
hundreds of identical ERROR lines bury the incident the log is reporting.

## Shutdown

SIGTERM or Ctrl-C starts it, handled once per process.

With `drain_delay` set, the listener stays open for that long first, and
what arrives in that window is served normally. Behind a load balancer that
is the difference between a clean rolling restart and a handful of refused
connections: the signal and the endpoint leaving rotation do not happen at
the same instant. A readiness endpoint that starts failing on the signal,
plus a delay longer than the probe interval, is the pair that works.

Then the listener closes, which also releases the port so a replacement
process can bind while this one drains. Every live connection is told to
finish its current exchange and stop. The drain is a channel rather than a
counter: each connection task holds a sender for its whole life, so the
loop knows the last one has finished when the receiver closes.

Whatever is still running at `shutdown_timeout` is closed, and that is
logged at warn. The default is 30 seconds, which is also Kubernetes'
default `terminationGracePeriodSeconds`, exported as
`server::DEFAULT_SHUTDOWN_GRACE`.

A connection accepted during a drain delay is still told to stop, because
the stop signal is a separate channel from the process-wide one rather than
a clone of a receiver that has already observed it.

## Timeouts

| Window | Length | Applies to |
| --- | --- | --- |
| request head, in total | `with_head_timeout`, 75 s | every path |
| request head, between reads | 75 seconds, fixed | HTTP/1.1 codec |
| request body idle | `with_body_idle_timeout`, 30 s | HTTP/1.1 codec, and the hyper paths through the `BodyIdle` extension |
| response write blocked | `with_write_idle_timeout`, unset | HTTP/1.1 codec |
| writing a 400, 408 or 413 | 10 seconds, fixed | HTTP/1.1 codec |

The head timeout is what closes a slowloris, and it is a total rather than
a window between reads: the clock starts at the first byte of a head and
the next byte does not reset it, so a client dribbling a byte at a time is
cut off at the deadline instead of holding a socket and a task until the
64 KiB head budget runs out. The HTTP/1.1 codec keeps a 75 second window
between reads beside it, which is what ends a head that goes quiet partway
and what reaps an idle keep-alive connection, so connection counts cannot
accumulate without bound across load generations.

A head that runs out of time is answered with a 408 and the connection is
closed. One that went quiet is dropped without a word, since it is either
broken or not making a request.

On the hyper paths, cleartext and TLS, the same setting is hyper's
`header_read_timeout`, which is a total too. Its clock starts where hyper
begins waiting for a head rather than at the first byte of one, so there it
covers the idle wait between keep-alive requests as well, and hyper closes
without answering. Lowering this much below the default is worth doing in
front of a load balancer that has already absorbed the slow clients, and
on those paths it shortens how long an idle keep-alive connection is kept.

The body timeout is between bytes, not in total, so an upload that keeps
arriving is never cut off however long it takes.

The write timeout measures time blocked on the socket, not time between
frames. A handler with nothing to send yet is waiting on its own body, not
on the client, so an event stream that ticks once an hour is unaffected; a
client whose receive window has closed and whose buffer has filled is. It
is worth setting on anything that streams, because a reader that goes away
without closing the socket otherwise holds a connection, a task and its
buffers for as long as the kernel keeps the socket alive, which under
default TCP keepalive settings is two hours.

## HTTP versions and HTTP/2

`HttpVersion::Http1` is the default and is what the `h1` codec serves.
`Http2` is prior-knowledge h2c, useful behind a TLS-terminating proxy.
`Auto` lets hyper sniff the preface.

Even on `Http1`, a connection that opens with the HTTP/2 preface or a
request carrying `Upgrade` is handed to hyper with the bytes already read
replayed into it, so HTTP/2 and WebSocket work whatever this is set to.

HTTP/2 settings on all three h2 paths: a 256 KiB initial stream window, a
1 MiB initial connection window, a timer, a 30 second keepalive interval
and a 20 second keepalive timeout. `adaptive_window` is not set: it
measured 3.5 to 5% slower on the TLS h2 path, and upstream `h2` has open
reports of a permanent connection deadlock with it over TLS, reproducing
about one run in three.

The hyper HTTP/1.1 path caps its read buffer at 32 KiB, so a burst of
connections cannot each pin far more.

## HTTP/1.1 framing rules

The codec refuses anything ambiguous rather than guessing, because a
request framed one way here and another by a proxy in front is how a second
request gets smuggled past it. Each of these is a 400 and closes the
connection.

| Refused | Why |
| --- | --- |
| both `Content-Length` and `Transfer-Encoding` | RFC 9112 6.1, not ours to pick |
| `Content-Length` repeated with different values | same |
| `Content-Length` that is not `1*DIGIT` | Rust's parser takes a leading `+`; a proxy that refuses `+6` while this reads 6 is the gap |
| a `Transfer-Encoding` where `chunked` is not last, absent, or repeated | every `Transfer-Encoding` line is one field list, so a second line continues the first |
| a chunk size that is not `1*HEXDIG` | a leading `+` or surrounding space, same reason |
| a chunk size that overflows `usize` | wraps both the limit test and the read length |
| a chunk header or extension over 32 bytes | |
| trailers past 8 KiB in total | otherwise one client can pin a core and grow memory without bound |
| missing `Host` on HTTP/1.1, or more than one | RFC 9112 3.2; a proxy may route on the one this did not read |
| an absolute-form target whose authority disagrees with `Host` | RFC 9112 3.2.2 |
| an absolute-form target whose scheme is not `http` or `https` | |
| a target in no accepted form | |
| `*` as a target for anything but `OPTIONS` | |
| `CONNECT` | there is no tunnel here to hand anyone |
| `TRACE` with a body | RFC 9110 9.3.8 |
| a request head over 64 KiB, or more than 96 headers | |

An absolute-form target with no `Host` has one filled in from its
authority, so nothing downstream reads the two apart. A `Host` that differs
only by the scheme's default port spelled out is the same host.

A declared `Content-Length` over `with_body_limit` is refused with 413
before a byte is read, and before `100 Continue` is sent. Everything else
is counted as it streams.

A declared length reserves its room in one go up to 1 MiB; past that the
buffer grows as the body actually arrives, so a lie costs the liar.

### Connection buffers

The read buffer starts at 1 KiB and grows with what arrives. The write
buffer is not allocated until there is a response to write, so a connection
that is only held open never has one. Either, once it has grown past 64
KiB, is returned to 1 KiB after four consecutive small requests. That last
one is a trade rather than a free win: it is 1.72 MB down to 0.60 MB
resident per connection after a 1 MiB request, but repeated 1 MiB requests
on one connection go from 23.5k to 10.3k a second, because the buffer is
handed back and regrown. A workload that streams large bodies back to back
should know that.

Measured, 20,000 idle connections cost 1,799 bytes each.

## HTTP/3

Behind the `http3` feature.

```rust,ignore
// the HTTP/3 half on its own
impl<S> Http3Server<S> {
    pub fn new(service: S) -> Self;
    pub fn with_body_limit(self, max_bytes: usize) -> Self;   // 10 MB default
    pub async fn listen(self, addr: SocketAddr, tls_config: rustls::ServerConfig) -> Result<()>;
}

pub fn http3_server::create_tls_config(cert_pem: &str, key_pem: &str) -> Result<rustls::ServerConfig>;

// both halves on one address
impl<S> Server<S> {
    pub async fn listen_h3(self, addr: impl ListenAddr, cert_pem: &str, key_pem: &str) -> Result<()>;
}
```

`listen_h3` is deprecated. Run the two listeners yourself, which is all it
does now and gives you the settings its four arguments cannot reach:

This one stays `ignore`: no doctest build carries the `http3` feature, so
`Http3Server` is not compiled into one.

```rust,ignore
use toxi_core::server::{http3_server::create_tls_config, Http3Server};
use toxi_core::tls::{SecureServer, TlsConfig};
use toxi_core::HttpVersion;

let addr = "0.0.0.0:443".parse().unwrap();
let h3 = Http3Server::new(router.clone())
    .with_body_limit(2 * 1024 * 1024)
    .listen(addr, create_tls_config(cert_pem, key_pem)?);
let tcp = SecureServer::new(router)
    .with_tls(TlsConfig::new("cert.pem", "key.pem"))
    .with_http_version(HttpVersion::Auto)
    .with_body_limit(2 * 1024 * 1024)
    .listen(addr);

tokio::select! {
    outcome = tcp => outcome,
    outcome = h3 => outcome,
}
```

TCP and UDP on one port is two sockets, so the two halves do not collide.

Until it goes, `listen_h3` is that shape written out: the TCP half is a
`SecureServer` built from the certificate it was handed and carrying this
builder's CORS, body limit, body idle window, worker count, connection
cap, `reuse_port`, `raise_file_limit`, drain delay and shutdown grace, and
the UDP half is an `Http3Server` on the same address. Either half
returning ends both, so a bind failure on either one comes back from
`listen_h3`.

It takes PEM **text** rather than paths, and the key has to be **PKCS#8**:
the h3 path reads `pkcs8_private_keys` only, where `TlsConfig` on the TCP
side also takes PKCS#1 and SEC1.

`Http3Server::listen` forces the `h3` ALPN itself rather than trusting the
caller, replacing the whole list when `h3` is not already in it, because a
QUIC handshake with no ALPN is refused by every HTTP/3 client. Both it and
`listen_h3` build their rustls config through `tls::default_provider()`
rather than letting rustls infer a provider from crate features, which is
what makes the `http3` plus `tls-aws-lc` combination work.
`tests/http3_tls.rs` covers it, and CI runs that pair.

One task is spawned per QUIC connection and one per request stream, so the
64 concurrent streams a client is free to open are answered concurrently
rather than in series. Request bodies and response trailers both cross,
the latter being where gRPC puts its status.

What to know before reaching for it:

- One `quinn::Endpoint` means one UDP socket, with none of the
  SO_REUSEPORT fan out the TCP paths have, and quinn's transport
  parameters are left at their defaults. No 0-RTT, no datagrams.
- There is no graceful shutdown and no GOAWAY. The accept loop ends when
  the endpoint does.
- There is no connection or stream cap on this path.
- The request body and the whole response are buffered in memory, so
  `Response::stream` and `Response::event_stream` are collected to
  completion before the head goes out. Streaming does not stream over
  HTTP/3.
- A body over the limit gets a 413 with an empty body, rather than the
  JSON `error_body` the TCP paths send.
- There is no h3spec compliance coverage.
- `listen_h3` is deprecated in favour of writing the two listeners out,
  because its four arguments reach none of the per-half settings. Its TCP
  side serves **TLS** from the certificate it was given, negotiating h2 or
  HTTP/1.1 over ALPN, so a client that was speaking cleartext to that port
  has to move to `https://`.
