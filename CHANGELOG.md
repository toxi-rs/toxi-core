# Changelog: `toxi-core`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-core](https://github.com/toxi-rs/toxi-core/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-18

### Added

- `serverless`, behind the `lambda` feature: an AWS Lambda custom runtime. `serverless::serve(router)` polls the runtime API and routes each invocation through the same `Router` a server uses, so one set of handlers answers API Gateway payload format 2.0, format 1.0, a Function URL and an ALB target. `serverless::serve_events(f)` does the same for the triggers that carry no HTTP: SQS, EventBridge, a schedule. `serverless::in_lambda()` says which world the process is in. The runtime API client is about two hundred lines of HTTP/1.1 over tokio with a kept-warm connection, so the feature adds no dependency that was not already in the tree. Set-Cookie is carried in the v2 `cookies` list rather than folded into one header, binary bodies go out base64 by content type, a reply over Lambda's 6 MB limit is refused rather than truncated, and a handler error becomes a status code while a runtime failure becomes a function error.

### Fixed

- `Server::listen_h3` panicked a worker thread instead of reporting anything when the HTTP/1.1 half of the listener could not bind, and did it again on every `accept()` error, which is reachable with EMFILE. It was the one accept loop the earlier round of this fix did not reach, because it sits behind the `http3` feature. Reproduced by starting a second instance on a port the first still held: `thread 'tokio-rt-worker' panicked at src/server/mod.rs:264`, the TCP half silently gone, the process still up and looking healthy.
- `Path<i64>`, `Path<String>` and every other single scalar failed with "invalid type: map, expected i64" on a route like `/boards/:id`, which is the most common shape there is. The scalar methods on the parameter deserializer were forwarded to `deserialize_any`, which hands back the whole parameter map. They now take the one captured segment, and say so plainly when the route captured a different number.
- A `ws::WebSocket` handler that only ever sends, which is what a notification or live-updates socket is, transmitted nothing at all. `send` queued the frame for the next `recv` to flush, and a handler that never reads never calls `recv`, so every frame sat in the write buffer for the life of the connection with no error anywhere. `send` now writes immediately until the handler takes its first `recv`; after that it batches exactly as before, so the pipelined numbers are unchanged.

### Security

- The debug error page was served whenever `TOXI_ENV` was unset, so a deployment that set no environment showed the internal error, including database connection failures and filesystem paths, to anyone who asked for HTML. Unset now means production. `toxi dev` sets `TOXI_ENV=development` itself.

- Chunked trailers were read with no limit, so one client could pin a core and grow memory without bound. Capped at 8 KiB.
- `Transfer-Encoding` split across header lines was read a line at a time, so a request could be framed one way here and another by a proxy in front. Request smuggling.
- A handler's own `Content-Length` framed the response, so one that did not match the body let the handler split the response.
- Missing or repeated `Host` was accepted, which lets a front proxy route on the header this server did not read. Both are 400.
- An absolute-form target whose authority disagreed with `Host` was served. 400.
- Nothing timed out the request head, so one byte held a socket and a task for the life of the process. Slowloris. 75 seconds now on every path: the HTTP/1.1 codec, the cleartext hyper one and both `SecureServer` paths, which had no head timeout at all.
- An `accept()` error ended that worker's accept loop and dropped every connection on it, reachable with EMFILE and process-wide. Logged and survived now.
- The TLS listener had the same hole and never got the fix. Descriptor exhaustion stopped it serving TLS while the process stayed up and cleartext kept working, so a server under fd pressure served nothing over TLS and still looked healthy. Measured at a 300 fd limit: 200 TLS requests served before the flood, 000 after. With the cleartext listener in scope it took the whole process down.
- `with_body_limit` was not enforced on the codec path, so an oversized request was read in full. 413 now.
- A chunk size near `usize::MAX` wrapped both the limit test and the read length.
- `SecureServer` served without a body limit on either of its paths, so `with_body_limit` bounded `Server` and nothing bounded a TLS listener. Both now take it, defaulting to 10 MB as `Server` does.
- `SecureServer::listen_http`, the cleartext fallback taken when no TLS config is set, still ended its accept loop on an `accept()` error. Same EMFILE hole as the other two loops, and it was the last one left. It logs, backs off 100ms and continues, and it sets `TCP_NODELAY`, which it never did.
- `SecureServer` capped no read buffer, where the cleartext path caps at 32 KiB, so a burst of TLS connections could each pin far more than that.

### Added

- Handlers can return an error Toxi has never heard of. A handler may now return `Response`, or `Result<Response, E>` for any `E: Into<Error>`. The old `Result<Response>` is the same thing, because `Error: Into<Error>`. `IntoHandlerResult` is the trait behind it, and it is public so a type can opt in.
- `AnyError` and `AnyResult<T>`. Every `std::error::Error + Send + Sync + 'static` converts into `AnyError`, so a handler returning `AnyResult<Response>` can `?` on sqlx, diesel, sea-orm, rbatis or something written this morning, with no `From` impl anywhere. It answers 500. A Toxi `Error` put through it keeps its own status, so `Err(Error::NotFound(..))?` inside such a handler is still a 404.
- `Error::with_status(status, err)`, which wraps any error and picks the status it answers with, keeping the source. The new `Error::Foreign` variant holds it. `Error::internal` is unchanged and still means 500.
- `Server::max_connections`, a per-worker cap, unset by default.
- `Server::with_body_idle_timeout`, 30 seconds by default, for HTTP/1.1 request bodies.
- A `grpc` feature, off by default: `grpc::unary` wraps an async `fn(Req) -> Result<Res>` into a handler `router.post` takes, and `decode`, `reply`, `status`, `encode_frame` and `decode_frame` are there for a handler that wants the framing itself. Length-prefixed messages, `grpc-status` in trailers, a 4 MiB receive cap (`grpc::MAX_MESSAGE`) and a `content-type` check, over the existing h2 and h2c paths. It pulls in `prost` and nothing else, so a unary service no longer means taking tonic and a second HTTP stack.
- A `ws` feature, off by default: `WebSocketUpgrade::on_upgrade_socket` hands the handler a `ws::WebSocket` whose `recv` returns frames the last read already decoded before it writes anything, and flushes queued replies only when it is about to block on the socket, so a handler written one message at a time answers a pipelined client one wakeup at a time. Measured on 16 cores with 4,096 connections: 2.06M frames/s at 16 frames in flight before, 13.3M after, batch latency 31.9ms before and 4.9ms after, and 1.25M either way at one frame in flight.
- `Http3Server::with_body_limit`, matching the cap the TCP paths already took.
- `SecureServer::with_workers`, how many TLS accept loops to run. One per core by default.
- `SecureServer::with_body_limit`, 10 MB by default, matching `Server`. A TLS listener had no body limit at all before.

HTTP/3 is correct and fast but not feature complete. What it does not do yet:
one quinn `Endpoint` means a single UDP socket, with none of the SO_REUSEPORT
fan out the TCP paths have; there is no graceful shutdown and no GOAWAY; there
is no h3spec compliance coverage; and there is no 0-RTT or datagram support,
with quinn's transport parameters left at their defaults.

### Changed

- **Breaking:** `Result<T>` is now `Result<T, E = Error>`. `Result<Response>` reads as before. The second parameter is there because the prelude pulls this alias into scope and it used to shadow `std::result::Result` for anything in the same module, including third-party derive macros. sea-orm's `DeriveEntityModel` did not compile in a module with `use toxi::prelude::*`.
- **Breaking:** a handler written as a closure or async block with no declared return type and a bare `Ok(..)` no longer infers its error type, because the output is generic now. `|| async { Ok(Response::text("hi")) }` becomes `|| async { Response::text("hi") }`, which is what it meant.
- **Breaking:** refused with 400 on HTTP/1.1: `CONNECT`, `TRACE` with a body, `*` as a target for anything but `OPTIONS`, a chunk size with a leading `+` or whitespace, an over-long chunk extension, trailers past 8 KiB.
- An oversized `Content-Length` gets 413 before `100 Continue` is sent.
- HTTP/2 windows are set rather than left at hyper's defaults: 256 KiB per stream, 1 MiB per connection, with a timer and a 30 second keepalive, on all three h2 paths. The two cleartext ones go through `tune_h2()`; the TLS one sets the same values inline, because `src/tls.rs` has its own `TokioExecutor` type and cannot call `tune_h2()`, so the two have to be kept in step by hand.
- `adaptive_window` is now a deliberate split by transport. The cleartext `Auto` builder keeps it, because issue #797 measured adaptive windows good on cleartext, and `tune_h2()`, which configures the cleartext `Http2` path, no longer sets it. The evidence is transport dependent: h2 issue #975 reproduces a permanent connection deadlock about 1 run in 3 over TLS and 0 in 18 over plain TCP, and it measured 3.5 to 5% slower on the TLS h2 path.
- The TLS listener runs one accept loop per core over SO_REUSEPORT, each with a single-threaded runtime behind it, the same as the cleartext path. It ran a single accept loop that handed every connection to a shared pool, so a TLS connection was handshaken on one core and served on another. `SecureServer::with_workers` sets the count.
- The TLS listener takes a 1024 accept backlog, matching the cleartext path. It was on the default 128.
- Connection buffers on the HTTP/1.1 codec path no longer allocate a write buffer until there is a response to write. A connection that is only held open never allocates one. Measured at 5000 idle connections: 5.8 KB of resident memory per connection down to 3.9 KB. The read buffer keeps its 8 KiB, because `read_buf` on a buffer with no spare capacity reads nothing.
- Connection buffers return to 8 KiB after four small requests when either has grown past 64 KiB. This is a memory and throughput trade, not a free win: measured at 1.72 MB to 0.60 MB resident per connection after a 1 MiB request, but repeated 1 MiB requests on one connection go from 23.5k to 10.3k req/s, because the buffer is handed back and regrown. Workloads that stream large bodies back to back should know that.
- Dropped `hyper-tungstenite` and `tungstenite`. Neither was used, the upgrade is built on `hyper::upgrade`. A default build compiles no tungstenite, and one with toxi-realtime compiles one copy instead of three.

### Fixed

- TLS connections never had `TCP_NODELAY` set, which the cleartext path has always set. Small responses sat waiting on delayed ACKs, so a TLS listener under load left throughput on the floor with cores idle.
- `with_cors` added no headers on a default build, because they were added on a path only hyper reaches.
- A TLS listener set to `HttpVersion::Http2` advertised no ALPN and so could not negotiate h2. ALPN went out on `Auto` listeners only. Each listener now advertises what it actually serves: `http/1.1` for `Http1`, `h2` for `Http2`, both for `Auto`.
- HTTP/3 served a connection's streams one at a time. The accept loop awaited each request to completion before taking the next, so the 64 concurrent streams a client is free to open were answered in series. One task per stream now.
- HTTP/3 threw the request body away before calling the service, so every POST over QUIC saw an empty one.
- HTTP/3 dropped response trailers, which is where gRPC puts its status.
- `Server::listen_h3` set no ALPN on its rustls config. A QUIC handshake with no ALPN is refused by every HTTP/3 client, so that listener could not be reached at all. `Http3Server::listen` now sets `h3` itself rather than trusting the caller, which covers both entry points.

## 3.2.2 - 2026-12-17

### Changed

- Crate description. It claimed performance the public benchmarks do not
  support, or an ORM where the point is the SQL you write yourself.

## 3.2.1 - 2026-12-17

### Fixed

- A client opening with the HTTP/2 preface was answered with an HTTP/1.1 error
  instead of being handed to hyper, so a server set to `HttpVersion::Auto`
  reported itself as not speaking HTTP/2. The codec framed the connection
  before looking for the preface, and httparse reads `PRI * HTTP/2.0` as a
  request whose version it refuses. The preface is checked first now.

## 3.2.0 - 2026-12-16

> **This release breaks source compatibility with 3.1.** It is a minor version
> by project convention, not by semver, so `cargo update` will pick it up.
> Three things to change:
>
> 1. A response body built with `Full::new(bytes).map_err(..).boxed()` no
>    longer type-checks. Use `Body::from(bytes)`.
> 2. `PathParams` holds a `Params` rather than a `serde_json::Value`. Reading
>    with `p.0.get("name").and_then(|v| v.as_str())` still compiles and now
>    returns the value for numeric segments too, which it did not before.
> 3. `http3` is no longer a default feature. If you call `Server::listen_h3`,
>    add `features = ["http3"]`.
>
> Matching on `toxi_core::Error` exhaustively will also need a new arm for
> `PayloadTooLarge`.

- Replaced the regex router with a prefix tree. Dispatch no longer scales with the size of the route table: 500 routes went from 9.27us to 1.92us per request, a 404 among 100 from 4.23us to 0.51us. `regex` is no longer a dependency.
- Path parameters are strings. They were stored as a `serde_json::Value`, so a segment that parsed as a number became one and `/docs/3.2` read back as `None` through `as_str()`. `PathParams` now holds a `Params`; `Path<T>` deserializes through a hand-written deserializer, so `Path<u32>` still parses and `Path<String>` stops breaking on a numeric segment.
- A literal route segment now wins over a parameter whatever the registration order. `/users/me` registered after `/users/:id` was unreachable.
- A `*` before a `:param` no longer shifts the capture indices and mislabels every parameter after it.
- One accept loop and one runtime per core, sharing the address through `SO_REUSEPORT`, so a connection is served on the thread that accepted it. `Server::workers` controls it; `workers(1)` is the old behaviour.
- **Toxi's own HTTP/1.1 codec, on by default** (`h1` feature). Buffers live for the connection rather than the request. Anything it does not recognise - an HTTP/2 preface, any request carrying `Upgrade` - goes to hyper with the bytes already read replayed, so HTTP/2 and WebSocket are unaffected. Framing refuses anything ambiguous rather than guessing: `Content-Length` with `Transfer-Encoding`, disagreeing `Content-Length` headers, a `Transfer-Encoding` where chunked is not last. Request bodies are buffered, not streamed.
- The body is a concrete type rather than a trait object. `BoxBody` stays as an alias, but code that built a body with `Full::new(..).boxed()` must now use `Body::from(bytes)`.
- `Server::listen` and `::bind` take anything address-like - a port, `"0.0.0.0:8080"`, `"localhost:3000"`, a tuple, a `SocketAddr`. `Server::run` takes the address from `toxi.toml` and the environment.
- `with_body_limit` does something. It set a field nothing read, so every server accepted a body of any size. A declared `Content-Length` over the limit is refused before a byte is read, and everything else is counted while it streams. Over the limit is a 413.
- `json!` and a `json` module, so an application can build a response body without adding `serde_json` to its own manifest.
- Application state is read without a lock. It went through `Arc<RwLock<Extensions>>` and took a read lock on every request; a router with no state now skips the insert entirely.
- Failed requests are logged where they fail, with the method, path, status and the whole source chain. Routine client disconnects dropped from `warn` to `debug`.
- `tower-http` is gone - it was pulled in with `features = ["full"]` and never referenced. `tokio`, `hyper` and `hyper-util` are down to the features actually used, and `http3` is no longer a default feature.

## 3.1.11 - 2026-09-29

### Added
- `RequestExt::json::<T>()` parses the body as JSON, so handlers map
  request bodies without importing a JSON library.

## 3.1.10 - 2026-09-28

- **toxi-core** (`3.1.10`): router dispatch borrows the request path
  instead of copying it per request and answers misses without a
  second method scan; CORS headers resolve once at layer build and
  share across responses; `Path` extraction deserializes from a borrow
  instead of cloning the parameter map; cookie map pre-sizes from the
  separator count. No public API change.

## 3.1.9 - 2026-09-28

- **toxi-core** (`3.1.9`): idle keep-alive connections reap after a
  75-second header read timeout. Without it, connection counts
  accumulate without bound across load generations and memory grows
  with them. No public API change.


## 3.1.8 - 2026-09-27

- **toxi-core** (`3.1.8`): route table shared by clone instead of
  reallocated per request. `Service::call` cloned the entire routes map
  on every request; the table now lives behind `Arc` with copy-on-write
  mutation, so per-request clones cost one atomic increment. No public
  API change.

## 3.1.7 - 2026-09-26

- **toxi-core** (`3.1.7`): server I/O path tuning. Explicit 1024 listen
  backlog via `TcpSocket` instead of the default bind backlog,
  `TCP_NODELAY` on accepted connections, 32 KB hyper read-buffer cap,
  and allocation-free WebSocket upgrade detection. No public API change.

## 3.1.6 - 2026-09-26

- **toxi-core** (`3.1.6`): TLS configuration installs the ring crypto
  provider explicitly. rustls 0.23 selects no provider by default, with
  the consequence that every HTTPS handshake panicked at runtime. All
  `SecureServer` users are covered by the single install.

## 3.1.5 - 2026-09-24

- **toxi-core** (`3.1.5`): router dispatch uses a boolean `is_match` fast
  path for routes without parameters instead of full capture extraction.
  Measured improvements: −45% at 100 routes, −38% at 500 routes, −68% on
  the 404 path, with per-route marginal cost restored from 0.24 µs to
  0.09 µs (linear scaling). Behavior is unchanged: the skipped branch
  stored no parameters for such routes.
- **toxi-core** (`3.1.5`): `Json` extractor parses from a contiguous buffer
  with `from_slice` instead of byte-wise `from_reader`. Measured −79% on
  10 KB payloads; direction confirmed with p = 0.00, exact magnitude
  pending quiet-box rerun.

## 3.1.4 - 2026-07-31

- **toxi-core** `3.1.2` and `3.1.3` contained a broken BodyAdapter that
  intercepted all WebSocket upgrades with a no-op handler, silently dropping all WS
  connections. Users should upgrade directly to `3.1.4`.
- **toxi-core**: BodyAdapter no longer intercepts WebSocket upgrade requests with a default no-op
  handler. WS upgrades now pass through to the router, allowing route handlers (agent,
  sandbox terminal) to receive the `OnUpgrade` future from hyper's request extensions and
  manage their own connection lifecycle. Previously, all WS connections were silently dropped.
- **toxi-core**: Removed `hyper_tungstenite` default WS upgrade path from BodyAdapter. Route
  handlers using `WebSocketUpgrade` extractor now correctly receive the upgrade future.
- **toxi-core**: Added structured logging via the `log` crate. BodyAdapter now emits
  `info!`/`warn!`/`error!` messages for WebSocket upgrade attempts, route dispatch, and
  connection lifecycle events.
- **toxi-core**: WebSocket integration tests in `tests/websocket.rs` cover:
  - WS upgrade handshake via `WebSocketUpgrade` extractor
  - Message round-trip (echo server)
  - Connection close handling
  - Multiple concurrent WS connections
  - Route-based WS dispatch
- **toxi-core**: `tracing` optional dependency for structured log output (default-off feature).
- **toxi-core**: Diagnostic messages now use `log` crate macros (`info!`, `warn!`, `error!`)
  instead of raw `println!`/`eprintln!`.

## 3.1.0 - 2026-07-28

- **toxi-core** serves HTTP/1.1 connections using the low-level hyper 1.x library. In hyper 1.x, http1::Builder::new().serve_connection(io, service) does not support or honor WebSocket/HTTP upgrades (yielding Error(User(ManualUpgrade)) when an upgrade is attempted).

