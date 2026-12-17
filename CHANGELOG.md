# Changelog: `toxi-core`

Per-crate history extracted from the monolith changelog
([meshackbahati/toxi](https://github.com/meshackbahati/toxi/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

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

## 3.2.0 - 2026-12-17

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

## 3.1.9

- **toxi-core** (`3.1.9`): idle keep-alive connections reap after a
  75-second header read timeout. Without it, connection counts
  accumulate without bound across load generations and memory grows
  with them. No public API change.

## [3.1.10] - 2026-09-28

- **toxi-core** (`3.1.10`): router dispatch borrows the request path
  instead of copying it per request and answers misses without a
  second method scan; CORS headers resolve once at layer build and
  share across responses; `Path` extraction deserializes from a borrow
  instead of cloning the parameter map; cookie map pre-sizes from the
  separator count. No public API change.

## 3.1.8

- **toxi-core** (`3.1.8`): route table shared by clone instead of
  reallocated per request. `Service::call` cloned the entire routes map
  on every request; the table now lives behind `Arc` with copy-on-write
  mutation, so per-request clones cost one atomic increment. No public
  API change.

## 3.1.7

- **toxi-core** (`3.1.7`): server I/O path tuning. Explicit 1024 listen
  backlog via `TcpSocket` instead of the default bind backlog,
  `TCP_NODELAY` on accepted connections, 32 KB hyper read-buffer cap,
  and allocation-free WebSocket upgrade detection. No public API change.

## 3.1.6

- **toxi-core** (`3.1.6`): TLS configuration installs the ring crypto
  provider explicitly. rustls 0.23 selects no provider by default, with
  the consequence that every HTTPS handshake panicked at runtime. All
  `SecureServer` users are covered by the single install.

## 3.1.5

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

## 3.1.4

- **toxi-core** `3.1.2` and `3.1.3` contained a broken BodyAdapter that
  intercepted all WebSocket upgrades with a no-op handler, silently dropping all WS
  connections. Users should upgrade directly to `3.1.4`.

## 3.1.4

- **toxi-core**: BodyAdapter no longer intercepts WebSocket upgrade requests with a default no-op
  handler. WS upgrades now pass through to the router, allowing route handlers (agent,
  sandbox terminal) to receive the `OnUpgrade` future from hyper's request extensions and
  manage their own connection lifecycle. Previously, all WS connections were silently dropped.
- **toxi-core**: Removed `hyper_tungstenite` default WS upgrade path from BodyAdapter. Route
  handlers using `WebSocketUpgrade` extractor now correctly receive the upgrade future.
- **toxi-core**: Added structured logging via the `log` crate. BodyAdapter now emits
  `info!`/`warn!`/`error!` messages for WebSocket upgrade attempts, route dispatch, and
  connection lifecycle events.

## 3.1.4

- **toxi-core**: WebSocket integration tests in `tests/websocket.rs` cover:
  - WS upgrade handshake via `WebSocketUpgrade` extractor
  - Message round-trip (echo server)
  - Connection close handling
  - Multiple concurrent WS connections
  - Route-based WS dispatch
- **toxi-core**: `tracing` optional dependency for structured log output (default-off feature).

## 3.1.4

- **toxi-core**: Diagnostic messages now use `log` crate macros (`info!`, `warn!`, `error!`)
  instead of raw `println!`/`eprintln!`.

## 3.1.0

- **toxi-core** serves HTTP/1.1 connections using the low-level hyper 1.x library. In hyper 1.x, http1::Builder::new().serve_connection(io, service) does not support or honor WebSocket/HTTP upgrades (yielding Error(User(ManualUpgrade)) when an upgrade is attempted).

## [3.1.11] - 2026-09-28

### Added
- `RequestExt::json::<T>()` parses the body as JSON, so handlers map
  request bodies without importing a JSON library.
