# Changelog: `toxi-core`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-core](https://github.com/toxi-rs/toxi-core/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## Unreleased

### Added

- `Http3Server` shuts down gracefully. On Ctrl-C or SIGTERM it stops taking new connections, sends each open one a GOAWAY, waits up to `shutdown_timeout` (30 seconds by default) for requests in flight, and returns. `with_shutdown_signal(future)` adds a trigger of your own.
- `Http3Server::max_connections` caps concurrent QUIC connections. A client past the cap is refused during the handshake.
- `ClientTls::host_root_ca_pem(host, path)` checks one host against its own CA, and `ClientTls::danger_accept_invalid_certs_for_host(host)` skips the certificate check for one named host only. Every other host keeps the normal check. The gRPC client takes the same `ClientTls`.
- `ClientBuilder::redirect(RedirectPolicy::follow(n))` follows redirects: up to `n` hops, the same scheme unless `.any_scheme()` is set, with `authorization`, `proxy-authorization` and `cookie` left off on a hop to another origin. Redirects are still not followed by default.
- `Server::with_graceful_shutdown(future)` starts a graceful shutdown when the future finishes, alongside Ctrl-C and SIGTERM. `SecureServer` has it too.
- `ShutdownHandle` for `Server`, `SecureServer` and `Http3Server` (`with_shutdown_handle`): `shutdown()` starts the stop from your code, `stopping()` resolves when a stop begins whatever started it, and `stopped()` once the requests in flight are done. Tie background tasks to it so they stop with the server.
- `WebTransportSession::stopping()` and `is_stopping()` tell a session the server is shutting down. A session still open when `shutdown_timeout` runs out is closed by the server, so `listen` returns in time.
- HTTP/3 request and response bodies stream: a handler reads the upload as it arrives, and a streamed response goes out as it is produced instead of once complete.
- Every request carries the client's address as a `PeerAddr` extension, on TCP, TLS, HTTP/2, HTTP/3 and unix sockets. Take it as an extractor (`PeerAddr` or `Option<PeerAddr>`) or read it from `req.extensions()`. On a unix socket it says so and has no IP. `BodyAdapter::with_peer_addr` sets it for a connection you serve yourself.

### Changed

- The HTTP client adds `traceparent` and `grpc-timeout` only for hosts named with `ClientBuilder::propagate_to(host)` (an exact name or `*.domain`), or on one call with `RequestBuilder::propagate_context()`. Other hosts, such as third-party APIs, see neither. `ClientBuilder::propagate_everywhere()` sends them to every host as before. Headers set on a call yourself are always sent. The gRPC client is unchanged.
- `Router::layer` with a layer whose service is an `Endpoint` wraps the whole router, like a tower layer: routes registered before it, and 404 and 405 answers, go through it too. The first layer added is the outermost, whatever its kind. To wrap only the routes registered after a layer, as a guard for some routes, use the new `Router::route_layer`.
- The default connection limit follows the container's memory limit (cgroup v2 `memory.max` or v1 `memory.limit_in_bytes`) when it is lower than the host's available memory, so a small container gets a limit it can hold.
- The deprecated `Server::listen_h3` passes its connection cap and shutdown timeout to the HTTP/3 half, and both halves drain on the same signal.

## 4.0.0 - 2026-12-18

Faster serving, with connections spread evenly across workers, a router that does less work per request, per-worker resources and less memory per connection, and more in one binary: HTTP/1.1, HTTP/2, HTTP/3, gRPC, WebSocket, server-sent events, WebTransport and automatic HTTPS, each behind its own feature.

### Added

- A handler can return `Json(value)` or `Result<Json<T>, E>`: a 200 with the value as JSON.
- `openapi` feature: the router keeps a list of its routes, `Router::route_info()`, with each one's method, pattern, handler type and the kind of each argument. toxi-openapi writes its document from it. Off, nothing is recorded.
- Vercel Functions behind the `serverless` feature: `serverless::vercel::serve` runs a router as a function and tells the runtime when each request is done, so an idle instance costs nothing. The same call serves plain HTTP behind Vercel's own proxy, in a container or locally. See `docs/vercel.md`.
- `Server::exit_when_idle` behind the `idle-exit` feature: shut down gracefully once no request has been in flight for a while, for hosts that stop a machine when its process exits and start it on the next request.
- HTTP client behind the `client` feature: connection pooling, timeouts, `RetryPolicy` with backoff and a retry budget, and a per-host `CircuitBreaker`. `ClientResponse::into_bounded_body` applies the call's deadline to a streamed body.
- gRPC behind the `grpc` feature: `GrpcClient` (plain HTTP/2 and TLS), all four call shapes on both sides (`unary`, `unary_ctx`, `server_stream`, `client_stream`, `bidi_stream`), `GrpcContext` for passing metadata and deadlines to the next call, server reflection, and the `grpc.health.v1` health service.
- WebSocket behind the `ws` feature: `WebSocketUpgrade::on_upgrade_socket` gives you a `ws::WebSocket`.
- Multipart uploads behind the `multipart` feature: a streaming `Multipart` extractor with size limits and safe file names.
- AWS Lambda runtime behind the `lambda` feature: `serverless::serve` for API Gateway, Function URLs and ALB, and `serverless::serve_events` for other triggers.
- `trace` module and `Trace` extractor for W3C `traceparent`, sent automatically by the HTTP and gRPC clients. A traceparent is created when the caller sent none; `ClientBuilder::no_trace_propagation` turns propagation off.
- A `ClientError` converts into `Error`: a 5xx from a downstream service becomes 503 and a 4xx becomes 500, so a dependency's status and internal URL are not passed on to your caller.
- `deadline` module: deadlines travel between services in the `grpc-timeout` header.
- Streaming responses: `Body::channel`, `Body::from_stream`, `Body::fail`, `BodySender::abort`, `Response::stream` and `Response::event_stream`.
- `Response::with_status` for intended non-2xx responses.
- Handlers can return `Result<Response, E>` for any `E: Into<Error>`. `AnyError` and `AnyResult` accept any error type. `Error::with_status` wraps an error with a status of your choice.
- `error::error_body`, `error::client_message` and `error::in_development`.
- Server settings: `max_connections`, `with_head_timeout`, `with_body_idle_timeout`, `with_write_idle_timeout`, `drain_delay`, `shutdown_timeout`, `reuse_port` and `raise_file_limit`. `SecureServer` has all of them, plus `with_workers`, `with_body_limit` and `with_cors`.
- Server-side mTLS: `TlsConfig::require_client_auth`, `TlsConfig::request_client_auth`, and the `tls::PeerIdentity` extractor.
- `SecureServer::with_rustls_config` for a rustls config you build yourself.
- `tls::ClientTls`, shared by the HTTP and gRPC clients, and `tls::default_provider`.
- `tls-ring` (default) and `tls-aws-lc` features to choose the crypto provider.
- `Http3Server::with_body_limit`.
- Client certificates over HTTP/3: `Http3Server::listen_tls` takes the same `TlsConfig` as `SecureServer`, so `require_client_auth` and `request_client_auth` work on both, and the verified chain reaches handlers as `PeerIdentity`. `http3_server::create_tls_config_with_client_auth` does the same from PEM text.
- Unix domain sockets: on unix, `Server::listen("unix:/path")` or a `Path` serves on a socket file with the same connection cap, timeouts, graceful shutdown and HTTP versions as TCP. A socket file left by a process that is gone is replaced, a live one is refused, and the file is removed at shutdown. `Server::unix_socket_mode` sets its permissions. `ListenAddr::listen_target` and `ListenTarget` say which kind of address was given. See `docs/server.md`.
- Automatic HTTPS behind the `acme` feature: `SecureServer::auto_tls` gets a certificate from Let's Encrypt or any ACME directory, answers the TLS-ALPN-01 challenge on its own listener (or HTTP-01 with `AutoTls::http01`), caches the account and certificate on disk, serves the cached certificate from the first connection and renews in the background without a restart. A failed renewal keeps the current certificate and logs the error. `AutoTls::rustls_config` hands the same certificate to `Http3Server`. Works with both `tls-ring` and `tls-aws-lc`. See `docs/acme.md`.
- WebTransport behind the `webtransport` feature: `Http3Server::webtransport(path, handler)` accepts sessions with bidirectional and unidirectional streams in both directions, datagrams, and `close`/`closed`. Ordinary requests keep reaching the router. See `docs/webtransport.md`.
- tower and tower-http layers wrap a `Router` directly. `Router::layer` takes any of them (compression, CORS, trace, timeout, body limit, set-header, concurrency limit) and puts it around the whole router, misses included; `ServiceBuilder::new().layer(..).service(router)` works too, and `Server::new`, `SecureServer::new`, `Http3Server::new` and the serverless entry points take the result. Handlers are unchanged. A layer's error is answered with its status: 408 for a timeout, 503 for load shedding, 413 for a body over the limit. See the new `service` module and `docs/routing.md`.
- `Body::wrap` takes any body of bytes, `Sync` or not, and hands a `Body` back as itself with no allocation.
- `service::HttpService`, the trait `Server::new` asks for, and `service::IntoServiceResponse`, for middleware that sits on top of a router.
- `worker::PerWorker`, a value each worker thread makes for itself on first use, and `worker::default_count`. Open a client that runs a background task, like a tokio-postgres connection, through it and its queries stay on the worker that serves the request instead of crossing threads. See Workers in `docs/server.md`.
- `Response` (`ToxiResponse`) implements `Debug`, showing the status, version, headers and the body's kind and length, never the body bytes.

### Changed

- **Breaking:** a `Router`, as a `tower::Service`, takes `http::Request<B>` for any body of bytes and answers `http::Response<Body>` rather than `ToxiResponse`. Middleware written over a router with `S: Service<Request, Response = ToxiResponse>` should ask for `S::Response: IntoServiceResponse` (or `Into<Response>`) instead. `Router::handle` still returns a `Response`.
- **Breaking:** `EndpointService` answers `http::Response<Body>` as a `tower::Service`. Through the `Endpoint` trait it is unchanged.
- `Router::layer` and `with_layer` take a second, inferred type parameter. Calls are written the same way.
- A handler argument only has to be `Send`, not `Sync`, so an extractor can hand out a pooled connection that is not `Sync`, such as Diesel's `SqliteConnection` or sqlx's `AnyConnection`.
- HTTP/3 runs on `h3` 0.0.9 and `h3-quinn` 0.0.12.
- **Breaking:** the request body extractor is now `RawBody<T>`. `Body` at the crate root is the body type.
- **Breaking:** `Result<T>` is now `Result<T, E = Error>`, so it no longer hides `std::result::Result` from derive macros in the same module.
- **Breaking:** a closure handler with a bare `Ok(..)` and no return type needs one now, or can return the `Response` directly.
- **Breaking:** `Router::with_cors` is removed. Call `Server::with_cors` or `SecureServer::with_cors` instead, which also cover error responses.
- **Breaking:** `render_ignition_error` is removed. The HTML error page is no longer served on any path.
- **Breaking:** `impl_handler_for_fn!` is no longer exported, since the orphan rule refuses the impl it writes outside this crate. Past twelve extractors, bundle some into one `FromRequest` type.
- **Breaking:** the HTTP/1.1 server rejects ambiguous requests with 400, including `CONNECT`, `TRACE` with a body, conflicting framing headers, and a missing or repeated `Host`. Also refused: an absolute-form target whose authority disagrees with `Host`, `Transfer-Encoding` where `chunked` is not last, a chunk size with a leading `+` or surrounding whitespace, an overlong chunk extension, `*` as the target of anything but `OPTIONS`, and trailers over 8 KiB.
- A handler's own `Content-Length` is dropped and recomputed from the body, except on `HEAD`.
- Response bodies are streamed. A body already in memory is still one write with a `content-length`; a body still being produced is sent in chunks as it is produced instead of after it ends.
- Connections are spread evenly over the workers. The kernel's spread is lumpy when each worker has only a few connections, and the busiest worker then set the latency for all of its clients; a worker that is ahead of the least busy one now hands a new connection over. Plain and TLS listeners. Latency under a steady request rate is much lower with few connections per core.
- **Breaking:** a `Router`'s `tower::Service::Future` is `RouterFuture` rather than a boxed future. A request no longer clones the router or allocates for the router's own part, so every request is a little cheaper.
- A router with tower layers around it is faster per request: a layer that is ready at once has only its call boxed, and the router inside no longer clones itself for each request.
- `max_connections` is one limit for the whole process, shared by every worker. Left unset, it comes from the open file limit, up to 16,384.
- Every listener binds with `SO_REUSEPORT`, so a stale process holding the port no longer makes the bind fail. `reuse_port(false)` restores an exclusive bind.
- Request bodies have a 30 second idle timeout (`with_body_idle_timeout`), and a `Content-Length` over the body limit gets 413 before `100 Continue` is sent. `with_body_limit` is enforced: an oversized request gets 413 instead of being read in full.
- HTTP/2 flow control windows are 256 KiB per stream and 1 MiB per connection on every HTTP/2 path. `adaptive_window` is on for cleartext `Auto` and off for cleartext `Http2`.
- Idle connections hold less memory: the read buffer starts at 1 KiB and grows to fit, and a declared body length is reserved in one go.
- `Server::listen_h3` is deprecated. Run an `Http3Server` and a `SecureServer` side by side instead; see `docs/server.md`.
- The server raises the open file limit at startup and sets a default connection limit from it.
- Graceful shutdown waits for in-flight requests (30 seconds by default) on both `Server` and `SecureServer`.
- A 5xx response body shows only the status unless `TOXI_ENV=development`. An unset `TOXI_ENV` is treated as production.
- Request heads have a 75 second total timeout, and request bodies are limited to 10 MB by default on every listener, TLS included.
- gRPC errors map to matching status codes, and internal error text is not sent to callers.
- Error responses are the same JSON over HTTP/1.1, HTTP/2 and HTTP/3.
- `SecureServer` logs through `log` instead of printing.
- `hyper-tungstenite` and `tungstenite` are no longer dependencies.
- CORS matches the request's `Origin` against `allowed_origins`: a listed origin is sent back with `Vary: Origin`, any other origin gets no CORS headers, and several origins can be listed. With `credentials()` the origin is never `*`. `CorsConfig::allow_origin` with a specific origin removes the `"*"` that `permissive()` starts with.
- The minimum supported Rust version is now 1.89.

### Fixed

- `Path<i64>` and other single values extract from one-parameter routes.
- `WebSocketUpgrade` accepts `Upgrade: WebSocket` in any case.
- Push-only WebSocket handlers send their messages immediately.
- `ws::WebSocket::recv` is cancel-safe: dropped inside `tokio::select!`, it loses no message, and queued sends it was writing go out on the next `recv` or `flush`.
- `with_cors` adds headers on a default build.
- A TLS listener set to `Http2` offers `h2` over ALPN.
- HTTP/3 serves streams concurrently, passes request bodies and response trailers through, and works with `tls-aws-lc`.
- TLS connections set `TCP_NODELAY`.
- A TLS listener keeps serving after an `accept()` error, such as running out of file descriptors.
- A TLS listener set to `Http1` offers `http/1.1` over ALPN, and `Auto` offers both.

## 3.2.2 - 2026-12-17

### Changed

- Crate description, so it says what the crate is rather than how it
  compares.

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
- `with_body_limit` is enforced. A declared `Content-Length` over the limit is refused before a byte is read, and everything else is counted while it streams. Over the limit is a 413.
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
  Dispatch is faster, most of all on the 404 path. Behavior is unchanged.
- **toxi-core** (`3.1.5`): `Json` extractor parses from a contiguous buffer
  with `from_slice` instead of byte-wise `from_reader`, which is much
  faster on large payloads.

## 3.1.4 - 2026-07-31

- **toxi-core**: if you are on `3.1.2` or `3.1.3`, upgrade directly to `3.1.4`
  for WebSocket support.
- **toxi-core**: BodyAdapter no longer intercepts WebSocket upgrade requests with a default no-op
  handler. WS upgrades now pass through to the router, allowing route handlers to receive the `OnUpgrade` future from hyper's request extensions and
  manage their own connection lifecycle.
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

