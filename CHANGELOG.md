# Changelog: `toxi-core`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-core](https://github.com/toxi-rs/toxi-core/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-18

### Added

- `GrpcClient` speaks TLS. `GrpcClient::new("https://host")` trusts the public roots and fills in port 443, and `with_tls(ClientTls)` takes a private CA or a client certificate for mTLS, from the same rustls stack the server and the HTTP client already use, so a binary that serves gRPC and calls gRPC carries one TLS implementation. The client was cleartext h2 only and an `https://` authority was refused outright, so a call that left the cluster had to go through a second gRPC stack. Only `h2` is offered in ALPN, because a call that negotiated `http/1.1` has nowhere to put its trailers, and a peer that does not agree on h2 is refused at the handshake rather than answering a POST whose status never arrives; measured against a cleartext listener, a TLS client gets `grpc client: tls 127.0.0.1:18080: ...` instead of a call that returns no message. Against a TLS listener on the same box a unary call, a 100 message server stream and a bidirectional call all complete, and `grpcurl -cacert ca.pem -authority localhost 127.0.0.1:18443 list` answers the same as it does over cleartext. `GrpcClient::server_name` sets the SNI and the name the certificate is checked against, for connecting to a pod by address while the certificate names the service.
- The three streaming call shapes, as `grpc::server_stream`, `grpc::client_stream` and `grpc::bidi_stream` on the server and `GrpcClient::server_stream` and `GrpcClient::bidi` on the client, with `GrpcStream` and `GrpcSink` as the two ends. Only unary existed, so an export had to arrive as one message: measured on 200,000 rows, the caller saw its first row at 33.9 ms, after the whole set had been built, encoded and sent in one frame, and the process peaked at 34.5 MB resident, 29 MB of it the export. The same 200,000 rows as a server stream deliver the first row at 0.49 ms and peak at 7.6 MB, 2.4 MB of it the export. The whole set takes longer that way, 250 ms against 34 ms, because every row is its own length-prefixed frame, which is the trade for starting at once and holding nothing. A stream that fails partway says so in the trailers, behind the messages that did go out, so a truncated stream is not read as a short but complete one, and a handler's stream is cut off at the caller's deadline with `grpc-status: 4` the same way a unary handler is. The client does not wait for the response head before handing back the sink, because a client-streaming callee only answers once it has read everything and a caller that could not send until the answer arrived would wait for itself.
- `grpc::ServerReflection`, serving `grpc.reflection.v1.ServerReflection` and the older `v1alpha` package name beside it out of a `FileDescriptorSet`, which is what `protoc --include_imports --descriptor_set_out` writes. Nothing reflected, so `grpcurl` against a Toxi server answered `Failed to list services: server does not support the reflection API` over cleartext and over TLS, and every call had to name the method path by hand and carry the `.proto` with it. With the service registered, `grpcurl 127.0.0.1:18080 list` prints `shop.Catalog`, `describe shop.Catalog` prints all four methods with their streaming markers, and unary, server streaming, client streaming and bidirectional calls all go through with nothing but the address. Descriptors are handed back byte for byte as `protoc` wrote them rather than decoded and re-encoded, because re-encoding drops any field this crate does not model and hands the client a descriptor its author never compiled; a file comes back with everything it imports, transitively, so a client is not sent back for each one. Extensions are not reflected and answer `UNIMPLEMENTED` rather than nothing.
- `trace`, always compiled and about 150 lines: `TraceContext`, the `Trace` extractor, and `traceparent` on the HTTP client and the gRPC client. A request that arrived with a `traceparent` had it copied to the next hop unchanged and a request that arrived without one got nothing, so a trace could not start at the edge and every hop in one shared a single span id, which leaves a backend unable to tell which service called which. `GrpcContext` now carries a trace context: the trace id and the flags continue, `tracestate` comes along, and the span id on the way out is this hop's own. A call with nothing in front of it mints a trace rather than travelling anonymously. Measured with `grpcurl` against a handler that echoes the context it is serving: three calls carrying no `traceparent` produced three distinct 55 character headers, and two calls carrying `00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01` both kept that trace id under a different span. A malformed, all-zero, uppercase or reserved-version header starts a fresh trace rather than failing the call. The ids come from a xorshift seeded off the standard library's `RandomState`, so this adds no dependency and there is no OpenTelemetry anywhere near it; `ClientBuilder::no_trace_propagation` turns the header off for a third party that would rather not see it. Unary gRPC throughput is unchanged: 48,081 calls a second before and 47,812 after, medians of eight interleaved runs of 128,000 calls at 32 concurrent on one kept connection, inside a run to run spread of 40,800 to 55,300.
- `tls::ClientTls`, which is where the outbound TLS settings now live so the gRPC client and the HTTP client share one trust store and one implementation. `client::ClientTls` still names the same type.

- The soft descriptor limit is raised toward the hard limit at startup, and `max_connections` now defaults to a figure derived from it rather than to no cap at all. Nothing touched `RLIMIT_NOFILE`, so a server inherited the 1024 that most Linux distributions set and every connection is a descriptor: measured on a box whose hard limit is 1,048,576, the server accepted 1014 connections and then stopped answering, with the next client timing out rather than being refused. It now accepts 20,000 with nothing failing, and the soft limit reads 1,048,576 in `/proc`. Raising it needs no privilege, never touches the hard limit and never lowers anything, so a container or unit file that set a deliberate ceiling keeps it; `Server::raise_file_limit(false)` turns it off for a process that owns its own limits. The derived cap reserves 256 descriptors for everything that is not a connection, takes three quarters of the rest, divides by the worker count because the limit is per process rather than per worker, and stops at 16,384 connections. That ceiling is memory, not descriptors: an established HTTP/1.1 connection that has sent a request measured about 10 KB resident (4.3 MB idle, 199.5 MB holding 20,000), so 16,384 is roughly 160 MB, where the 786,240 the descriptor budget alone would allow is about 7.5 GB. Past the cap connections wait in the accept backlog and the kernel refuses them once it fills, which is ordinary overload back pressure rather than EMFILE or the OOM killer: measured, connection 16,385 is reset while the server keeps serving the 16,384 it holds. An explicit `max_connections` still wins.
- `Server::with_write_idle_timeout`, bounding how long a single response write may sit blocked on the socket. Unset by default, which is the previous behaviour. There was a read-side idle timeout and no write-side one, so a client that stopped reading without closing held a connection, a task and its buffers until the kernel noticed, which under default TCP keepalive settings is two hours; with a streaming endpoint that is a connection leak anyone can trigger. It measures time blocked on the socket rather than time between frames, so an event stream that ticks once an hour is unaffected while a reader whose window has closed is cut off. A 400 or a 413 now gets a fixed ten seconds to be taken off our hands, because a peer that will not read its own refusal is not worth a held connection. Applies to the built-in HTTP/1.1 path; `SecureServer::raise_file_limit` matches the descriptor half.
- `Server::with_head_timeout` and `SecureServer::with_head_timeout`, a total deadline for delivering a request head, 75 seconds by default. The HTTP/1.1 codec applied its 75 second head timeout per read, so a client that sent one byte before each window expired reset it for as long as it liked and the only real bound left was the 64 KiB head budget, which at a byte every 70 seconds is weeks of a held connection, its task and its buffers. Measured, a client dribbling a byte every 50 ms held a connection for the whole of a 20 second run and was still holding it when the run ended; against a two second deadline the same client is answered `HTTP/1.1 408 Request Timeout` at 2.002 seconds and the connection is closed. The window between reads stays at 75 seconds beside it, so both bounds hold: the window ends a head that goes quiet partway and reaps an idle keep-alive connection, the deadline ends one that dribbles. Its clock starts at the first byte of a head rather than while a keep-alive connection sits between requests, so a short deadline does not shorten keep-alive; the 408 is written under the same ten second bound a 400 or a 413 gets, because a peer that will not read its own refusal is not worth a held connection. The hyper paths, cleartext and TLS, did not share this: hyper's `header_read_timeout` has always been a total, and 75 seconds is what they were already set to, so the default changes nothing there and the new setting simply reaches them. A 64 KiB head, the most this codec will take, needs about 7 kbit/s sustained to arrive inside the default, and the negative is held in `tests/battletest/limits.rs`: 32 KiB of headers sent a kilobyte at a time 50 ms apart is served, and the slowloris test that recorded the gap now asserts the 408.
- `Body::channel`, `Body::from_stream` and `Body::fail`, with `Response::stream` and `Response::event_stream`, so a streamed response can be written without hand-rolling an `http_body::Body`. The codec has framed streamed bodies since the entry below, but nothing public could produce one: `Body` was constructible from bytes, from hyper's incoming body, or through `Body::new` around a type the caller implemented, which is forty lines of trait impl before the first event goes out. A Server-Sent Events endpoint is now a channel, a spawn and `Response::event_stream`. The channel is bounded, so a client that stops reading stops the producer instead of letting an export queue up in memory: an abandoned 1 GB firehose stops after 16 MB produced. `Response::event_stream` also sets `cache-control: no-cache` and `x-accel-buffering: no`, without which nginx holds every event until the stream ends and an event stream through a default proxy delivers nothing.
- `BodyError`, the error a response body fails with, and `BodySender::abort`, which ends a stream as a failure rather than cleanly. The body error type was `hyper::Error`, which nothing outside hyper can construct, so a handler whose export died halfway had no way to say so: the only reachable ending was a clean one, and a truncated export reached the client terminated as though it were complete. The codec already withheld the chunked terminator on a body error and closed the connection; there was no way to reach that path from outside the crate. `curl` now exits 18 on a half export where it exited 0.

- Server side mTLS. `TlsConfig::require_client_auth(ca_path)` refuses a handshake from a client that presents no certificate or one the CA chain in `ca_path` did not sign, and `TlsConfig::request_client_auth(ca_path)` asks for a certificate and serves the client either way, so a listener can be "anonymous or known" rather than "anything goes". Every server config in the crate was `with_no_client_auth` with no verifier hook, so a service that needed to know which client was calling had to terminate TLS somewhere else. The verifier is `WebPkiClientVerifier` over the caller's roots and nothing else, because the public root set there would admit anyone holding any certificate; an empty or unreadable CA file is an error from `listen` before anything binds. Proved against a real handshake in `tests/battletest/mtls.rs`: a client holding a certificate off the listener's CA is served and named, one with no certificate is closed with `received fatal alert: CertificateRequired`, and one holding a certificate off a second CA is closed with `received fatal alert: UnknownCA`. On a `request_client_auth` listener the same anonymous client is served instead. HTTP/3 is not covered: `Http3Server` and `create_tls_config` still build `with_no_client_auth`, so a QUIC listener that wants client certificates takes a `rustls::ServerConfig` the caller built.
- `tls::PeerIdentity`, the verified client certificate chain, as a `FromRequest` extractor and a request extension. `chain()` and `leaf()` hand back DER for whichever X.509 crate the application already carries, and `common_name()` reads the leaf subject's CN by walking the certificate to the subject field rather than searching for the OID, so the issuer's CN a few fields earlier is not read as the subject's. A subject with no CN, and a CN stored as a BMPString, both answer `None`. It is in the extensions only where the handshake verified a certificate, so extracting it on a cleartext listener, a listener with no client auth, or an optional-auth connection from a client that presented nothing, is a 401 rather than a panic. The chain is read once per connection, where the handshake is, and shared by reference across that connection's requests.
- `battletest/make-certs.sh` writes `client.pem` and `client-key.pem` off the existing CA, and `stranger.pem` and `stranger-key.pem` off a second one, which is what the mTLS tests need to tell a known client from an unknown one. The tests skip themselves when the files are missing, as the other TLS tests do.

### Changed

- `Server::listen_h3` is deprecated, and until it goes it runs the pair it tells you to write: a `SecureServer` on TCP and an `Http3Server` on UDP, on one address. Its TCP half was a hand-rolled `TcpListener` with none of the tuning either real listener has, and it was the one accept loop in the crate with no `header_read_timeout`, so nothing on it bounded a request head and a slowloris held a connection for as long as it liked. It now carries what the builder was given: the connection cap from `limits::default_total_connections`, the body limit, the body idle window, the 75 second head timeout, the 32 KiB read buffer cap, SO_REUSEPORT, per-core workers, the drain delay and the shutdown grace. It also serves **TLS** rather than cleartext, from the certificate `listen_h3` was handed, negotiating h2 or HTTP/1.1 over ALPN, so a caller that was speaking `http://` to that port moves to `https://`. Either half returning ends both, so a bind failure on either one is returned from `listen_h3` rather than logged from a spawned task while the call reports success. `tests/http3_tls.rs` holds a port without SO_REUSEPORT and gets an error back where it used to get a server that looked up, and completes a real handshake against the CA with ALPN landing on h2. The deprecation note and `docs/server.md` carry the two-listener form to use instead, which reaches `Http3Server::with_body_limit` and the rest of `SecureServer` that four positional arguments never could.
- `SecureServer::with_rustls_config` takes a `rustls::ServerConfig` the caller built, for what `TlsConfig` does not express: a client certificate verifier, SNI resolving to more than one certificate, a pinned cipher list. It and `with_tls` replace each other rather than combining. ALPN on an injected config is left alone when it names protocols and filled in from `with_http_version` when it is empty, so a config does not have to repeat the version choice.

- `tls-ring` and `tls-aws-lc` select the crypto provider, and only the one selected is compiled. `rustls`, `tokio-rustls` and `quinn` no longer name a provider in their own declarations: `tls-ring` turns on `rustls/ring`, `tokio-rustls/ring` and `quinn?/rustls-ring`, `tls-aws-lc` turns on the aws-lc-rs three, and `quinn` is `default-features = false` so its own `rustls-ring` default does not put ring back the moment `http3` is on, which also drops `platform-verifier` and the client-side root store an HTTP/3 listener has no use for. `cargo tree --edges normal` resolves ring alone for the default build, for `--no-default-features --features tls-ring` and for `--features http3`, and aws-lc-rs with aws-lc-sys and no ring for `--no-default-features --features tls-aws-lc` and for `--no-default-features --features http3,tls-aws-lc`. `tls-ring` joins `h1` in `default`, so a build that asks for nothing still serves HTTPS over ring and the static musl build the CLI ships still has no C toolchain in its way; aws-lc-rs means default features off, `--no-default-features --features h1,tls-aws-lc`. Cargo features add rather than replace, so naming `tls-aws-lc` with the defaults left on compiles both and chooses aws-lc-rs, which is the one case where two providers are in a build and the one `tls::default_provider()` exists to keep unambiguous. A build with neither feature has a rustls that cannot do a handshake, so it stops at a `compile_error!` naming both rather than at a missing module inside `default_provider`. CI checks each provider on its own, and `cargo test --no-default-features --features http3,tls-aws-lc --test http3_tls` passes against an aws-lc-rs-only graph.

- Connection state, the read buffer and the response write path were each sized for the largest thing they had ever held rather than the thing in hand. Every connection task carried hyper's per-connection state whether or not hyper served it, the read buffer opened at 8 KB before a byte arrived and then doubled its way up to a content-length it had already been told, a single-frame request body was copied out of the read buffer, and a response body was copied into the write buffer before the write. Measured against the same build with the same allocator: 20,000 idle connections cost 6,306 bytes each and now cost 1,799, so holding them is 36 MB where it was 126 MB; 1 MiB uploads peak at 128 MB against 364 MB and run at 20,485 requests a second against 16,168, because the copy is gone rather than in spite of it; a 16 KB JSON profile peaks at 155 MB against 249 MB and an async handler at 103 MB against 178 MB, both at unchanged throughput. Small-response throughput is unchanged at about 920,000 requests a second.

- `extract::Body<T>`, the request-body extractor, is now `extract::RawBody<T>`, and `Body` at the crate root means the response body type that every signature in this crate already uses. The two were different types sharing one name, and the collision was what a caller hit first: naming the body type in a handler gave "missing generics for struct `Body`", pointing at the extractor.


### Added

- `multipart`, behind the feature of the same name: a `Multipart` extractor for `multipart/form-data`, built on `multer`. Fields arrive one at a time and a field's bytes arrive in chunks, so an upload is never held whole unless the handler asks for it. `Field::save_in(dir)` streams straight to disk under a name with no directory component, `Field::save_to(path)` lets the application pick the path, and `Field::chunk` hands bytes on one at a time. `Field::text` and `Field::bytes` collect a field inside a visible bound. The server's `with_body_limit` governs the request as a whole and is counted as the body streams, so a chunked upload that declares no length is held to it; `Limits` adds a field count cap, a per-text-field cap and a per-file cap on top, defaulting to 1000 fields, 1 MiB and 32 MiB. `Field::file_name` is the raw name the client sent and is documented as untrusted; `Field::safe_file_name` reduces it to something that can only name a file, and `save_in` uses that and then checks the result is still inside the directory it was given.
- `Server::shutdown_timeout` and `SecureServer::shutdown_timeout`, 30 seconds by default, which is how long a shutdown waits for in-flight requests before closing them.
- `Server::reuse_port` and `SecureServer::reuse_port`, on by default, to share the listening address through SO_REUSEPORT. Turning it off makes a bind fail when something else already holds the port.
- `SecureServer::with_cors`, `with_body_idle_timeout`, `max_connections`, `reuse_port`, `drain_delay`, `raise_file_limit` and `shutdown_timeout`, so a TLS listener takes everything the cleartext one does.
- `error::client_message` and `error::error_body`, the one place that decides what a client is told about an error, and `error::in_development`, which says whether `TOXI_ENV` is set to `development`.
- `extract::BodyIdle`, a request extension carrying the body idle window, so the hyper paths enforce the limit the HTTP/1.1 codec already did.

### Fixed

- The derived connection cap still stopped at a flat 262,144 whatever the host could carry, and on the arena's held-connection profile that was the binding limit rather than memory. Measured with a million connections offered: toxi held 201,024 and the server's descriptor count peaked at 262,315, which is the cap plus its listeners; actix held 701,024 and axum the full 1,000,000. The same toxi binary with the cap lifted held 1,000,000 in both reps at 4,580 bytes a connection, against axum's 26,809, so the ceiling was costing roughly four fifths of the profile on a host whose two real inputs came out at 1,572,672 descriptors and about 1.8 million by memory. Memory is the ceiling now and there is nothing above it: a flat limit on top of the memory term only ever overrides a host that genuinely has the room. A host that cannot be read for memory still falls back to 16,384.


- The derived connection cap stopped at 16,384 however much the host could carry, and that figure was the binding limit rather than the descriptor budget it was meant to back off from. Measured against competitors on a 16 core box with 55 GiB free: a profile holding 32,000 connections saw toxi accept 16,672 and 16,732 while ntex, actix and axum all accepted 32,000, and toxi served 213,974 requests a second against ntex's 534,962. The flat ceiling came from an estimate of about 10 KB resident per connection; measured, an accepted HTTP/1.1 connection costs 4,236 bytes, so 16,384 was holding a server to roughly 69 MB. The cap is now the smaller of what descriptors allow and what memory allows, where memory allows a quarter of `MemAvailable` at 8 KiB a connection, which is the measured cost doubled so it is wrong in the safe direction. On that same box it derives 262,144; on a 1 GiB container it derives 32,768; with no `/proc/meminfo` to read it falls back to the old 16,384. It is settled once at startup, because a ceiling that moves with a transient memory reading is worse than one that is slightly stale.


- The connection cap applied to the whole process what was meant to be one worker's share of it, so a multi-worker server stopped accepting at a fraction of its ceiling. `default_max_connections` divides the descriptor budget by the worker count and is documented as a per-worker figure, but the workers share a single semaphore, so the process ceiling was the per-worker figure rather than the sum. On an 8 worker box the 16,384 ceiling became roughly 2,048: measured at 4096 concurrent connections, 208k requests a second with about 2,100 connections established and a read error on every request, against 846k with all 4,096 established and no errors before the division was introduced. Raising `TOKIO_WORKER_THREADS` did not move the plateau, because more workers divided the same budget further. The servers now take `limits::default_total_connections`, which is the undivided figure, and `default_max_connections` stays for anyone sizing a single worker.

- An HTTP/3 listener panicked on the line that built its TLS config whenever `tls-aws-lc` was on. `create_tls_config` and `Server::listen_http3` let rustls infer the crypto provider from crate features, and `tls-aws-lc` leaves both aws-lc-rs and ring enabled, which rustls refuses to choose between: "Could not automatically determine the process-level CryptoProvider from Rustls crate features". The rest of the crate already names the provider through `tls::default_provider`; these two now do as well. `cargo test --no-default-features --features http3,tls-aws-lc --test http3_tls` covers it, and CI runs that combination.

- The HTTP/1.1 codec collected every response body into memory before it wrote the status line, so a streamed body reached the client only once it had ended and an endless one never reached it at all. Server-sent events, long polling and progress streams returned nothing: measured on an event stream, zero bytes in 30 seconds, not even the status line. A 444 MB export took the process from 11 MB to 1.87 GB of resident memory, because the body was held once in the collect buffer and again in the connection's write buffer, and one unauthenticated request was enough. Bodies already in hand still go out in one write with a content-length, which is nearly every response and is unchanged; a body still being produced is framed as chunks, with the head flushed before the first frame is asked for. The same export now peaks at 9.8 MB and a slow reader holds the producer back. HTTP/1.0 peers, which cannot read chunks, get the bytes raw and the connection closed to delimit them.
- Graceful shutdown waited a fixed three seconds and then returned, whatever was still running. A slow upload with SIGTERM sent 1.5 seconds in got a broken pipe at t=5.0s with no response, not even a 503, and every rolling deploy dropped whatever was in flight. The listener now closes the moment the signal arrives, every live connection is told to finish its current exchange and stop, and the loop waits for the last one to finish before returning. The same upload now gets a complete `200 OK` and the process exits when the request does. Whatever is still running at `shutdown_timeout` is closed, and that is logged.
- `Server::workers(1)` bound without SO_REUSEPORT, so a restart could not rebind while the process it replaced was letting go: 13 of 20 restarts hit `AddrInUse` at one worker against 0 of 20 at four or more. `default_workers()` is `available_parallelism()`, which is 1 on a single-vCPU container, so the restart-hostile configuration was the default on the most common small deployment and nobody chose it. Every listener now takes SO_REUSEPORT, and binding a port another socket already holds is logged, which is the signal an exclusive bind used to give. 0 of 20 at every worker count after.
- A 500 answered over HTTP/2 was a debug HTML page while the same 500 over HTTP/1.1 was compact JSON, because the two paths rendered errors in different places. Both now go through `error::error_body`.
- `WebSocketUpgrade` refused `Upgrade: WebSocket` with a 400. RFC 6455 makes the token case-insensitive and real clients send the capitalised form.
- Out-of-descriptor accept errors were logged unthrottled: 347 ERROR lines in a few seconds at a 256 descriptor limit, which buries the incident the log is reporting. One line a second now, process-wide, carrying the number suppressed since the last. The same flood produces 4 lines.
- `SecureServer` handled no shutdown signal, so a TLS listener was never drained on SIGTERM. It now drains the same way the cleartext one does.
- `SecureServer` wrote to stdout and stderr with `println!` and `eprintln!`, so a TLS listener's output ignored `RUST_LOG` and could not be turned down or redirected. It logs.

### Security

- A 5xx body carried the internal error string. With the database down the response was `{"error":"Internal server error: error communicating with database: No route to host (os error 113)"}`, handing an unauthenticated caller the backend's reachability, the driver in use and the shape of the deployment. A 5xx now carries the status and nothing else unless `TOXI_ENV=development`; the detail goes to the log, where it already went. A 4xx keeps its message, because the caller is the one who has to act on it.

### Added

- `client`, behind the feature of the same name: an HTTP client, so a service that calls another service does not have to bring its own stack. It is hyper's pooled client on the hyper the server already runs on, and it carries the same `Body` type, so a handler can hand an incoming body to an outbound call and a proxy passes one through without a copy. Connection pooling and keep-alive, HTTP/1.1 and HTTP/2 by ALPN, TLS from the same rustls stack `TlsConfig` uses rather than a second implementation, and streaming request and response bodies. A deadline is on by default: thirty seconds on the whole exchange and five on the connect, with `RequestBuilder::timeout` per call and `no_timeout` for the cases that genuinely have no bound. `ClientTls` adds a private CA or a client certificate for mTLS. The feature is off by default and brings `webpki-roots` and hyper-util's client half with it, so a build that does not ask for it is unchanged.
- `ClientResponse::into_bounded_body`, which puts what is left of the call's deadline on a body the caller streams on rather than buffers. The buffered readers get the deadline for nothing, because they are one timeout around a collect; a stream needs a wrapper and the wrapper costs an allocation, so it is a call rather than the default. A body that runs out of deadline fails, which is a truncated transfer on the wire, rather than hanging.
- A `ClientError` converts into the matching `Error`, and a status a downstream returned is not passed on as this service's own: a 5xx from it is a `ServiceUnavailable`, a 4xx is an `InternalServerError`, because a 4xx from a dependency means this process called it wrong rather than the caller doing anything wrong, and the message names an internal host that a 4xx body would have shown them. A handler that knows better matches on `ClientError::Status` and decides for itself.
- `client::RetryPolicy`, off unless configured, and narrow when it is: a refused connection, an idempotent method, a body that is in memory and can be sent again. A connect timeout, every response status, POST and PATCH and a streamed body each take an explicit call to include, because each one is a way to turn a slow downstream into a dead one. Exponential backoff with full jitter, and `budget(ratio)` caps retries at a fraction of the calls made so an outage does not triple the traffic arriving at it. A call that ran out of its deadline is never retried, whatever the policy says.
- `client::CircuitBreaker`, off unless configured: a per-host breaker that opens after a run of failures, refuses calls without sending them while it is open, and lets one probe through after the cooldown. Share one between the clients that talk to the same hosts.
- `deadline`, always compiled and about ninety lines: `DEADLINE_HEADER`, `encode_timeout`, `parse_timeout` and `remaining_from_headers`. One header, `grpc-timeout`, carries a deadline across a hop whatever the protocol under it. gRPC defined it and every gRPC server already honours it, and a mesh is rarely all one protocol: an HTTP gateway in front of a gRPC service has the same deadline to pass on and nothing else standard to pass it in. A server that does not know the header ignores it.
- The HTTP client sends the deadline it is working to, so the callee stops when the caller does. Measured on a three service mesh: an edge with a 1500 ms deadline on its HTTP hop, in front of a service whose own gRPC client is configured for 30 s, and the service two hops in now sees 1499 ms where it saw 30000 ms. The inner call gives up at 1.5 s instead of spending another 28.5 s on an answer nobody is waiting for. `ClientBuilder::no_deadline_propagation` turns it off for a third party that would rather not see the header.
- `GrpcContext::from_request` and `GrpcContext::with_timeout`, so a service that is HTTP in front and gRPC behind can read the deadline off the request it is serving and pass it on, and so the edge of a mesh can start one.
- `grpc::unary_ctx` and `grpc::GrpcContext`, for a gRPC handler that has to call something itself. The context carries the metadata the call arrived with and what is left of the caller's deadline, and `ctx.outgoing()` is the metadata for the next hop with the remaining deadline already in it.
- `grpc-timeout` on both halves. `GrpcClient` sends the deadline it is working to, and takes the shorter of its own and one inherited through metadata, so a deadline only ever tightens as it travels and no hop can extend one set in front of it. A gRPC handler is bounded by the deadline the call carried and answers `grpc-status: 4` when it runs out, so a timeout at the edge stops the work three services in instead of leaving it running for an answer nobody is waiting for. `grpc::encode_timeout` and `grpc::parse_timeout` are public for anyone framing their own calls.
- `grpc::health`, the `grpc.health.v1.Health/Check` service every load balancer and sidecar asks for. `HealthRegistry::handler()` plugs into `router.post(health::CHECK, ...)`, `set_all_not_serving()` is what SIGTERM should call before a drain, and `GrpcClient::health_check` is the calling half. An unregistered service name answers `SERVICE_UNKNOWN` rather than claiming health.
- `grpc::code` gained `CANCELLED`, `DEADLINE_EXCEEDED`, `PERMISSION_DENIED`, `RESOURCE_EXHAUSTED` and `UNAUTHENTICATED`, and a status that comes back in one of them now maps to the matching `Error` instead of collapsing into `InternalServerError`.
- `tls::default_provider`, the one place the rustls crypto provider is chosen and installed, now shared by the server and the client rather than built twice.
- `grpc::GrpcClient`, so the `grpc` feature is a transport and not just a server. A service that serves gRPC is usually calling one, and until now the calling half had to come from outside the framework. Plaintext HTTP/2 with the connection kept and multiplexed, a ten second deadline by default because a call with none can hang a request until the socket notices, and `unary_with` takes metadata so a request id crosses the hop. A gRPC status comes back as the matching `Error`, so `grpc-status: 5` is a `NotFound` the caller can match on.
- `Server::drain_delay`, which keeps accepting for a given time after SIGTERM before the listener closes. Behind a load balancer the signal and the endpoint leaving rotation do not happen at the same instant, and whatever arrives in between has to land somewhere: with a readiness endpoint that starts failing on the signal, this is the difference between a clean rolling restart and a handful of refused connections. Zero by default, so nothing changes for anyone who does not ask.
- `Response::with_status`, for a deliberate non-2xx that is not a failure. A readiness endpoint answering 503 while an instance drains was only expressible as an `Error`, which logs it at ERROR and replaces the body.
- `serverless`, behind the `lambda` feature: an AWS Lambda custom runtime. `serverless::serve(router)` polls the runtime API and routes each invocation through the same `Router` a server uses, so one set of handlers answers API Gateway payload format 2.0, format 1.0, a Function URL and an ALB target. `serverless::serve_events(f)` does the same for the triggers that carry no HTTP: SQS, EventBridge, a schedule. `serverless::in_lambda()` says which world the process is in. The runtime API client is about two hundred lines of HTTP/1.1 over tokio with a kept-warm connection, so the feature adds no dependency that was not already in the tree. Set-Cookie is carried in the v2 `cookies` list rather than folded into one header, binary bodies go out base64 by content type, a reply over Lambda's 6 MB limit is refused rather than truncated, and a handler error becomes a status code while a runtime failure becomes a function error.

### Fixed

- A gRPC handler returning any `Error` answered `grpc-status: 13` with the error's own text in `grpc-message`, so a `NotFound` was indistinguishable from a crash and an internal message crossed the wire. Reproduced with a handler returning `Error::InternalServerError("pool timed out on postgres://catalog:hunter2@db:5432/shop")`: the caller got the connection string. The status now follows the error, and only the errors the caller caused carry their message.
- A connection accepted after the shutdown signal was handed a receiver that had already observed it, so it would never be told to finish. Reachable only with a drain delay, which is new, but the clone was wrong either way.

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

