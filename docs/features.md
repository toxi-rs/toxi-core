# Feature flags

The default features are `h1` and `tls-ring`. That gives you the router, the
extractors, HTTP/1.1 and HTTP/2, TLS, and the `trace` and `deadline`
modules. Everything else is opt-in.

| Feature | Default | What it adds |
| --- | --- | --- |
| `h1` | yes | Toxi's own HTTP/1.1 parser |
| `tls-ring` | yes | TLS with the ring crypto provider |
| `tls-aws-lc` | no | TLS with the aws-lc-rs crypto provider |
| `ws` | no | WebSocket messages |
| `grpc` | no | gRPC client and server, reflection, health |
| `multipart` | no | Streamed `multipart/form-data` uploads |
| `client` | no | A pooled HTTP client |
| `lambda` | no | AWS Lambda custom runtime |
| `serverless` | no | Vercel Functions runtime |
| `idle-exit` | no | `Server::exit_when_idle` |
| `http3` | no | HTTP/3 over QUIC |
| `webtransport` | no | WebTransport sessions on HTTP/3 (turns on `http3`) |
| `acme` | no | Automatic HTTPS from Let's Encrypt or any ACME directory |

```toml
toxi-core = { version = "4", features = ["ws", "multipart", "client"] }
```

## h1

Toxi's own HTTP/1.1 parser. HTTP/2 and upgrade requests (such as WebSocket)
are always handled by hyper, so they work the same whether `h1` is on or
off. With `h1` off, hyper serves HTTP/1.1 too.

## ws

Adds `ws::WebSocket` and its message type. Without it,
`WebSocketUpgrade` still completes the handshake and gives you the raw
upgraded connection. See [websocket.md](websocket.md).

## grpc

gRPC on the server's HTTP/2: all four call shapes as client and server,
server reflection and the standard health service. Messages are encoded
with `prost`. See [grpc.md](grpc.md).

## multipart

Streams `multipart/form-data` uploads field by field, so large uploads are
not held in memory unless you ask. Includes `Field::save_in` and
`Field::save_to` for writing to disk. See [multipart.md](multipart.md).

## client

A pooled HTTP client that uses the same `Body` type as the server, so a
proxy can pass a request body straight through. See [client.md](client.md).

## lambda

Runs your `Router` as an AWS Lambda function using the custom runtime API.
Adds no extra dependencies. See [lambda.md](lambda.md).

## serverless

Runs your `Router` as a Vercel Function, which is billed only while it
answers a request. Adds no extra dependencies. See [vercel.md](vercel.md).

## idle-exit

Adds `Server::exit_when_idle(after)`: the server shuts down gracefully once
no request has been in flight for `after`. A request counts until its
response is fully sent. Use it on hosts that stop a machine when its
process exits and start it again on the next request, such as Fly.io with
`auto_start_machines = true`, so an idle app costs nothing.

```rust,no_run
# #[cfg(feature = "idle-exit")]
# async fn example(router: toxi_core::Router) -> toxi_core::Result<()> {
toxi_core::Server::new(router)
    .exit_when_idle(std::time::Duration::from_secs(300))
    .listen("0.0.0.0:8080")
    .await
# }
```

## http3

HTTP/3 over QUIC using `quinn` and `h3`. It adds a fair number of
dependencies, so it is not part of the facade's `full` feature.

It shuts down gracefully and takes a connection cap. Current limits: one
UDP socket per listener, and request and response bodies are buffered
rather than streamed. See [server.md](server.md#http3) for how to run it.

## webtransport

WebTransport sessions on the HTTP/3 server: streams in both directions and
datagrams, using `h3-webtransport`. Turns on `http3`. See
[webtransport.md](webtransport.md).

## acme

`SecureServer::auto_tls` gets a certificate from Let's Encrypt (or any ACME
directory), caches it on disk and renews it in the background. It uses
`instant-acme` for the protocol and `rcgen` for keys, both on the same
crypto provider as the rest of TLS, so it works with `tls-ring` and
`tls-aws-lc`. See [acme.md](acme.md).

## tls-ring and tls-aws-lc

These choose the crypto provider for TLS. Exactly one should be on, and a
build with neither will not compile.

`tls-ring` is on by default. ring builds anywhere with no C toolchain.
aws-lc-rs is faster at AES-GCM but needs cmake and a C compiler. To use it,
turn default features off:

```toml
toxi-core = { version = "4", default-features = false, features = ["h1", "tls-aws-lc"] }
```

If you leave defaults on and also enable `tls-aws-lc`, both providers are
compiled and aws-lc-rs is used.

Everything in this crate gets its provider from `tls::default_provider()`:

```rust
use std::sync::Arc;
use rustls::crypto::CryptoProvider;
use toxi_core::tls::default_provider;

let provider: Arc<CryptoProvider> = default_provider();
assert!(!provider.cipher_suites.is_empty());
```

It returns aws-lc-rs when `tls-aws-lc` is on and ring otherwise, and
installs it as the process default. Calling it more than once is fine.

If you build a rustls config yourself, start from that provider so your
code keeps working when both providers end up in the build:

```rust,no_run
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use toxi_core::tls::default_provider;

# fn example(
#     certs: Vec<CertificateDer<'static>>,
#     key: PrivateKeyDer<'static>,
# ) -> Result<(), Box<dyn std::error::Error>> {
let config = rustls::ServerConfig::builder_with_provider(default_provider())
    .with_safe_default_protocol_versions()?
    .with_no_client_auth()
    .with_single_cert(certs, key)?;
# let _ = config;
# Ok(())
# }
```

Calling `default_provider()` once at startup also works, since it installs
the provider that plain `ServerConfig::builder()` calls pick up.
