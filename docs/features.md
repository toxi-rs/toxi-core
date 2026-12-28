# Feature flags

`default = ["h1", "tls-ring"]`. Everything else is off, so a build that asks
for nothing is a router, the extractors, Toxi's own HTTP/1.1 codec, hyper
behind it for HTTP/2 and upgrades, TLS over ring, and the always-compiled
`trace` and `deadline` modules.

| Feature | On by default | Pulls in | Crates added |
| --- | --- | --- | --- |
| `h1` | yes | `httparse` | base |
| `ws` | no | `tokio-tungstenite` | +13 |
| `grpc` | no | `prost`, `hyper/client`, `webpki-roots` | +9 |
| `multipart` | no | `multer`, `tokio/fs` | +8 |
| `client` | no | `hyper/client`, `hyper-util/client`, `hyper-util/client-legacy`, `webpki-roots` | +4 |
| `lambda` | no | `httparse` | +0 |
| `http3` | no | `h3`, `quinn`, `h3-quinn` | +26 |
| `tls-ring` | yes | `rustls/ring`, `tokio-rustls/ring`, `quinn?/rustls-ring` | base |
| `tls-aws-lc` | no | `rustls/aws-lc-rs`, `tokio-rustls/aws-lc-rs`, `quinn?/rustls-aws-lc-rs` | +2, ring out |

The crate counts are unique normal dependencies over the 87 a default build
resolves, from `cargo tree --edges normal`. All five shipping features
together come to 117.

## h1

Toxi's own HTTP/1.1 codec, in `src/server/h1/`. Connection buffers live for
the connection rather than the request, a request body that arrives in one
frame is handed to the handler without a copy, and a response body already
in hand goes out in one write.

Turning it off is supported and costs nothing but speed: hyper then serves
everything. Even with it on, hyper gets any connection the codec does not
want, which is an HTTP/2 preface or any request carrying `Upgrade`, with
the bytes already read replayed into it. So HTTP/2 and WebSocket work the
same either way.

`httparse` is the only dependency, and `lambda` shares it.

## ws

WebSocket frames on top of the upgrade that `WebSocketUpgrade` already
performs. Without the feature, `WebSocketUpgrade` still exists and still
completes the handshake, handing the handler a raw `hyper::upgrade::Upgraded`;
`ws` is what adds `ws::WebSocket` and the message type on top of it.

See [docs/websocket.md](websocket.md).

## grpc

gRPC framing, status trailers, all four call shapes on both halves, server
reflection and the health service, over the HTTP/2 the server already
serves. No tonic and no second HTTP stack.

It brings `prost` for message encoding, and hyper's client half plus the
Mozilla root set because a service that serves gRPC is usually calling one,
often over TLS.

See [docs/grpc.md](grpc.md).

## multipart

`multipart/form-data` uploads through `multer`, streamed field by field so
an upload is never held whole unless the handler asks for it. `tokio/fs`
comes with it, for `Field::save_in` and `Field::save_to`.

See [docs/multipart.md](multipart.md).

## client

A pooled HTTP client on the same hyper the server runs on, carrying the same
`Body` type, so a proxy hands an incoming body to an outbound call without a
copy. It is the cheapest of the optional features because almost everything
it needs is already in the tree.

See [docs/client.md](client.md).

## lambda

An AWS Lambda custom runtime. The runtime API client is HTTP/1.1 over tokio
with a kept-warm connection, written against `httparse`, which `h1` already
uses, so the feature adds no dependency at all.

See [docs/lambda.md](lambda.md).

## http3

HTTP/3 over QUIC, through `quinn` and `h3`. It is the expensive one: 26
crates, including `quinn`, `h3`, `h3-quinn` and their transport stack, which
is why it is not in the facade's `full` either.

It works, and it is not finished. One `quinn::Endpoint` means one UDP
socket with none of the SO_REUSEPORT fan out the TCP paths have; there is
no graceful shutdown and no GOAWAY; there is no connection cap; bodies and
responses are buffered rather than streamed; there is no h3spec coverage;
and there is no 0-RTT or datagram support, with quinn's transport
parameters left at their defaults.

[docs/server.md](server.md) has the whole list, and the two-listener shape
to write out instead of the deprecated `Server::listen_h3`.

## tls-ring and tls-aws-lc

These pick the rustls crypto provider. One of the two has to be on:
`rustls` is a non-optional dependency and a rustls with no provider is a
rustls that cannot do a handshake, so a build with neither stops at a
`compile_error!` naming both.

`tls-ring` is in `default`. Neither provider is named in the `rustls`,
`tokio-rustls` or `quinn` declarations, so the one in the feature list is
the one that gets compiled:

```text
cargo tree --edges normal                                              ring
cargo tree --edges normal --no-default-features --features tls-ring    ring
cargo tree --edges normal --no-default-features --features tls-aws-lc  aws-lc-rs, aws-lc-sys
cargo tree --edges normal --features http3                             ring
cargo tree --edges normal --no-default-features --features http3,tls-aws-lc  aws-lc-rs, aws-lc-sys
```

aws-lc-rs therefore means default features off:

```text
cargo build --no-default-features --features h1,tls-aws-lc
```

Cargo features are additive, so naming `tls-aws-lc` with defaults left on
turns both on rather than swapping one for the other. That build works,
aws-lc-rs is the one chosen, and ring is compiled beside it for nothing.
Two providers in a build is also the case where rustls cannot work out a
process-level provider from crate features and panics with "Could not
automatically determine the process-level CryptoProvider from Rustls crate
features" for any config built without naming one.

So the crate never lets it infer. `tls::default_provider()` is the one place
the choice is made:

```rust
use std::sync::Arc;
use rustls::crypto::CryptoProvider;
use toxi_core::tls::default_provider;

let provider: Arc<CryptoProvider> = default_provider();
assert!(!provider.cipher_suites.is_empty());
```

It returns aws-lc-rs when `tls-aws-lc` is on and ring otherwise, installs it
as the process default on the way past, and is idempotent, so a repeated
install from another crate is ignored. `TlsConfig`, `SecureServer`, the HTTP
client, the gRPC client and the HTTP/3 listener all go through it.

**A caller has to name the provider themselves** whenever they build a
rustls config by hand rather than through `TlsConfig`, which means every
`ServerConfig::builder()` or `ClientConfig::builder()` written outside this
crate. Either start from the provider:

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

or call `default_provider()` once at startup and let the install it performs
cover the plain `builder()` calls that follow. A build carrying one provider
needs neither, because one provider is unambiguous, but code written that
way starts panicking the day a second one joins the graph.

`quinn` is declared `default-features = false` for the same reason: its
defaults carry `rustls-ring`, which would put ring in an aws-lc-rs build the
moment `http3` was on. Dropping them also drops `platform-verifier`, a
client-side root store an HTTP/3 listener has no use for.

Trade: ring builds anywhere with no C toolchain, which is why it is the
default and why the CLI's static musl build works. aws-lc-rs is quicker at
AES-GCM, which shows on TLS-heavy loads, and it wants cmake and a C
compiler.

## Combinations CI holds

From `.github/workflows/ci.yml`:

```text
cargo check --all-targets
cargo check --all-targets --no-default-features --features tls-ring
cargo check --all-targets --no-default-features --features tls-aws-lc
cargo check --all-targets --features ws,grpc,multipart,client,lambda
cargo test --features ws,grpc,multipart,client,lambda
cargo test --no-default-features --features http3,tls-aws-lc --test http3_tls
```

The last one is the one where rustls, tokio-rustls and quinn all have to
agree on aws-lc-rs, and an HTTP/3 listener is what touches all three.

A note on `--all-targets`: the dev-dependency `reqwest` is declared with
`rustls-tls`, which asks for ring on its own account. Feature unification
puts ring back in a test build of the aws-lc-rs combination. The library
build, which is what a dependent resolves, carries one provider.
