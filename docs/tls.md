# TLS

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

`toxi_core::tls` is always compiled. No feature beyond the crypto provider
is needed to serve HTTPS, because rustls is not an optional dependency.
`tls-ring` is in the default feature set and `tls-aws-lc` is the other
choice; a build with neither stops at a `compile_error!`. See
[docs/features.md](features.md) for what each resolves.

## SecureServer

```rust,ignore
impl<S> SecureServer<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    pub fn new(service: S) -> Self;
    pub fn with_tls(self, tls_config: TlsConfig) -> Self;
    pub fn with_rustls_config(self, config: rustls::ServerConfig) -> Self;
    pub fn with_http_version(self, version: HttpVersion) -> Self;
    pub fn with_workers(self, count: usize) -> Self;
    pub fn with_body_limit(self, max_bytes: usize) -> Self;
    pub fn with_body_idle_timeout(self, idle: Duration) -> Self;
    pub fn with_head_timeout(self, total: Duration) -> Self;
    pub fn with_cors(self, cors_config: CorsConfig) -> Self;
    pub fn max_connections(self, total: usize) -> Self;
    pub fn raise_file_limit(self, raise: bool) -> Self;
    pub fn reuse_port(self, share: bool) -> Self;
    pub fn drain_delay(self, delay: Duration) -> Self;
    pub fn shutdown_timeout(self, grace: Duration) -> Self;
    pub async fn listen(self, addr: SocketAddr) -> Result<()>;
}
```

```rust,no_run
use std::net::SocketAddr;
use toxi_core::tls::{SecureServer, TlsConfig};
use toxi_core::{HttpVersion, Response, Result, Router};

async fn hello() -> Result<Response> { Ok(Response::text("hi")) }

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/", hello);

    let addr: SocketAddr = "0.0.0.0:8443".parse().unwrap();
    SecureServer::new(router)
        .with_tls(TlsConfig::new("cert.pem", "key.pem"))
        .with_http_version(HttpVersion::Auto)
        .listen(addr)
        .await
}
```

`listen` takes a `SocketAddr` rather than `impl ListenAddr`, so a bare port
or a string has to be parsed first. That is the one place the TLS listener
differs from `Server::listen` at the call site.

`with_rustls_config` is the escape hatch for anything `TlsConfig` does not
express: a client certificate verifier, SNI resolving to more than one
certificate, a pinned cipher list. It and `with_tls` replace each other
rather than combining, and the last one called wins. ALPN on an injected
config is left alone when it names protocols and filled in from
`with_http_version` when it is empty.

It is the only entry point. `SecureServer` with no `with_tls` call does not
fail: it falls through to serving cleartext on the same address and logs
that it is doing so, which is what a process fronted by a TLS-terminating
proxy wants.

| Setting | Default |
| --- | --- |
| TLS | none, falls back to cleartext |
| HTTP version | `HttpVersion::Auto` |
| workers | one per core, per listener |
| body limit | 10 MB |
| body idle timeout | 30 s |
| CORS | none |
| `max_connections` | derived, see [docs/server.md](server.md) |
| `raise_file_limit` | on |
| `reuse_port` | on |
| `drain_delay` | zero |
| `shutdown_timeout` | 30 s |

`HttpVersion::Auto` is the default here even though the enum's own default
is `Http1`, because a TLS listener can negotiate.

`with_workers(0)`, `max_connections(0)` and a zero body idle timeout are
each clamped to the smallest meaningful value rather than meaning
unlimited.

Everything the cleartext listener does operationally, the TLS one does the
same way: one accept loop per core over SO_REUSEPORT with a current-thread
runtime behind each, a 1024 backlog, `TCP_NODELAY` on every accepted
socket, EMFILE survived with a 100 ms pause and a throttled log line, one
shared connection semaphore sized to the whole process, and the same
drain. Per connection it takes a 32 KiB read buffer cap, the head timeout
from `with_head_timeout`, 75 seconds by default, hyper upgrades, and HTTP/2 windows of 256 KiB per stream and 1 MiB
per connection with a 30 second keepalive interval and a 20 second
keepalive timeout.

## ALPN

| `HttpVersion` | Advertised |
| --- | --- |
| `Http1` | `http/1.1` |
| `Http2` | `h2` |
| `Auto` | `h2`, `http/1.1`, in that order |

A listener advertises what it actually serves and nothing else. An h2-only
client against an `Http1` listener is refused at the handshake with
`NoApplicationProtocol` rather than handed an HTTP/1.1 connection it cannot
use. On an `Auto` listener the negotiated protocol decides the connection:
`h2` gets HTTP/2, anything else including no ALPN at all gets HTTP/1.1.

`TlsConfig` on its own:

```rust,ignore
pub fn new(cert_path: impl Into<String>, key_path: impl Into<String>) -> Self;
pub fn require_client_auth(self, ca_path: impl Into<String>) -> Self;
pub fn request_client_auth(self, ca_path: impl Into<String>) -> Self;
pub fn load_config(&self) -> Result<ServerConfig>;                              // h2, http/1.1
pub fn load_config_with_alpn(&self, enable_alpn: bool) -> Result<ServerConfig>;
pub fn load_config_for_protocols(&self, protocols: &[&[u8]]) -> Result<ServerConfig>;
```

`load_config_with_alpn(false)` advertises nothing, which an h2 client
refuses outright. Reach for `load_config_for_protocols` when the listener
is not one of the three `HttpVersion` shapes.

## Certificates and keys

Both are read from the paths `TlsConfig::new` was given, at `listen` time.
A bad file is an `Error::InternalServerError` returned from `listen` before
anything binds, never a panic.

The certificate file may hold a full chain: every `CERTIFICATE` block is
collected in file order, leaf first.

The key file may be PKCS#1 (`BEGIN RSA PRIVATE KEY`), PKCS#8 (`BEGIN
PRIVATE KEY`) or SEC1 (`BEGIN EC PRIVATE KEY`). The first key of any of
those three kinds wins, and anything else in the file is skipped, so a
combined certificate and key file works.

A readable file with no certificate in it is not caught at load; the
failure surfaces from rustls as "Failed to parse cert" or the equivalent
from `with_single_cert`.

The HTTP/3 path is narrower: it takes PEM **text** rather than paths, and
it reads PKCS#8 keys only. A key that works with `TlsConfig` can fail there
with "No private keys found".

## Client certificates

```rust,no_run
use std::net::SocketAddr;
use toxi_core::tls::{PeerIdentity, SecureServer, TlsConfig};
use toxi_core::{Response, Result, Router};

async fn whoami(peer: PeerIdentity) -> Result<Response> {
    Ok(Response::text(peer.common_name().unwrap_or_default()))
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/whoami", whoami);

    let addr: SocketAddr = "0.0.0.0:8443".parse().unwrap();
    SecureServer::new(router)
        .with_tls(
            TlsConfig::new("cert.pem", "key.pem")
                .require_client_auth("client-ca.pem"),
        )
        .listen(addr)
        .await
}
```

`require_client_auth(ca_path)` refuses the handshake when the client
presents no certificate, or one that chain does not sign.
`request_client_auth(ca_path)` asks for one and serves the client either
way, so the listener is "anonymous or known" rather than "anything goes":
a certificate that is presented still has to come off that CA.

The trust root is the whole of the decision, so keep it to the issuers
that should be able to reach this listener. The public roots there would
admit anyone holding any certificate.

| Client | `require_client_auth` | `request_client_auth` | neither |
| --- | --- | --- | --- |
| no certificate | `CertificateRequired` alert | served, no `PeerIdentity` | served |
| signed by the CA | served, `PeerIdentity` | served, `PeerIdentity` | served, not asked for |
| signed by another CA | `UnknownCA` alert | `UnknownCA` alert | served, not asked for |

### Reading the peer

```rust,ignore
pub struct PeerIdentity { /* ... */ }

impl PeerIdentity {
    pub fn chain(&self) -> &[CertificateDer<'static>];   // leaf first
    pub fn leaf(&self) -> &CertificateDer<'static>;
    pub fn common_name(&self) -> Option<String>;
}
```

`PeerIdentity` is a `FromRequest` extractor, so a handler takes it as an
argument, and it is in the request extensions under its own type for
middleware. It is there only when the handshake verified a certificate,
so extracting it on a listener with no client auth, on a cleartext
listener, or on an optional-auth connection from a client that presented
nothing, is a `401` rather than a panic.

`common_name` walks the leaf to the subject field and reads the CN from
it, structurally rather than by searching for the OID, so the issuer's CN
a few fields earlier is not mistaken for it. It answers `None` for a
subject with no CN and for a CN stored as a BMPString. Anything beyond
that, SANs, extensions, validity dates, is the application's to parse off
`leaf()` with whichever X.509 crate it already carries: this crate does
not add one.

A CN is a label. What makes it worth trusting is the CA that signed it,
which is why the trust root rather than the name is the setting that
matters.

### The client side

`ClientTls::client_auth_pem(cert, key)` attaches a chain and key for a
server to ask for, and both the HTTP client and the gRPC client take a
`ClientTls`. See [docs/client.md](client.md).

### Everything else

`Http3Server` and `create_tls_config` still build `with_no_client_auth`,
so mTLS is TCP only. Over HTTP/3, hand `Http3Server::listen` a
`rustls::ServerConfig` you built yourself.

## The crypto provider

```rust
use std::sync::Arc;
use rustls::crypto::CryptoProvider;

let provider: Arc<CryptoProvider> = toxi_core::tls::default_provider();
assert!(!provider.cipher_suites.is_empty());
```

One place, one decision: aws-lc-rs when `tls-aws-lc` is on, ring
otherwise. It installs the result as the process default on the way past,
and the install is idempotent, so a repeated one from this crate or another
is ignored rather than failing.

Only the provider named in the feature list is compiled, so aws-lc-rs means
`--no-default-features --features h1,tls-aws-lc`. Cargo features add rather
than replace, so naming `tls-aws-lc` with the defaults left on compiles ring
beside it and chooses aws-lc-rs.

Every rustls config in the crate goes through it: `TlsConfig`, `ClientTls`,
`Server::listen_h3` and the HTTP/3 server's own `create_tls_config`.

Code outside the crate that builds a rustls config by hand has to name the
provider too, or rustls panics with "Could not automatically determine the
process-level CryptoProvider from Rustls crate features" as soon as a second
provider joins the build, from `tls-aws-lc` on top of the defaults or from
another crate in the graph:

```rust,no_run
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

# fn example(
#     certs: Vec<CertificateDer<'static>>,
#     key: PrivateKeyDer<'static>,
# ) -> Result<(), Box<dyn std::error::Error>> {
let config = rustls::ServerConfig::builder_with_provider(toxi_core::tls::default_provider())
    .with_safe_default_protocol_versions()?
    .with_no_client_auth()
    .with_single_cert(certs, key)?;
# let _ = config;
# Ok(())
# }
```

Calling `default_provider()` once at startup also covers the plain
`builder()` calls that follow, through the install it performs, but the
explicit form is what the crate uses everywhere and what survives someone
reordering startup.
