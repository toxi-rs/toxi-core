# TLS

HTTPS works with the default features. TLS uses ring unless you choose
aws-lc-rs; see [features.md](features.md#tls-ring-and-tls-aws-lc).

## Serving HTTPS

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

`SecureServer::listen` takes a `SocketAddr`, so parse strings first.

`SecureServer` has the same settings as `Server`: `with_workers`,
`with_body_limit`, `with_body_idle_timeout`, `with_head_timeout`,
`with_cors`, `max_connections`, `raise_file_limit`, `reuse_port`,
`drain_delay` and `shutdown_timeout`. See [server.md](server.md). Its HTTP
version defaults to `Auto`, which offers HTTP/2 and HTTP/1.1.

If you never call `with_tls`, the server serves plain HTTP and logs that it
is doing so. That suits running behind a proxy that handles TLS.

To use a rustls config you built yourself (for SNI with several
certificates, a custom client verifier, or a fixed cipher list), call
`with_rustls_config` instead of `with_tls`. If its ALPN list is empty, it
is filled in from the HTTP version.

## Certificates from Let's Encrypt

With the `acme` feature, `auto_tls` gets a certificate for you and keeps
it renewed:

```rust,ignore
SecureServer::new(router)
    .auto_tls(AutoTls::new(["example.com"]).contact("admin@example.com"))
    .listen("0.0.0.0:443".parse().unwrap())
    .await
```

See [acme.md](acme.md) for what it needs and how renewal behaves.

## HTTP versions

| `HttpVersion` | Offers |
| --- | --- |
| `Http1` | `http/1.1` |
| `Http2` | `h2` |
| `Auto` | `h2`, then `http/1.1` |

A client that only speaks a protocol the server does not offer is refused
during the handshake.

## Certificates and keys

`TlsConfig::new(cert_path, key_path)` reads the files when `listen` is
called. A missing or bad file makes `listen` return an error before
binding.

The certificate file can hold a full chain, leaf first. The key can be
PKCS#1, PKCS#8 or SEC1. A single file holding both certificate and key
works for both arguments.

## Client certificates (mTLS)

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

| Client sends | `require_client_auth` | `request_client_auth` |
| --- | --- | --- |
| no certificate | refused | served, no `PeerIdentity` |
| certificate signed by your CA | served | served |
| certificate signed by another CA | refused | refused |

Only put the CAs that should be allowed in the CA file.

`PeerIdentity` is an extractor. It has `chain()`, `leaf()` and
`common_name()`. When there is no verified client certificate, extracting
it returns 401. For SANs or other certificate fields, parse `leaf()` with an
X.509 crate of your choice.

HTTP/3 takes the same `TlsConfig`, client certificate settings included,
through `Http3Server::listen_tls` (needs the `http3` feature):

```rust,ignore
use toxi_core::server::Http3Server;
use toxi_core::tls::TlsConfig;

let tls = TlsConfig::new("cert.pem", "key.pem").require_client_auth("client-ca.pem");
Http3Server::new(router).listen_tls(addr, &tls).await?;
```

The table above holds for HTTP/3 too, and a verified chain reaches the
handler as `PeerIdentity` the same way. With PEM text instead of paths,
`http3_server::create_tls_config_with_client_auth(cert, key, &auth)` builds
the config from a `ClientAuth`.

On the client side, `ClientTls::client_auth_pem(cert, key)` attaches a
client certificate for the HTTP client and the gRPC client. See
[client.md](client.md).

## Building your own rustls config

Use `tls::default_provider()` so your config uses the same crypto provider
as the rest of Toxi:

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
