# Automatic HTTPS

With the `acme` feature, the server gets its own certificate from Let's
Encrypt (or any other ACME certificate authority), keeps it on disk and
renews it before it expires. You do not need certbot, a cron job or a
restart.

```toml
toxi-core = { version = "4", features = ["acme"] }
```

## The short version

```rust,no_run
use toxi_core::tls::{AutoTls, SecureServer};
use toxi_core::{Response, Result, Router};

async fn hello() -> Result<Response> { Ok(Response::text("hi")) }

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/", hello);

    SecureServer::new(router)
        .auto_tls(
            AutoTls::new(["example.com", "www.example.com"])
                .contact("admin@example.com")
                .cache_dir("/var/lib/myapp/acme"),
        )
        .listen("0.0.0.0:443".parse().unwrap())
        .await
}
```

`.auto_tls(["example.com"])` also works and uses every default.

What you need before starting:

- DNS for every name points at this machine.
- Port 443 reaches this server from the internet. The certificate
  authority checks that you control the name by connecting to it there
  (the TLS-ALPN-01 challenge). The server answers that check itself, on
  the same listener.
- The cache directory is kept between restarts and only your app can read
  it. It holds the account key and the certificate's private key.

## What happens at runtime

1. On start, a cached certificate is loaded and served from the first
   connection.
2. If there is no certificate, or it expires within 30 days, a new one is
   ordered in the background. Until the first one arrives, HTTPS
   handshakes fail.
3. The new certificate is saved to the cache and swapped in. Connections
   already open keep going; new ones get the new certificate.
4. The expiry is checked again every 12 hours.

If renewal fails (the authority is down, DNS is wrong, a rate limit), the
current certificate stays in service, the error is logged at `error`
level, and the server tries again after 30 seconds, then a minute, and so
on up to the check interval. Watch your logs for lines that start with
`acme:`.

## Settings

| Method | Default | What it does |
| --- | --- | --- |
| `AutoTls::new(domains)` | | One certificate covering every name given |
| `contact(email)` | none | Contact for the account; `mailto:` is added for you |
| `cache_dir(path)` | `./acme-cache` | Where the account key and certificates are kept |
| `staging()` | | Let's Encrypt staging: untrusted certificates, high limits |
| `production()` | yes | Let's Encrypt production |
| `directory(url)` | | Any other ACME directory |
| `directory_ca(pem)` | | Extra CA to trust when talking to that directory |
| `http01(addr)` | | Use the HTTP-01 challenge on `addr` instead |
| `renew_before(d)` | 30 days | Renew once the certificate is this close to expiring |
| `check_interval(d)` | 12 hours | How often the expiry is looked at |

Try a new setup against `staging()` first. Production Let's Encrypt has
rate limits, and a misconfigured server that keeps failing can hit them.

## HTTP-01 instead

If port 443 is behind something that terminates TLS for you but port 80
reaches the server, use HTTP-01. A small listener on the address you give
answers the authority's checks and redirects every other request to
`https://`:

```rust,no_run
# use toxi_core::tls::{AutoTls, SecureServer};
# async fn run(router: toxi_core::Router) -> toxi_core::Result<()> {
SecureServer::new(router)
    .auto_tls(
        AutoTls::new(["example.com"])
            .contact("admin@example.com")
            .http01("0.0.0.0:80".parse().unwrap()),
    )
    .listen("0.0.0.0:443".parse().unwrap())
    .await
# }
```

## HTTP/3 with the same certificate

Configure the `AutoTls` once, clone it, and give the clone's rustls config
to the HTTP/3 server. Both serve the same certificate and both pick up a
renewal. This needs the `http3` feature as well:

```rust,ignore
use toxi_core::server::Http3Server;
use toxi_core::tls::{AutoTls, SecureServer};

let auto = AutoTls::new(["example.com"]).contact("admin@example.com");
let addr = "0.0.0.0:443".parse().unwrap();

let h3 = Http3Server::new(router.clone()).listen(addr, auto.rustls_config(&[b"h3"])?);
let tcp = SecureServer::new(router).auto_tls(auto).listen(addr);

tokio::select! {
    outcome = tcp => outcome,
    outcome = h3 => outcome,
}
```

The TCP listener runs the renewal, since that is where the challenge is
answered.

## The cache directory

```text
acme-cache/
  acme-v02.api.letsencrypt.org/
    account.json        the ACME account key
    example.com.pem     private key, then the certificate chain
```

Staging and production get separate folders. A certificate for several
names is saved under the first name plus a short hash of the list. To
force a new certificate, stop the server and delete the `.pem` file.

## Checking on it

`AutoTls::expires_at()` returns when the current certificate expires, and
`certificate_chain()` returns the chain being served. Both are `None`
until there is a certificate, so they work for a health check.

## Limits

- One certificate per `AutoTls`. For names that need separate
  certificates, run separate listeners.
- No wildcard names: those need the DNS-01 challenge, which is not built
  in.
- Client certificates (mTLS) cannot be combined with `auto_tls`. Build a
  rustls config yourself for that.
