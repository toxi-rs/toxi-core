//! Certificates from Let's Encrypt, or any ACME directory, with renewal.
//!
//! [`AutoTls`] holds the settings and the live certificate. Hand it to
//! [`SecureServer::auto_tls`](crate::tls::SecureServer::auto_tls) and the
//! listener answers the TLS-ALPN-01 challenge itself, on the port it
//! already serves. `docs/tls.md` has the walkthrough.

mod cache;
mod http;
mod http01;
mod issue;
mod resolver;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use rustls::pki_types::CertificateDer;
use rustls::ServerConfig;

use crate::error::{Error, Result};
use resolver::{Resolver, ACME_TLS_ALPN};

/// Let's Encrypt's production directory, the default.
pub const LETS_ENCRYPT: &str = "https://acme-v02.api.letsencrypt.org/directory";
/// Let's Encrypt's staging directory: untrusted certificates, loose limits.
pub const LETS_ENCRYPT_STAGING: &str = "https://acme-staging-v02.api.letsencrypt.org/directory";

/// How the ACME server checks that this machine answers for the domain.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Challenge {
    /// TLS-ALPN-01 on the HTTPS listener itself. Needs port 443 reachable.
    TlsAlpn01,
    /// HTTP-01 on a small listener at this address, usually port 80. It
    /// also redirects every other request to https.
    Http01(SocketAddr),
}

#[derive(Clone, Debug)]
pub(crate) struct Settings {
    domains: Vec<String>,
    contacts: Vec<String>,
    cache_dir: PathBuf,
    directory: String,
    directory_ca: Option<PathBuf>,
    challenge: Challenge,
    renew_before: Duration,
    check_every: Duration,
}

struct Shared {
    resolver: Arc<Resolver>,
    tasks: Mutex<Vec<tokio::task::AbortHandle>>,
}

impl Drop for Shared {
    fn drop(&mut self) {
        for task in self.tasks.get_mut().unwrap_or_else(|p| p.into_inner()).drain(..) {
            task.abort();
        }
    }
}

/// Automatic HTTPS: issues, caches and renews a certificate.
///
/// ```rust,no_run
/// use toxi_core::tls::{AutoTls, SecureServer};
/// use toxi_core::Router;
///
/// # async fn run(router: Router) -> toxi_core::Result<()> {
/// SecureServer::new(router)
///     .auto_tls(
///         AutoTls::new(["example.com", "www.example.com"])
///             .contact("admin@example.com")
///             .cache_dir("/var/lib/myapp/acme"),
///     )
///     .listen("0.0.0.0:443".parse().unwrap())
///     .await
/// # }
/// ```
///
/// Configure it first, then clone it if HTTP/3 should serve the same
/// certificate: clones share the certificate and the renewal task.
#[derive(Clone)]
pub struct AutoTls {
    settings: Settings,
    shared: Arc<Shared>,
}

impl std::fmt::Debug for AutoTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoTls").field("settings", &self.settings).finish_non_exhaustive()
    }
}

impl AutoTls {
    /// One certificate covering every name given. Defaults: Let's Encrypt
    /// production, TLS-ALPN-01, cache in `./acme-cache`, renew 30 days
    /// before expiry.
    pub fn new<I, S>(domains: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            settings: Settings {
                domains: domains.into_iter().map(|d| d.into().to_ascii_lowercase()).collect(),
                contacts: Vec::new(),
                cache_dir: PathBuf::from("acme-cache"),
                directory: LETS_ENCRYPT.to_string(),
                directory_ca: None,
                challenge: Challenge::TlsAlpn01,
                renew_before: Duration::from_secs(30 * 86_400),
                check_every: Duration::from_secs(12 * 3600),
            },
            shared: Arc::new(Shared {
                resolver: Arc::new(Resolver::default()),
                tasks: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Contact address for the account. `mailto:` is added when missing.
    pub fn contact(mut self, email: impl Into<String>) -> Self {
        let email = email.into();
        let uri = if email.contains(':') { email } else { format!("mailto:{email}") };
        self.settings.contacts.push(uri);
        self
    }

    /// Where the account key and certificates are kept. Keep it across
    /// restarts: without it every start orders a new certificate.
    pub fn cache_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.settings.cache_dir = path.into();
        self
    }

    /// Use Let's Encrypt staging. Try a setup here first.
    pub fn staging(self) -> Self {
        self.directory(LETS_ENCRYPT_STAGING)
    }

    /// Use Let's Encrypt production. The default.
    pub fn production(self) -> Self {
        self.directory(LETS_ENCRYPT)
    }

    /// Any other ACME directory URL.
    pub fn directory(mut self, url: impl Into<String>) -> Self {
        self.settings.directory = url.into();
        self
    }

    /// Trust this PEM CA for the connection to the directory, on top of
    /// the public roots. For a private ACME server.
    pub fn directory_ca(mut self, pem_path: impl Into<PathBuf>) -> Self {
        self.settings.directory_ca = Some(pem_path.into());
        self
    }

    /// Prove control with HTTP-01 on `addr` instead of TLS-ALPN-01.
    pub fn http01(mut self, addr: SocketAddr) -> Self {
        self.settings.challenge = Challenge::Http01(addr);
        self
    }

    /// Renew once the certificate is this close to expiring.
    pub fn renew_before(mut self, before: Duration) -> Self {
        self.settings.renew_before = before;
        self
    }

    /// How often the expiry is looked at, 12 hours by default.
    pub fn check_interval(mut self, every: Duration) -> Self {
        self.settings.check_every = every.max(Duration::from_millis(100));
        self
    }

    /// When the certificate being served expires, if there is one yet.
    pub fn expires_at(&self) -> Option<SystemTime> {
        self.shared.resolver.expires()
    }

    /// The chain being served, leaf first.
    pub fn certificate_chain(&self) -> Option<Vec<CertificateDer<'static>>> {
        self.shared.resolver.chain()
    }

    /// A rustls config that serves the managed certificate, advertising
    /// `alpn` (plus `acme-tls/1` for the validator). Pass `&[b"h3"]` for
    /// [`Http3Server::listen`](crate::server::Http3Server::listen).
    pub fn rustls_config(&self, alpn: &[&[u8]]) -> Result<ServerConfig> {
        let mut config = ServerConfig::builder_with_provider(crate::tls::default_provider())
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InternalServerError(e.to_string()))?
            .with_no_client_auth()
            .with_cert_resolver(self.shared.resolver.clone());
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        if self.settings.challenge == Challenge::TlsAlpn01 {
            config.alpn_protocols.push(ACME_TLS_ALPN.to_vec());
        }
        Ok(config)
    }

    /// Load the cached certificate and start the renewal task.
    ///
    /// [`SecureServer::auto_tls`](crate::tls::SecureServer::auto_tls) calls
    /// this. Calling it again is a no-op. Needs a tokio runtime.
    pub fn start(&self) -> Result<()> {
        let mut tasks = self.shared.tasks.lock().unwrap_or_else(|p| p.into_inner());
        if !tasks.is_empty() {
            return Ok(());
        }
        if self.settings.domains.is_empty() {
            return Err(Error::InternalServerError("acme: no domains given".into()));
        }

        let folder = cache::folder(&self.settings.cache_dir, &self.settings.directory);
        let file = cache::cert_file(&folder, &self.settings.domains);
        match cache::read_pair(&file) {
            Ok(Some((chain, key))) => {
                self.shared.resolver.install(chain, key)?;
                log::info!("acme: serving the cached certificate from {}", file.display());
            }
            Ok(None) => {}
            Err(e) => log::warn!("acme: ignoring {}: {e}", file.display()),
        }

        if let Challenge::Http01(addr) = self.settings.challenge {
            let listener = http01::bind(addr)?;
            let resolver = self.shared.resolver.clone();
            tasks.push(tokio::spawn(http01::serve(listener, resolver)).abort_handle());
        }

        let settings = self.settings.clone();
        let resolver = self.shared.resolver.clone();
        tasks.push(tokio::spawn(renew_loop(settings, resolver, folder, file)).abort_handle());
        Ok(())
    }
}

async fn renew_loop(settings: Settings, resolver: Arc<Resolver>, folder: PathBuf, file: PathBuf) {
    let mut failures: u32 = 0;
    loop {
        let due_in = resolver
            .expires()
            .map(|exp| exp.checked_sub(settings.renew_before).unwrap_or(SystemTime::UNIX_EPOCH))
            .map(|renew_at| renew_at.duration_since(SystemTime::now()).unwrap_or_default());

        let wait = match due_in {
            Some(left) if !left.is_zero() => left.min(settings.check_every),
            _ => match renew_once(&settings, &resolver, &folder, &file).await {
                Ok(()) => {
                    failures = 0;
                    settings.check_every
                }
                Err(e) => {
                    failures = failures.saturating_add(1);
                    if resolver.has_certificate() {
                        log::error!("acme: renewal failed, still serving the current certificate: {e}");
                    } else {
                        log::error!("acme: could not get a certificate yet: {e}");
                    }
                    // 30s, doubling, never past the check interval
                    let backoff = Duration::from_secs(30).saturating_mul(1 << failures.min(10));
                    backoff.min(settings.check_every)
                }
            },
        };
        tokio::time::sleep(wait).await;
    }
}

async fn renew_once(
    settings: &Settings,
    resolver: &Resolver,
    folder: &std::path::Path,
    file: &std::path::Path,
) -> Result<()> {
    log::info!("acme: ordering a certificate for {}", settings.domains.join(", "));
    let pem = issue::issue(settings, resolver, folder).await?;
    let (chain, key) = cache::parse_pair(pem.as_bytes())?;
    resolver.install(chain, key)?;
    if let Err(e) = cache::write_private(file, pem.as_bytes()) {
        log::warn!("acme: certificate issued but not cached: {e}");
    }
    log::info!("acme: certificate installed for {}", settings.domains.join(", "));
    Ok(())
}

impl<const N: usize> From<[&str; N]> for AutoTls {
    fn from(domains: [&str; N]) -> Self {
        Self::new(domains)
    }
}

impl From<&str> for AutoTls {
    fn from(domain: &str) -> Self {
        Self::new([domain])
    }
}

impl From<String> for AutoTls {
    fn from(domain: String) -> Self {
        Self::new([domain])
    }
}

impl From<Vec<String>> for AutoTls {
    fn from(domains: Vec<String>) -> Self {
        Self::new(domains)
    }
}
