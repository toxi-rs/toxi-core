//! HTTPS and HTTP/2 support for Toxi.
//!
//! [`TlsConfig`](crate::tls::TlsConfig) loads the certificate, decides what ALPN advertises and
//! says whether a client certificate is wanted; [`SecureServer`](crate::tls::SecureServer) in
//! `server` does the listening, and [`PeerIdentity`](crate::tls::PeerIdentity) is what a handler
//! reads a verified client off.
//!
//! [`default_provider`](crate::tls::default_provider) is the one place the rustls crypto provider is
//! chosen, and code outside this crate that builds a rustls config by hand
//! has to go through it too. `docs/tls.md` says why, along with the
//! certificate formats each path accepts and the ALPN each listener
//! advertises.

mod accept;
mod identity;
mod server;

/// Certificates from an ACME directory such as Let's Encrypt.
#[cfg(feature = "acme")]
pub mod acme;
#[cfg(feature = "acme")]
pub use acme::AutoTls;

/// What an outbound TLS connection trusts, and what it presents.
#[cfg(any(feature = "client", feature = "grpc"))]
mod client;
#[cfg(any(feature = "client", feature = "grpc"))]
mod client_hosts;

#[cfg(any(feature = "client", feature = "grpc"))]
pub use client::ClientTls;
pub use identity::PeerIdentity;
pub use server::SecureServer;

use std::sync::Arc;
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::fs::File;
use std::io::BufReader;
use crate::error::{Error, Result};

/// What the listener asks of a client certificate.
///
/// Built by [`TlsConfig::require_client_auth`] or
/// [`TlsConfig::request_client_auth`].
#[derive(Clone, Debug)]
pub struct ClientAuth {
    /// PEM file of the CA certificates a client chain is checked against.
    /// Keep it to the issuers that should be able to reach this listener:
    /// the public roots would let anyone with any certificate in.
    pub ca_path: String,
    /// Refuse the handshake when no certificate is presented. With this
    /// off a client may skip one, and a handler that asks for a
    /// [`PeerIdentity`] gets a 401 instead.
    pub required: bool,
}

/// TLS configuration for HTTPS
pub struct TlsConfig {
    pub cert_path: String,
    pub key_path: String,
    /// Client certificate checking, off by default.
    pub client_auth: Option<ClientAuth>,
}

impl TlsConfig {
    /// Create a new TLS configuration referencing the given certificate and key file paths.
    pub fn new(cert_path: impl Into<String>, key_path: impl Into<String>) -> Self {
        Self {
            cert_path: cert_path.into(),
            key_path: key_path.into(),
            client_auth: None,
        }
    }

    /// Require a client certificate, checked against the CA chain in
    /// `ca_path`. A client with no certificate, or one this CA did not
    /// sign, is refused at the handshake.
    ///
    /// The verified chain reaches a handler as [`PeerIdentity`].
    pub fn require_client_auth(mut self, ca_path: impl Into<String>) -> Self {
        self.client_auth = Some(ClientAuth { ca_path: ca_path.into(), required: true });
        self
    }

    /// Ask for a client certificate but serve a client that has none.
    ///
    /// One that does present a certificate still has to have it signed by
    /// `ca_path`, so this is "anonymous or known", not "anything goes".
    /// A handler tells the two apart by whether [`PeerIdentity`]
    /// extracts.
    pub fn request_client_auth(mut self, ca_path: impl Into<String>) -> Self {
        self.client_auth = Some(ClientAuth { ca_path: ca_path.into(), required: false });
        self
    }

    
    /// Load certificates and private key, advertising both HTTP/1.1 and HTTP/2 via ALPN.
    pub fn load_config(&self) -> Result<ServerConfig> {
        self.load_config_with_alpn(true)
    }

    /// Load certificates and private key with optional ALPN negotiation.
    ///
    /// When `enable_alpn` is true, the server advertises both `h2` and `http/1.1`
    /// so clients (and proxies) can negotiate HTTP/2 via TLS ALPN.
    pub fn load_config_with_alpn(&self, enable_alpn: bool) -> Result<ServerConfig> {
        self.load_config_for_protocols(if enable_alpn {
            &[b"h2", b"http/1.1"]
        } else {
            &[]
        })
    }

    /// Load certificates and advertise exactly these ALPN protocols.
    ///
    /// A listener that speaks one version must advertise that one and not the
    /// other. Advertising nothing is worse still: an h2 client refuses the
    /// handshake outright.
    pub fn load_config_for_protocols(&self, protocols: &[&[u8]]) -> Result<ServerConfig> {
        let provider = default_provider();

        let certs = load_certs(&self.cert_path)?;
        let key = load_private_key(&self.key_path)?;

        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InternalServerError(e.to_string()))?;

        let builder = match &self.client_auth {
            None => builder.with_no_client_auth(),
            Some(auth) => builder.with_client_cert_verifier(client_verifier(auth, provider)?),
        };

        let mut config = builder
            .with_single_cert(certs, key)
            .map_err(|e| Error::InternalServerError(e.to_string()))?;

        config.alpn_protocols = protocols.iter().map(|p| p.to_vec()).collect();

        Ok(config)
    }
}

/// The crypto provider every rustls user in this crate shares.
///
/// rustls 0.23 selects no provider by default; without an explicit install
/// every handshake panics at runtime. One is installed here so the server,
/// the client and anything else are covered. The call is idempotent and a
/// repeated install from another crate is ignored.
///
/// ring is the default because aws-lc-rs wants a C compiler and cmake, which
/// is what moving to rustls got rid of, and it breaks the static musl build
/// the CLI ships. aws-lc-rs is quicker at AES-GCM, so the `tls-aws-lc`
/// feature picks it for anyone serving enough TLS to care and able to carry
/// the toolchain. Build it with default features off, so ring is left out:
/// `--no-default-features --features h1,tls-aws-lc`. Named together,
/// aws-lc-rs wins and both are compiled.
pub fn default_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    #[cfg(feature = "tls-aws-lc")]
    let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());

    // rustls deprecated this in 0.23.48, pointing at aws-lc-rs for
    // post-quantum key exchange. There is no non-deprecated way to build a
    // ring provider, the backing type is private, so the choice is this line
    // or a C toolchain.
    #[cfg(all(feature = "tls-ring", not(feature = "tls-aws-lc")))]
    #[allow(deprecated)]
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());

    let _ = rustls::crypto::CryptoProvider::install_default((*provider).clone());
    provider
}

/// A verifier over the caller's trust root.
pub(crate) fn client_verifier(
    auth: &ClientAuth,
    provider: Arc<rustls::crypto::CryptoProvider>,
) -> Result<Arc<dyn rustls::server::danger::ClientCertVerifier>> {
    let mut roots = RootCertStore::empty();
    for cert in load_certs(&auth.ca_path)? {
        roots.add(cert).map_err(|e| {
            Error::InternalServerError(format!("client CA {}: {e}", auth.ca_path))
        })?;
    }
    if roots.is_empty() {
        return Err(Error::InternalServerError(format!(
            "client CA {} holds no certificates",
            auth.ca_path
        )));
    }

    let builder = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
    let builder = if auth.required { builder } else { builder.allow_unauthenticated() };
    builder
        .build()
        .map_err(|e| Error::InternalServerError(format!("client verifier: {e}")))
}

fn load_certs(path: &str) -> Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path).map_err(|e| Error::InternalServerError(format!("Failed to open cert file: {}", e)))?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::certs(&mut reader)
        .map(|res| res.map_err(|e| Error::InternalServerError(format!("Failed to parse cert: {}", e))))
        .collect::<Result<Vec<_>>>()
}

fn load_private_key(path: &str) -> Result<PrivateKeyDer<'static>> {
    let file = File::open(path).map_err(|e| Error::InternalServerError(format!("Failed to open key file: {}", e)))?;
    let mut reader = BufReader::new(file);

    // Try to read the first private key
    loop {
        match rustls_pemfile::read_one(&mut reader).map_err(|e| Error::InternalServerError(format!("Failed to parse key: {}", e)))? {
            Some(rustls_pemfile::Item::Pkcs1Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Pkcs8Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Sec1Key(key)) => return Ok(key.into()),
            None => break,
            _ => {} // Ignore other items like certificates
        }
    }

    Err(Error::InternalServerError("No supported private key found".to_string()))
}

