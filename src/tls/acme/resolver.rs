//! Picks the certificate for each handshake: the issued one, or a
//! TLS-ALPN-01 challenge certificate when the ACME validator is asking.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;

use crate::error::{Error, Result};

/// The ALPN id a TLS-ALPN-01 validator offers, RFC 8737.
pub(crate) const ACME_TLS_ALPN: &[u8] = b"acme-tls/1";

#[derive(Default)]
struct Current {
    key: Option<Arc<CertifiedKey>>,
    expires: Option<SystemTime>,
}

#[derive(Default)]
pub(crate) struct Resolver {
    current: RwLock<Current>,
    // domain -> self signed cert carrying the acmeIdentifier extension
    alpn_challenges: RwLock<HashMap<String, Arc<CertifiedKey>>>,
    // token -> key authorization, for HTTP-01
    http_tokens: RwLock<HashMap<String, String>>,
}

impl std::fmt::Debug for Resolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Resolver").finish_non_exhaustive()
    }
}

impl Resolver {
    pub(crate) fn install(
        &self,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<()> {
        let expires = chain.first().and_then(|leaf| super::cache::not_after(leaf.as_ref()));
        let certified = certified_key(chain, key)?;
        let mut current = self.current.write().unwrap_or_else(|p| p.into_inner());
        current.key = Some(Arc::new(certified));
        current.expires = expires;
        Ok(())
    }

    pub(crate) fn expires(&self) -> Option<SystemTime> {
        self.current.read().unwrap_or_else(|p| p.into_inner()).expires
    }

    pub(crate) fn has_certificate(&self) -> bool {
        self.current.read().unwrap_or_else(|p| p.into_inner()).key.is_some()
    }

    pub(crate) fn chain(&self) -> Option<Vec<CertificateDer<'static>>> {
        let current = self.current.read().unwrap_or_else(|p| p.into_inner());
        current.key.as_ref().map(|k| k.cert.clone())
    }

    pub(crate) fn set_alpn_challenge(&self, domain: &str, digest: &[u8]) -> Result<()> {
        let key = challenge_cert(domain, digest)?;
        self.alpn_challenges
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(domain.to_ascii_lowercase(), Arc::new(key));
        Ok(())
    }

    pub(crate) fn set_http_token(&self, token: &str, key_authorization: &str) {
        self.http_tokens
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(token.to_string(), key_authorization.to_string());
    }

    pub(crate) fn http_token(&self, token: &str) -> Option<String> {
        self.http_tokens.read().unwrap_or_else(|p| p.into_inner()).get(token).cloned()
    }

    pub(crate) fn clear_challenges(&self) {
        self.alpn_challenges.write().unwrap_or_else(|p| p.into_inner()).clear();
        self.http_tokens.write().unwrap_or_else(|p| p.into_inner()).clear();
    }
}

impl ResolvesServerCert for Resolver {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let validator = hello
            .alpn()
            .map(|mut offered| offered.any(|p| p == ACME_TLS_ALPN))
            .unwrap_or(false);
        if validator {
            let name = hello.server_name()?.to_ascii_lowercase();
            return self
                .alpn_challenges
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .get(&name)
                .cloned();
        }
        self.current.read().unwrap_or_else(|p| p.into_inner()).key.clone()
    }
}

fn certified_key(
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<CertifiedKey> {
    let provider = crate::tls::default_provider();
    let signing = provider
        .key_provider
        .load_private_key(key)
        .map_err(|e| Error::InternalServerError(format!("acme: certificate key: {e}")))?;
    Ok(CertifiedKey::new(chain, signing))
}

/// RFC 8737: a self signed cert for `domain` with the key authorization
/// digest in a critical acmeIdentifier extension.
fn challenge_cert(domain: &str, digest: &[u8]) -> Result<CertifiedKey> {
    let rc = |e: rcgen::Error| Error::InternalServerError(format!("acme: challenge cert: {e}"));
    let mut params = rcgen::CertificateParams::new(vec![domain.to_string()]).map_err(rc)?;
    params.custom_extensions = vec![rcgen::CustomExtension::new_acme_identifier(digest)];
    let key = rcgen::KeyPair::generate().map_err(rc)?;
    let cert = params.self_signed(&key).map_err(rc)?;
    let der = PrivateKeyDer::Pkcs8(key.serialize_der().into());
    certified_key(vec![cert.der().clone()], der)
}
