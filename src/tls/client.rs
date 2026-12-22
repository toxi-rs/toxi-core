//! What an outbound TLS connection trusts, and what it presents.
//!
//! Shared by the HTTP client and the gRPC client, so a binary that calls
//! both carries one TLS implementation and one trust store.

use crate::error::{Error, Result};

/// What the client trusts, and what it presents.
///
/// The default trusts the Mozilla root set compiled into the binary rather
/// than the host's store, so a scratch container and a developer laptop agree
/// on what a valid certificate is. [`ClientTls::root_ca_pem`] adds an internal
/// CA on top, which is the usual shape inside a mesh.
#[derive(Clone, Default)]
pub struct ClientTls {
    extra_roots: Vec<Vec<u8>>,
    use_webpki_roots: bool,
    client_auth: Option<(Vec<u8>, Vec<u8>)>,
    alpn: Option<Vec<Vec<u8>>>,
}

impl ClientTls {
    /// The public web's roots and no client certificate.
    pub fn new() -> Self {
        Self {
            extra_roots: Vec::new(),
            use_webpki_roots: true,
            client_auth: None,
            alpn: None,
        }
    }

    /// Trust only the roots added with [`ClientTls::root_ca_pem`].
    ///
    /// For a mesh with its own CA, where a certificate signed by a public
    /// root is not supposed to be accepted.
    pub fn private_roots_only(mut self) -> Self {
        self.use_webpki_roots = false;
        self
    }

    /// Add a PEM file of trust anchors.
    pub fn root_ca_pem(mut self, path: impl AsRef<std::path::Path>) -> Result<Self> {
        let pem = std::fs::read(path.as_ref()).map_err(|e| {
            Error::InternalServerError(format!(
                "client tls: read {}: {e}",
                path.as_ref().display()
            ))
        })?;
        self.extra_roots.push(pem);
        Ok(self)
    }

    /// Present this certificate chain and key when the server asks. mTLS.
    pub fn client_auth_pem(
        mut self,
        cert_path: impl AsRef<std::path::Path>,
        key_path: impl AsRef<std::path::Path>,
    ) -> Result<Self> {
        let cert = std::fs::read(cert_path.as_ref()).map_err(|e| {
            Error::InternalServerError(format!(
                "client tls: read {}: {e}",
                cert_path.as_ref().display()
            ))
        })?;
        let key = std::fs::read(key_path.as_ref()).map_err(|e| {
            Error::InternalServerError(format!(
                "client tls: read {}: {e}",
                key_path.as_ref().display()
            ))
        })?;
        self.client_auth = Some((cert, key));
        Ok(self)
    }

    pub fn alpn(mut self, protocols: &[&[u8]]) -> Self {
        self.alpn = Some(protocols.iter().map(|p| p.to_vec()).collect());
        self
    }

    pub fn build(&self) -> Result<rustls::ClientConfig> {
        let provider = crate::tls::default_provider();

        let mut roots = rustls::RootCertStore::empty();
        if self.use_webpki_roots {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        for pem in &self.extra_roots {
            let mut reader = std::io::BufReader::new(pem.as_slice());
            for cert in rustls_pemfile::certs(&mut reader) {
                let cert = cert.map_err(|e| {
                    Error::InternalServerError(format!("client tls: parse root: {e}"))
                })?;
                roots.add(cert).map_err(|e| {
                    Error::InternalServerError(format!("client tls: add root: {e}"))
                })?;
            }
        }
        if roots.is_empty() {
            return Err(Error::InternalServerError(
                "client tls: no trust anchors, nothing would verify".into(),
            ));
        }

        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InternalServerError(format!("client tls: {e}")))?
            .with_root_certificates(roots);

        let mut config = match &self.client_auth {
            Some((cert_pem, key_pem)) => {
                let mut reader = std::io::BufReader::new(cert_pem.as_slice());
                let chain = rustls_pemfile::certs(&mut reader)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| {
                        Error::InternalServerError(format!("client tls: parse cert: {e}"))
                    })?;
                let mut reader = std::io::BufReader::new(key_pem.as_slice());
                let key = rustls_pemfile::private_key(&mut reader)
                    .map_err(|e| Error::InternalServerError(format!("client tls: parse key: {e}")))?
                    .ok_or_else(|| {
                        Error::InternalServerError("client tls: no private key in file".into())
                    })?;
                builder.with_client_auth_cert(chain, key).map_err(|e| {
                    Error::InternalServerError(format!("client tls: client auth: {e}"))
                })?
            }
            None => builder.with_no_client_auth(),
        };

        config.alpn_protocols = self
            .alpn
            .clone()
            .unwrap_or_else(|| vec![b"h2".to_vec(), b"http/1.1".to_vec()]);
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trust_store_with_nothing_in_it_is_refused() {
        let err = ClientTls::new().private_roots_only().build().unwrap_err();
        assert!(err.to_string().contains("no trust anchors"), "{err}");
    }

    #[test]
    fn the_default_trusts_the_public_web_and_offers_both_protocols() {
        let config = ClientTls::new().build().unwrap();
        assert_eq!(config.alpn_protocols, vec![b"h2".to_vec(), b"http/1.1".to_vec()]);
    }
}
