//! Per-host trust for the outbound client: a CA for one host, or no
//! verification for one host. Every other host keeps the normal check.

use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, RootCertStore, SignatureScheme};

use crate::error::{Error, Result};

/// What one named host is checked against.
#[derive(Clone)]
pub(super) enum HostTrust {
    /// PEM trust anchors, used for this host in place of the defaults.
    Roots(Vec<u8>),
    /// Anything it presents. Dangerous.
    Anything,
}

#[derive(Debug)]
pub(super) struct PerHost {
    default: Arc<WebPkiServerVerifier>,
    hosts: Vec<(String, Option<Arc<WebPkiServerVerifier>>)>,
}

impl PerHost {
    pub(super) fn new(
        default_roots: RootCertStore,
        hosts: &[(String, HostTrust)],
        provider: Arc<rustls::crypto::CryptoProvider>,
    ) -> Result<Self> {
        let verifier = |roots: RootCertStore| {
            WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()
                .map_err(|e| Error::InternalServerError(format!("client tls: {e}")))
        };
        let default = verifier(default_roots)?;
        let mut built = Vec::with_capacity(hosts.len());
        for (host, trust) in hosts {
            let check = match trust {
                HostTrust::Anything => None,
                HostTrust::Roots(pem) => Some(verifier(super::client::roots_from(&[pem.clone()])?)?),
            };
            built.push((host.clone(), check));
        }
        Ok(Self { default, hosts: built })
    }

    fn for_name(&self, name: &ServerName<'_>) -> Option<&Option<Arc<WebPkiServerVerifier>>> {
        let name = match name {
            ServerName::DnsName(d) => d.as_ref().to_ascii_lowercase(),
            ServerName::IpAddress(ip) => std::net::IpAddr::from(*ip).to_string(),
            _ => return None,
        };
        self.hosts.iter().find(|(h, _)| *h == name).map(|(_, v)| v)
    }
}

impl ServerCertVerifier for PerHost {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let verifier = match self.for_name(server_name) {
            Some(None) => return Ok(ServerCertVerified::assertion()),
            Some(Some(own)) => own,
            None => &self.default,
        };
        verifier.verify_server_cert(end_entity, intermediates, server_name, ocsp, now)
    }

    // The handshake signature is still checked for every host: it proves
    // the peer holds the key of the certificate it sent.
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.default.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.default.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.default.supported_verify_schemes()
    }
}
