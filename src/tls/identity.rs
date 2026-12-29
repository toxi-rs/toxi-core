//! Who the client turned out to be.
//!
//! Only reachable on a listener configured with [`ClientAuth`], because
//! that is the only case where rustls asked for a certificate and checked
//! the one it got. The chain here is the verified one.
//!
//! [`ClientAuth`]: super::ClientAuth

use std::sync::Arc;

use tokio_rustls::rustls::pki_types::CertificateDer;

use crate::error::{Error, Result};
use crate::extract::FromRequest;
use crate::types::ToxiRequest;

/// The client certificate chain a TLS handshake verified, leaf first.
///
/// Put in the request extensions by the TLS listener, so a handler takes
/// it as an argument:
///
/// ```rust
/// use toxi_core::tls::PeerIdentity;
/// use toxi_core::{Response, Result};
///
/// async fn whoami(peer: PeerIdentity) -> Result<Response> {
///     Ok(Response::text(peer.common_name().unwrap_or_default()))
/// }
/// ```
///
/// Extracting it on a listener with no client auth, or on a cleartext
/// one, is a 401 rather than a panic.
#[derive(Clone, Debug)]
pub struct PeerIdentity {
    chain: Arc<Vec<CertificateDer<'static>>>,
}

impl PeerIdentity {
    pub(crate) fn new(chain: Vec<CertificateDer<'static>>) -> Self {
        Self { chain: Arc::new(chain) }
    }

    /// The whole chain as the client presented it, leaf first.
    pub fn chain(&self) -> &[CertificateDer<'static>] {
        &self.chain
    }

    /// The leaf, DER encoded. Hand it to whichever X.509 crate the
    /// application already carries; this one parses no further than
    /// [`common_name`](Self::common_name).
    pub fn leaf(&self) -> &CertificateDer<'static> {
        &self.chain[0]
    }

    /// The leaf subject's Common Name.
    ///
    /// `None` when the subject has no CN, or carries it as a BMPString,
    /// which is the one string type not read here. A CN is a label, not
    /// an authorisation: what makes it trustworthy is the CA that signed
    /// it, so keep the trust root narrow.
    pub fn common_name(&self) -> Option<String> {
        subject_common_name(self.leaf().as_ref())
    }
}

impl FromRequest for PeerIdentity {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        req.extensions()
            .get::<PeerIdentity>()
            .cloned()
            .ok_or_else(|| Error::Unauthorized("no verified client certificate".to_string()))
    }
}

/// One DER element: its tag, its contents, and whatever follows it.
pub(crate) fn element(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let tag = *input.first()?;
    let first = *input.get(1)?;
    let (len, start) = if first < 0x80 {
        (first as usize, 2)
    } else {
        // Indefinite length is BER, not DER, and anything over four
        // length bytes is longer than a certificate.
        let count = (first & 0x7f) as usize;
        if count == 0 || count > 4 {
            return None;
        }
        let mut len = 0usize;
        for i in 0..count {
            len = (len << 8) | *input.get(2 + i)? as usize;
        }
        (len, 2 + count)
    };
    let end = start.checked_add(len)?;
    Some((tag, input.get(start..end)?, input.get(end..)?))
}

/// Walk a certificate to the subject and pull the Common Name out of it.
///
/// Structural rather than a search for the OID: the same bytes appear in
/// the issuer name a few fields earlier.
fn subject_common_name(der: &[u8]) -> Option<String> {
    let (tag, certificate, _) = element(der)?;
    if tag != 0x30 {
        return None;
    }
    let (tag, tbs, _) = element(certificate)?;
    if tag != 0x30 {
        return None;
    }

    // version is [0] EXPLICIT and defaults to v1, so it may not be there
    let (tag, _, after_version) = element(tbs)?;
    let rest = if tag == 0xa0 { after_version } else { tbs };

    let (_, _, rest) = element(rest)?; // serialNumber
    let (_, _, rest) = element(rest)?; // signature
    let (_, _, rest) = element(rest)?; // issuer
    let (_, _, rest) = element(rest)?; // validity
    let (tag, subject, _) = element(rest)?;
    if tag != 0x30 {
        return None;
    }

    // RDNSequence of SET of SEQUENCE { OID, value }
    let mut rdns = subject;
    while !rdns.is_empty() {
        let (tag, rdn, next) = element(rdns)?;
        rdns = next;
        if tag != 0x31 {
            continue;
        }
        let mut attributes = rdn;
        while !attributes.is_empty() {
            let (tag, attribute, next) = element(attributes)?;
            attributes = next;
            if tag != 0x30 {
                continue;
            }
            let (tag, oid, after_oid) = element(attribute)?;
            if tag != 0x06 || oid != [0x55, 0x04, 0x03] {
                continue;
            }
            let (tag, value, _) = element(after_oid)?;
            // UTF8String, PrintableString, T61String, IA5String
            if !matches!(tag, 0x0c | 0x13 | 0x14 | 0x16) {
                return None;
            }
            return std::str::from_utf8(value).ok().map(str::to_string);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaf() -> Option<Vec<u8>> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/certs/cert.pem");
        let pem = std::fs::read(path).ok()?;
        let mut reader = pem.as_slice();
        let first = rustls_pemfile::certs(&mut reader).next()?;
        first.ok().map(|c| c.as_ref().to_vec())
    }

    #[test]
    fn the_subject_cn_comes_out_of_a_real_certificate() {
        let Some(der) = leaf() else {
            eprintln!("skipping: run tests/certs/make-certs.sh");
            return;
        };
        assert_eq!(subject_common_name(&der).as_deref(), Some("localhost"));
    }

    #[test]
    fn the_issuer_cn_is_not_mistaken_for_the_subject() {
        // The leaf is signed by toxi-test-ca, whose CN sits in the
        // issuer field a few elements before the subject.
        let Some(der) = leaf() else { return };
        assert_ne!(subject_common_name(&der).as_deref(), Some("toxi-test-ca"));
    }

    #[test]
    fn rubbish_is_none_rather_than_a_panic() {
        assert_eq!(subject_common_name(&[]), None);
        assert_eq!(subject_common_name(&[0x30]), None);
        assert_eq!(subject_common_name(&[0x30, 0x80, 0x00]), None);
        assert_eq!(subject_common_name(&[0x30, 0x7f, 0x01]), None);
        assert_eq!(subject_common_name(&[0x30, 0x85, 1, 1, 1, 1, 1]), None);
    }
}
