//! What lives in the cache directory, and reading a certificate's expiry.
//!
//! Layout: `<cache>/<directory host>/account.json` for the account key,
//! and `<cache>/<directory host>/<name>.pem` holding the private key then
//! the chain. Staging and production never share a folder.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::error::{Error, Result};

pub(crate) fn folder(cache_dir: &Path, directory_url: &str) -> PathBuf {
    let host = directory_url
        .split("://")
        .nth(1)
        .unwrap_or(directory_url)
        .split('/')
        .next()
        .unwrap_or("acme");
    cache_dir.join(sanitize(host))
}

pub(crate) fn cert_file(folder: &Path, domains: &[String]) -> PathBuf {
    let first = domains.first().map(String::as_str).unwrap_or("certificate");
    let name = if domains.len() == 1 {
        sanitize(first)
    } else {
        use sha1::{Digest, Sha1};
        let mut sorted = domains.to_vec();
        sorted.sort();
        let hash = Sha1::digest(sorted.join(",").as_bytes());
        let short: String = hash.iter().take(4).map(|b| format!("{b:02x}")).collect();
        format!("{}+{short}", sanitize(first))
    };
    folder.join(format!("{name}.pem"))
}

fn sanitize(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '.' || c == '-' { c } else { '_' })
        .collect()
}

pub(crate) type Pair = (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>);

pub(crate) fn read_pair(path: &Path) -> Result<Option<Pair>> {
    let pem = match std::fs::read(path) {
        Ok(pem) => pem,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io(path, e)),
    };
    parse_pair(&pem).map(Some)
}

pub(crate) fn parse_pair(pem: &[u8]) -> Result<Pair> {
    let mut chain = Vec::new();
    let mut key = None;
    let mut reader = pem;
    for item in rustls_pemfile::read_all(&mut reader) {
        match item.map_err(|e| Error::InternalServerError(format!("acme: cached pem: {e}")))? {
            rustls_pemfile::Item::X509Certificate(c) => chain.push(c),
            rustls_pemfile::Item::Pkcs8Key(k) => key = Some(k.into()),
            rustls_pemfile::Item::Sec1Key(k) => key = Some(k.into()),
            rustls_pemfile::Item::Pkcs1Key(k) => key = Some(k.into()),
            _ => {}
        }
    }
    match (chain.is_empty(), key) {
        (false, Some(key)) => Ok((chain, key)),
        _ => Err(Error::InternalServerError("acme: cached pem lacks a key or a chain".into())),
    }
}

/// Write via a temp file and rename, so a crash never leaves half a cert.
pub(crate) fn write_private(path: &Path, contents: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| io(parent, e))?;
    }
    let tmp = path.with_extension("tmp");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp).map_err(|e| io(&tmp, e))?;
    file.write_all(contents).map_err(|e| io(&tmp, e))?;
    file.sync_all().map_err(|e| io(&tmp, e))?;
    std::fs::rename(&tmp, path).map_err(|e| io(path, e))
}

fn io(path: &Path, e: std::io::Error) -> Error {
    Error::InternalServerError(format!("acme: {}: {e}", path.display()))
}

/// The leaf's notAfter.
pub(crate) fn not_after(der: &[u8]) -> Option<SystemTime> {
    use crate::tls::identity::element;
    let (_, certificate, _) = element(der)?;
    let (_, tbs, _) = element(certificate)?;
    let (tag, _, after_version) = element(tbs)?;
    let rest = if tag == 0xa0 { after_version } else { tbs };
    let (_, _, rest) = element(rest)?; // serial
    let (_, _, rest) = element(rest)?; // signature
    let (_, _, rest) = element(rest)?; // issuer
    let (tag, validity, _) = element(rest)?;
    if tag != 0x30 {
        return None;
    }
    let (_, _, rest) = element(validity)?; // notBefore
    let (tag, value, _) = element(rest)?;
    parse_time(tag, std::str::from_utf8(value).ok()?)
}

fn parse_time(tag: u8, text: &str) -> Option<SystemTime> {
    let text = text.strip_suffix('Z')?;
    let (year, rest) = match tag {
        0x17 => {
            let yy: i64 = text.get(0..2)?.parse().ok()?;
            (if yy >= 50 { 1900 + yy } else { 2000 + yy }, text.get(2..)?)
        }
        0x18 => (text.get(0..4)?.parse().ok()?, text.get(4..)?),
        _ => return None,
    };
    let field = |i: usize| -> Option<i64> { rest.get(i..i + 2)?.parse().ok() };
    let (month, day, hour, min, sec) = (field(0)?, field(2)?, field(4)?, field(6)?, field(8)?);
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + min * 60 + sec;
    Some(UNIX_EPOCH + Duration::from_secs(u64::try_from(secs).ok()?))
}

// Howard Hinnant's algorithm
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_parse_in_both_encodings() {
        let utc = parse_time(0x17, "250102030405Z").unwrap();
        let gen = parse_time(0x18, "20250102030405Z").unwrap();
        assert_eq!(utc, gen);
        // 2025-01-02T03:04:05Z
        assert_eq!(utc.duration_since(UNIX_EPOCH).unwrap().as_secs(), 1_735_787_045);
        assert!(parse_time(0x17, "nonsense").is_none());
    }

    #[test]
    fn the_test_leaf_has_an_expiry_in_the_future() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/certs/cert.pem");
        let Ok(pem) = std::fs::read(path) else { return };
        let mut reader = pem.as_slice();
        let leaf = rustls_pemfile::certs(&mut reader).next().unwrap().unwrap();
        assert!(not_after(leaf.as_ref()).unwrap() > SystemTime::now());
    }

    #[test]
    fn staging_and_production_get_separate_folders() {
        let base = Path::new("/c");
        let prod = folder(base, "https://acme-v02.api.letsencrypt.org/directory");
        let staging = folder(base, "https://acme-staging-v02.api.letsencrypt.org/directory");
        assert_ne!(prod, staging);
        assert_eq!(folder(base, "https://localhost:14000/dir"), base.join("localhost_14000"));
        let one = cert_file(&prod, &["example.com".into()]);
        assert!(one.ends_with("example.com.pem"));
        let two = cert_file(&prod, &["example.com".into(), "www.example.com".into()]);
        assert_ne!(one, two);
    }
}
