//! TCP and TLS connections for the outbound client.
//!
//! The TCP half is hyper's own connector, so DNS, happy eyeballs and the
//! connect timeout come from code that already serves the server side. The
//! TLS half is the same rustls stack `tls::TlsConfig` uses, so a binary that
//! serves HTTPS and calls HTTPS carries one TLS implementation.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http::Uri;
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper_util::client::legacy::connect::{Connected, Connection, HttpConnector};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

use crate::error::{Error, Result};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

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

    pub(crate) fn alpn(mut self, protocols: &[&[u8]]) -> Self {
        self.alpn = Some(protocols.iter().map(|p| p.to_vec()).collect());
        self
    }

    pub(crate) fn build(&self) -> Result<rustls::ClientConfig> {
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

/// The connector the pooled client drives.
#[derive(Clone)]
pub(crate) struct Connector {
    http: HttpConnector,
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl Connector {
    pub(crate) fn new(
        connect_timeout: Option<Duration>,
        nodelay: bool,
        tls: Option<Arc<rustls::ClientConfig>>,
    ) -> Self {
        let mut http = HttpConnector::new();
        // https URIs reach this connector too: the scheme check lives below,
        // and hyper's own would refuse them before we got there.
        http.enforce_http(false);
        http.set_connect_timeout(connect_timeout);
        http.set_nodelay(nodelay);
        Self { http, tls }
    }
}

impl tower_service::Service<Uri> for Connector {
    type Response = MaybeTls;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<MaybeTls, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), BoxError>> {
        tower_service::Service::poll_ready(&mut self.http, cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let scheme = uri.scheme_str().unwrap_or("http").to_ascii_lowercase();
        let host = uri.host().unwrap_or_default().to_string();
        let tls = self.tls.clone();
        let fut = tower_service::Service::call(&mut self.http, uri);

        Box::pin(async move {
            match scheme.as_str() {
                "http" => Ok(MaybeTls::Plain(fut.await?)),
                "https" => {
                    let config = tls.ok_or_else(|| -> BoxError {
                        "client: https requested with tls turned off".into()
                    })?;
                    let stream = fut.await?.into_inner();
                    let server_name =
                        rustls::pki_types::ServerName::try_from(host.clone()).map_err(
                            |_| -> BoxError { format!("client: {host:?} is not a valid dns name").into() },
                        )?;
                    let tls_stream = TlsConnector::from(config)
                        .connect(server_name, stream)
                        .await?;
                    let h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
                    Ok(MaybeTls::Tls(Box::new(TokioIo::new(tls_stream)), h2))
                }
                other => Err(format!("client: unsupported scheme {other:?}").into()),
            }
        })
    }
}

/// A connection that may or may not have a TLS layer on it.
pub(crate) enum MaybeTls {
    Plain(TokioIo<TcpStream>),
    Tls(Box<TokioIo<TlsStream<TcpStream>>>, bool),
}

impl Connection for MaybeTls {
    fn connected(&self) -> Connected {
        match self {
            MaybeTls::Plain(io) => io.connected(),
            MaybeTls::Tls(io, h2) => {
                let c = io.inner().get_ref().0.connected();
                if *h2 {
                    c.negotiated_h2()
                } else {
                    c
                }
            }
        }
    }
}

macro_rules! delegate {
    ($self:ident, $io:ident => $body:expr) => {
        match $self.get_mut() {
            MaybeTls::Plain($io) => {
                let $io = Pin::new($io);
                $body
            }
            MaybeTls::Tls($io, _) => {
                let $io = Pin::new(&mut **$io);
                $body
            }
        }
    };
}

impl Read for MaybeTls {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        delegate!(self, io => io.poll_read(cx, buf))
    }
}

impl Write for MaybeTls {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        delegate!(self, io => io.poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        delegate!(self, io => io.poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        delegate!(self, io => io.poll_shutdown(cx))
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            MaybeTls::Plain(io) => io.is_write_vectored(),
            MaybeTls::Tls(io, _) => io.is_write_vectored(),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        delegate!(self, io => io.poll_write_vectored(cx, bufs))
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
