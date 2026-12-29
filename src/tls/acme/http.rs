//! The HTTPS client instant-acme talks to the directory through.
//!
//! One connection per request. ACME is a handful of requests every couple
//! of months, so a pool would only be something to get wrong.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use http::Request;
use hyper_util::rt::TokioIo;
use instant_acme::{BodyWrapper, BytesResponse, HttpClient};
use rustls::pki_types::ServerName;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::error::{Error, Result};

#[derive(Clone)]
pub(crate) struct AcmeHttp {
    tls: Arc<rustls::ClientConfig>,
}

impl AcmeHttp {
    /// The Mozilla roots, plus `extra_ca` when the directory sits behind
    /// a private CA (a test server, an internal step-ca).
    pub(crate) fn new(extra_ca: Option<&std::path::Path>) -> Result<Self> {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(path) = extra_ca {
            let pem = std::fs::read(path).map_err(|e| {
                Error::InternalServerError(format!("acme: directory CA {}: {e}", path.display()))
            })?;
            let mut reader = pem.as_slice();
            for cert in rustls_pemfile::certs(&mut reader) {
                let cert = cert.map_err(|e| Error::InternalServerError(format!("acme: {e}")))?;
                roots
                    .add(cert)
                    .map_err(|e| Error::InternalServerError(format!("acme: directory CA: {e}")))?;
            }
        }
        let mut config = rustls::ClientConfig::builder_with_provider(crate::tls::default_provider())
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InternalServerError(e.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self { tls: Arc::new(config) })
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl HttpClient for AcmeHttp {
    fn request(
        &self,
        req: Request<BodyWrapper<Bytes>>,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<BytesResponse, instant_acme::Error>> + Send>>
    {
        let tls = self.tls.clone();
        Box::pin(async move { send(tls, req).await.map_err(instant_acme::Error::Other) })
    }
}

async fn send(
    tls: Arc<rustls::ClientConfig>,
    mut req: Request<BodyWrapper<Bytes>>,
) -> std::result::Result<BytesResponse, BoxError> {
    let uri = req.uri().clone();
    if uri.scheme_str() != Some("https") {
        return Err(format!("acme: refusing a non https url {uri}").into());
    }
    let host = uri.host().ok_or("acme: url without a host")?.to_string();
    let port = uri.port_u16().unwrap_or(443);

    let tcp = TcpStream::connect((host.as_str(), port)).await?;
    let _ = tcp.set_nodelay(true);
    let name = ServerName::try_from(host.trim_matches(['[', ']']).to_string())?;
    let stream = TlsConnector::from(tls).connect(name, tcp).await?;

    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    // origin-form on the wire, Host header beside it
    let authority = uri.authority().map(|a| a.as_str().to_string()).unwrap_or(host);
    let path = uri.path_and_query().map(|p| p.as_str()).unwrap_or("/").parse()?;
    *req.uri_mut() = path;
    req.headers_mut().insert(http::header::HOST, authority.parse()?);

    let response = tokio::time::timeout(std::time::Duration::from_secs(30), sender.send_request(req))
        .await
        .map_err(|_| "acme: directory did not answer within 30s")??;
    Ok(BytesResponse::from(response))
}
