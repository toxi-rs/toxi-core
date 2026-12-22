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

pub use crate::tls::ClientTls;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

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
