//! Getting an HTTP/2 connection up, with or without TLS under it.

use std::sync::Arc;

use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::ServerName;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::Sender;
use crate::error::{Error, Result};
use crate::tls::ClientTls;

#[derive(Clone)]
pub(crate) enum Transport {
    Plain,
    Tls {
        connector: TlsConnector,
        server_name: Option<Arc<str>>,
    },
}

impl Transport {
    pub(crate) fn tls(tls: &ClientTls, server_name: Option<&str>) -> Result<Self> {
        // http/1.1 has no trailers, so a gRPC call that negotiated it has
        // nowhere to put its status. Only h2 is offered.
        let config = tls.clone().alpn(&[b"h2"]).build()?;
        Ok(Transport::Tls {
            connector: TlsConnector::from(Arc::new(config)),
            server_name: server_name.map(Arc::from),
        })
    }

    pub(crate) fn scheme(&self) -> &'static str {
        match self {
            Transport::Plain => "http",
            Transport::Tls { .. } => "https",
        }
    }

    pub(crate) async fn connect(&self, authority: &str) -> Result<Sender> {
        let stream = TcpStream::connect(authority).await.map_err(|e| {
            Error::ServiceUnavailable(format!("grpc client: connect {authority}: {e}"))
        })?;
        let _ = stream.set_nodelay(true);

        match self {
            Transport::Plain => handshake(TokioIo::new(stream), authority).await,
            Transport::Tls {
                connector,
                server_name,
            } => {
                let name = server_name
                    .as_deref()
                    .map(str::to_owned)
                    .unwrap_or_else(|| host_of(authority).to_owned());
                let name = ServerName::try_from(name).map_err(|e| {
                    Error::InternalServerError(format!("grpc client: server name {authority}: {e}"))
                })?;
                let stream = connector.connect(name, stream).await.map_err(|e| {
                    Error::ServiceUnavailable(format!("grpc client: tls {authority}: {e}"))
                })?;

                // Without ALPN the peer may be an HTTP/1.1 server that will
                // answer the POST and drop the trailers on the floor, which
                // reads as a call that returned nothing.
                let alpn = stream.get_ref().1.alpn_protocol().map(|p| p.to_vec());
                if alpn.as_deref() != Some(b"h2") {
                    return Err(Error::ServiceUnavailable(format!(
                        "grpc client: {authority} did not negotiate h2 over tls"
                    )));
                }

                handshake(TokioIo::new(stream), authority).await
            }
        }
    }

    pub(crate) fn is_tls(&self) -> bool {
        matches!(self, Transport::Tls { .. })
    }
}

async fn handshake<T>(io: TokioIo<T>, authority: &str) -> Result<Sender>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (sender, conn) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
        .await
        .map_err(|e| {
            Error::ServiceUnavailable(format!("grpc client: handshake {authority}: {e}"))
        })?;

    let authority = authority.to_owned();
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            log::debug!("grpc connection to {authority} ended: {e}");
        }
    });

    Ok(sender)
}

/// The host out of a `host:port`, leaving an IPv6 literal's brackets behind.
fn host_of(authority: &str) -> &str {
    if let Some(rest) = authority.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    authority.split(':').next().unwrap_or(authority)
}

/// Fill in the port a scheme implies when the caller left it out.
pub(crate) fn with_default_port(authority: &str, secure: bool) -> String {
    let has_port = match authority.strip_prefix('[') {
        Some(rest) => rest.split(']').nth(1).is_some_and(|t| t.starts_with(':')),
        None => authority.contains(':'),
    };
    if has_port {
        return authority.to_owned();
    }
    format!("{authority}:{}", if secure { 443 } else { 80 })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_port_comes_from_the_scheme() {
        assert_eq!(with_default_port("a.example", true), "a.example:443");
        assert_eq!(with_default_port("a.example", false), "a.example:80");
        assert_eq!(with_default_port("a.example:9000", true), "a.example:9000");
        assert_eq!(with_default_port("[::1]", true), "[::1]:443");
        assert_eq!(with_default_port("[::1]:9000", true), "[::1]:9000");
    }

    #[test]
    fn sni_is_the_host_without_the_port() {
        assert_eq!(host_of("a.example:443"), "a.example");
        assert_eq!(host_of("a.example"), "a.example");
        assert_eq!(host_of("[::1]:443"), "::1");
    }
}
