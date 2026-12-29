//! The deprecated TCP plus UDP pair behind `listen_h3`.

use tower_service::Service;

use super::{http3_server, Http3Server, HttpVersion, Server};
use crate::addr::ListenAddr;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};

impl<S> Server<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    /// address, from one certificate.
    ///
    /// Deprecated. Run the two listeners yourself: the TCP half is a
    /// [`SecureServer`](crate::tls::SecureServer), which has settings this
    /// signature cannot reach, and the UDP half is
    /// [`Http3Server::listen`]. The example stays `ignore`: no doctest
    /// build carries `http3`, so there is nothing to compile it against.
    ///
    /// ```rust,ignore
    /// use toxi_core::server::{http3_server::create_tls_config, Http3Server};
    /// use toxi_core::tls::{SecureServer, TlsConfig};
    /// use toxi_core::HttpVersion;
    ///
    /// let addr = "0.0.0.0:443".parse().unwrap();
    /// let h3 = Http3Server::new(router.clone())
    ///     .with_body_limit(2 * 1024 * 1024)
    ///     .listen(addr, create_tls_config(cert_pem, key_pem)?);
    /// let tcp = SecureServer::new(router)
    ///     .with_tls(TlsConfig::new("cert.pem", "key.pem"))
    ///     .with_http_version(HttpVersion::Auto)
    ///     .with_body_limit(2 * 1024 * 1024)
    ///     .listen(addr);
    ///
    /// tokio::select! {
    ///     outcome = tcp => outcome,
    ///     outcome = h3 => outcome,
    /// }
    /// ```
    ///
    /// What this does until it goes: the TCP half is a `SecureServer`
    /// carrying this builder's CORS, body limit, idle window, worker
    /// count, connection cap, SO_REUSEPORT setting, drain delay and
    /// shutdown grace, negotiating h2 or HTTP/1.1 over ALPN against the
    /// certificate given here. The UDP half is an `Http3Server` on the
    /// same address. Either half returning ends both, so a bind failure on
    /// either one is returned from here.
    ///
    /// `cert_pem` and `key_pem` are PEM text, not paths, and the key has
    /// to be PKCS#8.
    #[cfg(feature = "http3")]
    #[deprecated(
        since = "4.0.0",
        note = "run SecureServer::listen on TCP beside Http3Server::listen on UDP; \
                see the example on this method"
    )]
    pub async fn listen_h3(
        self,
        addr: impl ListenAddr,
        cert_pem: &str,
        key_pem: &str,
    ) -> Result<()> {
        let addr = addr.listen_addr()?;

        // Two configs off one certificate: ALPN differs, and h3 over a
        // config advertising h2 is refused by every client.
        let h3_tls = http3_server::create_tls_config(cert_pem, key_pem)?;
        let mut tcp_tls = http3_server::create_tls_config(cert_pem, key_pem)?;
        tcp_tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

        let mut tcp = crate::tls::SecureServer::new(self.service.clone())
            .with_rustls_config(tcp_tls)
            .with_http_version(HttpVersion::Auto)
            .with_body_limit(self.max_body_size)
            .with_body_idle_timeout(self.body_idle)
            .with_head_timeout(self.head_timeout)
            .raise_file_limit(self.raise_file_limit)
            .reuse_port(self.reuse_port)
            .drain_delay(self.drain_delay)
            .shutdown_timeout(self.shutdown_grace);
        if let Some(cors) = self.cors_config {
            tcp = tcp.with_cors(cors);
        }
        if let Some(workers) = self.workers {
            tcp = tcp.with_workers(workers);
        }
        if let Some(cap) = self.max_connections {
            tcp = tcp.max_connections(cap);
        }

        let udp = Http3Server::new(self.service)
            .with_body_limit(self.max_body_size)
            .listen(addr, h3_tls);

        // Whichever stops first stops the pair. A half that failed to bind
        // is the usual reason, and that error is this function's answer.
        tokio::select! {
            outcome = tcp.listen(addr) => outcome,
            outcome = udp => outcome,
        }
    }
}
