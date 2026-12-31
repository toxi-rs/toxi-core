#![cfg(feature = "http3")]

//! HTTP/3 over QUIC.
//!
//! quinn carries the transport, the `h3` crate the HTTP layer. Requests come
//! out as ordinary `ToxiRequest`s and go through the same `Service` as the
//! TCP paths, so a router does not know which one it is on.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use h3::server::RequestStream;
use http::{Request, Response};
use http_body_util::BodyExt;
use quinn::{Endpoint, ServerConfig as QuinnServerConfig};
use rustls::ServerConfig;
use tokio::sync::{mpsc, watch, Semaphore};
use tower_service::Service;

use crate::error::Result;
use crate::types::{Body, ToxiRequest, ToxiResponse};

/// Request bodies over QUIC are capped the same way the TCP paths cap them.
const MAX_BODY: usize = 10 * 1024 * 1024;

pub struct Http3Server<S> {
    service: S,
    max_body: usize,
    max_connections: Option<usize>,
    shutdown_grace: Duration,
    hooks: crate::server::shutdown::Hooks,
    #[cfg(feature = "webtransport")]
    pub(crate) webtransport: crate::server::webtransport::Routes,
}

impl<S: crate::service::HttpService> Http3Server<S> {
    pub fn new(service: S) -> Self {
        Self {
            service,
            max_body: MAX_BODY,
            max_connections: None,
            shutdown_grace: crate::server::DEFAULT_SHUTDOWN_GRACE,
            hooks: Default::default(),
            #[cfg(feature = "webtransport")]
            webtransport: Default::default(),
        }
    }

    /// Refuse request bodies larger than this.
    pub fn with_body_limit(mut self, max_bytes: usize) -> Self {
        self.max_body = max_bytes;
        self
    }

    /// Cap concurrent QUIC connections. A client past the cap is refused
    /// during the handshake and can retry or fall back to TCP.
    ///
    /// Unset, there is no cap. QUIC connections share one UDP socket, so
    /// the descriptor limit that bounds the TCP listeners does not apply.
    pub fn max_connections(mut self, total: usize) -> Self {
        self.max_connections = Some(total.max(1));
        self
    }

    /// How long a shutdown waits for in-flight requests. 30 seconds by
    /// default, the same as [`Server`](crate::Server).
    pub fn shutdown_timeout(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    /// Also shut down when `signal` finishes, as well as on Ctrl-C or
    /// SIGTERM. Handy for running beside another listener, or in tests.
    pub fn with_shutdown_signal(mut self, signal: impl Future<Output = ()> + Send + 'static) -> Self {
        self.hooks.set_signal(signal);
        self
    }

    /// Stop with a [`ShutdownHandle`](crate::server::ShutdownHandle), and
    /// follow the stop from elsewhere in the app. One handle given to this
    /// and to the TCP listener beside it stops both.
    pub fn with_shutdown_handle(mut self, handle: crate::server::ShutdownHandle) -> Self {
        self.hooks.set_handle(handle);
        self
    }

    /// Serve on `addr` with a [`TlsConfig`](crate::tls::TlsConfig), the
    /// same type [`SecureServer`](crate::tls::SecureServer) takes.
    ///
    /// Client certificates work as they do over TCP:
    /// `require_client_auth` refuses a client without one signed by the
    /// given CA, `request_client_auth` serves both, and a verified chain
    /// reaches a handler as [`PeerIdentity`](crate::tls::PeerIdentity).
    /// ALPN is set to `h3`.
    pub async fn listen_tls(self, addr: SocketAddr, tls: &crate::tls::TlsConfig) -> Result<()> {
        let config = tls.load_config_for_protocols(&[b"h3"])?;
        self.listen(addr, config).await
    }

    /// Serve on `addr` with a rustls config you built.
    ///
    /// A config with a client certificate verifier asks for client
    /// certificates, and a verified chain reaches handlers as
    /// [`PeerIdentity`](crate::tls::PeerIdentity).
    ///
    /// Ctrl-C or SIGTERM (or the [`with_shutdown_signal`](Self::with_shutdown_signal)
    /// future) stops new connections, sends each open one a GOAWAY, waits
    /// up to [`shutdown_timeout`](Self::shutdown_timeout) for requests in
    /// flight, then closes the endpoint and returns.
    pub async fn listen(mut self, addr: SocketAddr, mut tls_config: ServerConfig) -> Result<()> {
        // A QUIC handshake with no ALPN is rejected by every HTTP/3 client, so
        // set it here rather than trusting the caller to have done it.
        if !tls_config.alpn_protocols.iter().any(|p| p == b"h3") {
            tls_config.alpn_protocols = vec![b"h3".to_vec()];
        }

        let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(Arc::new(tls_config))
            .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;
        let endpoint = Endpoint::server(QuinnServerConfig::with_crypto(Arc::new(crypto)), addr)
            .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;

        log::info!("Listening on https://{addr} (HTTP/3)");

        let (mut shutdown, _stopped) = std::mem::take(&mut self.hooks).channel(None);
        let permits = self.max_connections.map(|cap| Arc::new(Semaphore::new(cap)));
        // every connection task holds a sender; recv gives None once the
        // last one is gone
        let (drain, mut drained) = mpsc::channel::<()>(1);
        let (closing_tx, closing) = watch::channel(false);

        loop {
            let incoming = tokio::select! {
                incoming = endpoint.accept() => match incoming {
                    Some(incoming) => incoming,
                    None => break,
                },
                _ = shutdown.changed() => break,
            };
            let permit = match &permits {
                Some(permits) => match permits.clone().try_acquire_owned() {
                    Ok(permit) => Some(permit),
                    Err(_) => {
                        log::debug!("at the HTTP/3 connection limit, refusing a connection");
                        incoming.refuse();
                        continue;
                    }
                },
                None => None,
            };
            let service = self.service.clone().into_http_service();
            let max_body = self.max_body;
            let token = drain.clone();
            let closing = closing.clone();
            #[cfg(feature = "webtransport")]
            let routes = self.webtransport.clone();
            tokio::spawn(async move {
                let _held = (permit, token);
                let conn = match incoming.await {
                    Ok(c) => c,
                    Err(e) => {
                        log::debug!("quic handshake failed: {e}");
                        return;
                    }
                };
                #[cfg(feature = "webtransport")]
                if !routes.is_empty() {
                    let peer = H3Peer::of(&conn);
                    let served = crate::server::webtransport::serve_connection(conn, service, max_body, peer, routes);
                    if let Err(e) = served.await {
                        log::debug!("h3 connection ended: {e}");
                    }
                    return;
                }
                if let Err(e) = Http3Server::<S::Service>::handle_connection(conn, service, max_body, closing).await {
                    log::debug!("h3 connection ended: {e}");
                }
            });
        }

        // Refuse new handshakes from here; the socket stays up so the
        // open connections can finish.
        endpoint.set_server_config(None);
        drop(drain);
        let _ = closing_tx.send(true);
        log::info!("HTTP/3 no longer accepting new connections. Waiting for in-flight requests...");

        if tokio::time::timeout(self.shutdown_grace, drained.recv()).await.is_err() {
            log::warn!(
                "HTTP/3 shutdown deadline of {:?} reached with requests still in flight, closing them",
                self.shutdown_grace
            );
        }
        endpoint.close(quinn::VarInt::from_u32(0x100), b"shutting down");
        // lets the close frames go out; bounded in case a peer never answers
        let _ = tokio::time::timeout(Duration::from_secs(1), endpoint.wait_idle()).await;
        Ok(())
    }

}

impl<S> Http3Server<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = crate::error::Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    async fn handle_connection(
        quic_conn: quinn::Connection,
        service: S,
        max_body: usize,
        mut closing: watch::Receiver<bool>,
    ) -> Result<()> {
        let peer = H3Peer::of(&quic_conn);
        let quic = quic_conn.clone();

        let mut h3_conn = h3::server::Connection::new(h3_quinn::Connection::new(quic_conn))
            .await
            .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;

        // Dropping h3_conn closes the connection, so it has to outlive the
        // streams it spawned. Each holds a sender; recv is None when all are done.
        let (live, mut done) = mpsc::channel::<()>(1);

        loop {
            // the watch guard is not Send, so it is dropped inside here
            let told = async {
                let _ = closing.wait_for(|c| *c).await;
            };
            let accepted = tokio::select! {
                accepted = h3_conn.accept() => Some(accepted),
                _ = told => None,
            };
            let Some(accepted) = accepted else {
                // GOAWAY: what was accepted is served, nothing new is
                let _ = h3_conn.shutdown(1).await;
                break;
            };
            match accepted {
                Ok(Some(resolver)) => {
                    let service = service.clone();
                    let peer = peer.clone();
                    let live = live.clone();
                    // one task per stream. awaiting here instead served a
                    // connection's 64 streams one at a time.
                    tokio::spawn(async move {
                        let _live = live;
                        let (req, stream) = match resolver.resolve_request().await {
                            Ok(pair) => pair,
                            Err(e) => {
                                log::debug!("h3 request header error: {e}");
                                return;
                            }
                        };
                        if let Err(e) = Self::handle_request(req, stream, service, max_body, peer).await {
                            log::debug!("h3 request failed: {e}");
                        }
                    });
                }
                Ok(None) => break,
                Err(e) => {
                    log::debug!("h3 accept: {e}");
                    break;
                }
            }
        }

        drop(live);
        let _ = done.recv().await;
        // A finished stream can still have data in flight, and closing the
        // connection now would throw it away. After a GOAWAY the client
        // closes once its responses are in; give it a moment to.
        let _ = tokio::time::timeout(Duration::from_secs(1), quic.closed()).await;
        Ok(())
    }

    pub(crate) async fn handle_request(
        h3_request: Request<()>,
        mut stream: RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
        mut service: S,
        max_body: usize,
        peer: H3Peer,
    ) -> Result<()> {
        let (parts, _) = h3_request.into_parts();

        // The body used to be thrown away here and every POST saw an empty one.
        let mut buf = BytesMut::new();
        loop {
            match stream.recv_data().await {
                Ok(Some(mut chunk)) => {
                    if buf.len() + chunk.remaining() > max_body {
                        let _ = stream
                            .send_response(Response::builder().status(413).body(()).unwrap())
                            .await;
                        return stream.finish().await.map_err(wrap);
                    }
                    buf.extend_from_slice(chunk.copy_to_bytes(chunk.remaining()).as_ref());
                }
                Ok(None) => break,
                Err(e) => return Err(wrap(e)),
            }
        }

        let body = if buf.is_empty() { Body::empty() } else { Body::from(buf.freeze()) };
        let mut toxi_req = Request::from_parts(parts, body);
        peer.stamp(toxi_req.extensions_mut());

        // Kept for the log line, which is written after the request has
        // been consumed and is the only place a 5xx's detail survives.
        let method = toxi_req.method().clone();
        let uri = toxi_req.uri().clone();

        let called = match crate::service::ready(&mut service).await {
            Ok(()) => service.call(toxi_req).await,
            Err(e) => Err(e),
        };
        let response = match called {
            Ok(r) => r,
            Err(e) => {
                crate::server::adapter::log_failure(&method, &uri, &e);
                ToxiResponse::from(e)
            }
        };

        let (res_parts, res_body) = response.into_inner().into_parts();
        let collected = res_body.collect().await.map_err(wrap)?;
        // trailers ride the same stream, after the data
        let trailers = collected.trailers().cloned();
        let bytes = collected.to_bytes();

        stream
            .send_response(Response::from_parts(res_parts, ()))
            .await
            .map_err(wrap)?;

        if !bytes.is_empty() {
            stream.send_data(bytes).await.map_err(wrap)?;
        }
        if let Some(t) = trailers {
            stream.send_trailers(t).await.map_err(wrap)?;
        }

        stream.finish().await.map_err(wrap)
    }
}

/// Who a QUIC connection is from: its address, and the verified client
/// chain if there was one.
#[derive(Clone)]
pub(crate) struct H3Peer {
    identity: Option<crate::tls::PeerIdentity>,
    addr: crate::PeerAddr,
}

impl H3Peer {
    pub(crate) fn of(conn: &quinn::Connection) -> Self {
        // rustls hands quinn the verified chain, if there was one
        let identity = conn
            .peer_identity()
            .and_then(|any| any.downcast::<Vec<rustls::pki_types::CertificateDer<'static>>>().ok())
            .map(|chain| crate::tls::PeerIdentity::new(*chain));
        H3Peer { identity, addr: crate::PeerAddr::from(conn.remote_address()) }
    }

    pub(crate) fn stamp(&self, extensions: &mut http::Extensions) {
        if let Some(identity) = &self.identity {
            extensions.insert(identity.clone());
        }
        extensions.insert(self.addr.clone());
    }
}

fn wrap<E: std::fmt::Display>(e: E) -> crate::error::Error {
    crate::error::Error::InternalServerError(e.to_string())
}

/// A rustls config for HTTP/3: the given certificate pair, ALPN `h3`.
pub fn create_tls_config(cert_pem: &str, key_pem: &str) -> Result<ServerConfig> {
    build_tls_config(cert_pem, key_pem, None)
}

/// [`create_tls_config`] that also checks client certificates against
/// `auth`, the same [`ClientAuth`](crate::tls::ClientAuth) a
/// [`TlsConfig`](crate::tls::TlsConfig) carries.
pub fn create_tls_config_with_client_auth(
    cert_pem: &str,
    key_pem: &str,
    auth: &crate::tls::ClientAuth,
) -> Result<ServerConfig> {
    build_tls_config(cert_pem, key_pem, Some(auth))
}

fn build_tls_config(
    cert_pem: &str,
    key_pem: &str,
    auth: Option<&crate::tls::ClientAuth>,
) -> Result<ServerConfig> {
    use rustls_pemfile::{certs, pkcs8_private_keys};
    use std::io::Cursor;

    let cert_chain = certs(&mut Cursor::new(cert_pem))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;

    let mut keys = pkcs8_private_keys(&mut Cursor::new(key_pem))
        .collect::<std::result::Result<Vec<_>, _>>()?;

    if keys.is_empty() {
        return Err(crate::error::Error::InternalServerError("No private keys found".to_string()));
    }

    // Named, not inferred. rustls infers from its own crate features, which
    // say nothing about which provider this crate chose.
    let provider = crate::tls::default_provider();
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;
    let builder = match auth {
        None => builder.with_no_client_auth(),
        Some(auth) => builder.with_client_cert_verifier(crate::tls::client_verifier(auth, provider)?),
    };
    let mut config = builder
        .with_single_cert(cert_chain, rustls::pki_types::PrivateKeyDer::Pkcs8(keys.remove(0)))
        .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;

    config.alpn_protocols = vec![b"h3".to_vec()];

    Ok(config)
}
