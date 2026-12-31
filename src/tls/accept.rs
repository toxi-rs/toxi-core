//! The TLS accept loop and what it does with one connection.
//!
//! Split out of `server.rs`, which holds the builder. The loop here is the
//! cleartext one in `server::accept` with a handshake in front of it and
//! ALPN deciding the version.

use std::sync::Arc;
use std::time::Duration;

use hyper::server::conn::{http1, http2};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tower_service::Service;

use crate::error::{Error, Result};
use crate::router::CorsConfig;
use crate::server::accept;
use crate::server::{BodyAdapter, HttpVersion};
use crate::types::{ToxiRequest, ToxiResponse};

/// Everything one TLS connection needs, cloned per connection.
pub(super) struct Secured<S> {
    pub(super) service: S,
    pub(super) acceptor: TlsAcceptor,
    pub(super) http_version: HttpVersion,
    pub(super) cors: Option<CorsConfig>,
    pub(super) max_body_size: usize,
    pub(super) body_idle: Duration,
    pub(super) head_timeout: Duration,
    pub(super) permits: Option<Arc<tokio::sync::Semaphore>>,
}

impl<S: Clone> Clone for Secured<S> {
    fn clone(&self) -> Self {
        Self {
            service: self.service.clone(),
            acceptor: self.acceptor.clone(),
            http_version: self.http_version,
            cors: self.cors.clone(),
            max_body_size: self.max_body_size,
            body_idle: self.body_idle,
            head_timeout: self.head_timeout,
            permits: self.permits.clone(),
        }
    }
}

/// Accept TLS connections on one listener until told to stop, then drain.
pub(super) async fn tls_accept_loop<S, L>(
    listener: L,
    secured: Secured<S>,
    mut shutdown: watch::Receiver<bool>,
    grace: Duration,
    drain_delay: Duration,
    announce: bool,
    mut peers: Option<accept::Peers<std::net::TcpStream>>,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    L: accept::Listener<Io = TcpStream, Moved = std::net::TcpStream>,
{
    let (drain, mut drained) = tokio::sync::mpsc::channel::<()>(1);
    // Connections are told to stop only once the listener has actually
    // closed, which is not the same instant as the signal when there is a
    // drain delay.
    let (conn_tx, conn_rx) = watch::channel(false);
    let mut stop_accepting_at: Option<tokio::time::Instant> = None;

    loop {
        tokio::select! {
            accepted = accept::next(&listener, peers.is_some()) => {
                let stream = match accepted {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        // Returning here would drop this worker along with
                        // every connection on it. EMFILE and ENFILE are the
                        // ones that matter, they arrive when the server is
                        // busiest, and they clear as in-flight connections
                        // hand their descriptors back.
                        let out_of_descriptors =
                            matches!(e.raw_os_error(), Some(code) if code == 24 || code == 23);
                        if out_of_descriptors {
                            accept::report_out_of_descriptors(&e);
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        } else {
                            log::debug!("TLS accept failed: {e}");
                        }
                        continue;
                    }
                };

                let permit = match &secured.permits {
                    Some(permits) => match permits.clone().try_acquire_owned() {
                        Ok(permit) => Some(permit),
                        Err(_) => {
                            log::debug!("at the connection limit, dropping a connection");
                            continue;
                        }
                    },
                    None => None,
                };
                // before the handshake, so that work is spread too
                if let Some(here) = accept::settle::<L>(&peers, stream, permit) {
                    spawn_tls::<S, L>(here, &secured, &conn_rx, &drain);
                }
            }
            moving = accept::moved_in(&mut peers) => {
                if let Some(here) = moving.and_then(|m| accept::take::<L>(m, &peers)) {
                    spawn_tls::<S, L>(here, &secured, &conn_rx, &drain);
                }
            }
            _ = shutdown.changed(), if stop_accepting_at.is_none() => {
                if drain_delay.is_zero() {
                    break;
                }
                if announce {
                    log::info!(
                        "Shutdown signalled. Still accepting TLS for {drain_delay:?} so callers can be routed away."
                    );
                }
                stop_accepting_at = Some(tokio::time::Instant::now() + drain_delay);
            }
            _ = accept::sleep_until(stop_accepting_at), if stop_accepting_at.is_some() => break,
        }
    }

    drop(listener);
    if let Some(p) = peers.as_mut() {
        p.inbox.close();
    }
    while let Some(moving) = peers.as_mut().and_then(|p| p.inbox.try_recv().ok()) {
        if let Some(here) = accept::take::<L>(moving, &peers) {
            spawn_tls::<S, L>(here, &secured, &conn_rx, &drain);
        }
    }
    drop(drain);
    let _ = conn_tx.send(true);

    if announce {
        log::info!("No longer accepting new TLS connections. Waiting for in-flight requests...");
    }
    match tokio::time::timeout(grace, drained.recv()).await {
        Ok(_) => {
            if announce {
                log::info!("Shutdown complete.");
            }
        }
        Err(_) => {
            if announce {
                log::warn!(
                    "Shutdown deadline of {grace:?} reached with requests still in flight, closing them"
                );
            }
        }
    }
    Ok(())
}

fn spawn_tls<S, L: accept::Listener<Io = TcpStream>>(
    (stream, permit, counted): accept::balance::Here<L>,
    secured: &Secured<S>,
    closing: &watch::Receiver<bool>,
    drain: &tokio::sync::mpsc::Sender<()>,
) where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let secured = secured.clone();
    let closing = closing.clone();
    let token = drain.clone();
    tokio::task::spawn(async move {
        // Nagle off, as on the cleartext path
        let _ = stream.set_nodelay(true);
        serve_tls_connection(stream, secured, closing).await;
        drop(permit);
        drop(counted);
        drop(token);
    });
}

/// Handshake one connection and serve it on whichever version ALPN picked.
async fn serve_tls_connection<S>(
    stream: TcpStream,
    secured: Secured<S>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let peer_addr = stream.peer_addr().ok().map(crate::PeerAddr::from);
    let tls_stream = match secured.acceptor.accept(stream).await {
        Ok(tls_stream) => tls_stream,
        Err(err) => {
            // A scanner, a wrong SNI or a client that gave up. Routine.
            log::debug!("TLS handshake failed: {err}");
            return;
        }
    };

    // a TLS-ALPN-01 validator only wants the handshake
    if tls_stream.get_ref().1.alpn_protocol() == Some(b"acme-tls/1") {
        return;
    }

    // Both of these are read before the stream moves into TokioIo.
    let negotiated = if matches!(secured.http_version, HttpVersion::Auto) {
        match tls_stream.get_ref().1.alpn_protocol() {
            Some(b"h2") => HttpVersion::Http2,
            _ => HttpVersion::Http1,
        }
    } else {
        secured.http_version
    };
    // Present only where the config asked for a certificate, and rustls
    // has already checked it against the trust root by this point.
    let peer = tls_stream
        .get_ref()
        .1
        .peer_certificates()
        .filter(|chain| !chain.is_empty())
        .map(|chain| crate::tls::PeerIdentity::new(chain.to_vec()));

    let io = TokioIo::new(tls_stream);
    let head_timeout = secured.head_timeout;
    let service = BodyAdapter::new(secured.service)
        .with_cors(secured.cors)
        .with_body_limit(secured.max_body_size)
        .with_body_idle_timeout(secured.body_idle)
        .with_peer_identity(peer)
        .with_peer_addr(peer_addr);
    let hyper_service = TowerToHyperService::new(service);

    let result = match negotiated {
        HttpVersion::Http1 => {
            let conn = http1::Builder::new()
                .max_buf_size(32 * 1024)
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(head_timeout)
                .serve_connection(io, hyper_service)
                .with_upgrades();
            tokio::pin!(conn);
            tokio::select! {
                outcome = conn.as_mut() => outcome,
                _ = shutdown.changed() => {
                    conn.as_mut().graceful_shutdown();
                    conn.await
                }
            }
        }
        HttpVersion::Http2 => {
            // Same values as accept.rs tune_h2. This file has its own
            // TokioExecutor, so the builder types differ and the function
            // cannot be shared. Change one, change the other.
            let mut builder = http2::Builder::new(TokioExecutor);
            let conn = builder
                .initial_stream_window_size(256 * 1024)
                .initial_connection_window_size(1024 * 1024)
                .timer(hyper_util::rt::TokioTimer::new())
                .keep_alive_interval(Duration::from_secs(30))
                .keep_alive_timeout(Duration::from_secs(20))
                .serve_connection(io, hyper_service);
            tokio::pin!(conn);
            tokio::select! {
                outcome = conn.as_mut() => outcome,
                _ = shutdown.changed() => {
                    conn.as_mut().graceful_shutdown();
                    conn.await
                }
            }
        }
        HttpVersion::Auto => unreachable!(),
    };

    if let Err(err) = result {
        let text = err.to_string();
        if text.contains("invalid HTTP method") || text.contains("invalid HTTP version") {
            log::warn!(
                "TLS connection error: protocol mismatch. The client or proxy sent \
                 incompatible traffic. Original error: {err}"
            );
        } else {
            log::debug!("TLS connection closed: {err}");
        }
    }
}

// Executor for HTTP/2
#[derive(Clone)]
struct TokioExecutor;

impl<F> hyper::rt::Executor<F> for TokioExecutor
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, fut: F) {
        tokio::task::spawn(fut);
    }
}
