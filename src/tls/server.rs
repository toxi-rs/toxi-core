//! The HTTPS listener.
//!
//! Everything the cleartext [`Server`](crate::server::Server) does, over
//! TLS: CORS, body limits and idle windows, a connection cap, per-core
//! workers over SO_REUSEPORT, and a graceful shutdown that waits for
//! in-flight requests. A TLS listener is the one facing the internet, so it
//! is the one that needs all of it.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use hyper::server::conn::{http1, http2};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tower_service::Service;

use super::TlsConfig;
use crate::error::{Error, Result};
use crate::router::CorsConfig;
use crate::server::accept;
use crate::server::{BodyAdapter, HttpVersion, DEFAULT_SHUTDOWN_GRACE};
use crate::types::{ToxiRequest, ToxiResponse};

/// Everything one TLS connection needs, cloned per connection.
struct Secured<S> {
    service: S,
    acceptor: TlsAcceptor,
    http_version: HttpVersion,
    cors: Option<CorsConfig>,
    max_body_size: usize,
    body_idle: Duration,
    permits: Option<Arc<tokio::sync::Semaphore>>,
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
            permits: self.permits.clone(),
        }
    }
}

/// Server builder with HTTPS support
pub struct SecureServer<S> {
    service: S,
    tls_config: Option<TlsConfig>,
    http_version: HttpVersion,
    workers: Option<usize>,
    max_body_size: usize,
    body_idle: Duration,
    cors: Option<CorsConfig>,
    max_connections: Option<usize>,
    reuse_port: bool,
    shutdown_grace: Duration,
    drain_delay: Duration,
    raise_file_limit: bool,
}

impl<S> SecureServer<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    /// Create a new `SecureServer` wrapping the given service.
    ///
    /// By default no TLS is configured and ALPN offers both versions.
    pub fn new(service: S) -> Self {
        Self {
            service,
            tls_config: None,
            http_version: HttpVersion::Auto,
            workers: None,
            max_body_size: 10 * 1024 * 1024,
            body_idle: Duration::from_secs(30),
            cors: None,
            max_connections: None,
            raise_file_limit: true,
            reuse_port: true,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            drain_delay: Duration::ZERO,
        }
    }

    /// Enable HTTPS with TLS certificates
    pub fn with_tls(mut self, tls_config: TlsConfig) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    /// Set HTTP version
    pub fn with_http_version(mut self, version: HttpVersion) -> Self {
        self.http_version = version;
        self
    }

    /// How many accept loops to run, one per core by default.
    ///
    /// Each worker owns a listener of its own over SO_REUSEPORT with a
    /// single-threaded runtime behind it, so the kernel spreads incoming
    /// connections and a connection is handshaken and served on the core
    /// that accepted it. A single accept loop cannot keep much more than
    /// one core busy once TLS handshakes are in the path, however many
    /// cores the runtime behind it has.
    ///
    /// Per listener, not per process: this and every other listener in the
    /// process each default to one per core, so they multiply.
    pub fn with_workers(mut self, count: usize) -> Self {
        self.workers = Some(count.max(1));
        self
    }

    /// Largest request body accepted, 10 MB by default.
    pub fn with_body_limit(mut self, max_bytes: usize) -> Self {
        self.max_body_size = max_bytes;
        self
    }

    /// How long a request body may go without delivering a byte before the
    /// request is refused. Default is 30 seconds.
    ///
    /// An idle limit, not a total one: an upload that keeps arriving is
    /// never cut off, however long it takes.
    pub fn with_body_idle_timeout(mut self, idle: Duration) -> Self {
        self.body_idle = idle.max(Duration::from_millis(1));
        self
    }

    /// CORS settings, applied to every response including errors.
    pub fn with_cors(mut self, cors_config: CorsConfig) -> Self {
        self.cors = Some(cors_config);
        self
    }

    /// Cap concurrent connections per worker. Unset means no cap.
    pub fn max_connections(mut self, per_worker: usize) -> Self {
        self.max_connections = Some(per_worker.max(1));
        self
    }

    /// Whether to raise the soft descriptor limit toward the hard limit at
    /// startup. On by default. See [`Server::raise_file_limit`].
    ///
    /// [`Server::raise_file_limit`]: crate::server::Server::raise_file_limit
    pub fn raise_file_limit(mut self, raise: bool) -> Self {
        self.raise_file_limit = raise;
        self
    }

    /// Share the listening address through SO_REUSEPORT. On by default; see
    /// [`Server::reuse_port`](crate::server::Server::reuse_port).
    pub fn reuse_port(mut self, share: bool) -> Self {
        self.reuse_port = share;
        self
    }

    /// Keep accepting for this long after the shutdown signal, before the
    /// listener closes and the drain begins. Zero by default; see
    /// [`Server::drain_delay`](crate::server::Server::drain_delay).
    pub fn drain_delay(mut self, delay: Duration) -> Self {
        self.drain_delay = delay;
        self
    }

    /// How long a shutdown waits for in-flight requests before closing
    /// them. Default is 30 seconds.
    pub fn shutdown_timeout(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    /// Start the server.
    ///
    /// Handles SIGTERM and Ctrl-C: the listener closes at once, live
    /// connections are told to finish and stop, and whatever is still
    /// running at the deadline is dropped.
    pub async fn listen(self, addr: SocketAddr) -> Result<()> {
        let (alpn, version_str): (&[&[u8]], &str) = match self.http_version {
            HttpVersion::Http1 => (&[b"http/1.1"], "HTTP/1.1"),
            HttpVersion::Http2 => (&[b"h2"], "HTTP/2"),
            HttpVersion::Auto => (&[b"h2", b"http/1.1"], "HTTP/1.1 + HTTP/2 (ALPN)"),
        };

        // Without a certificate there is no handshake to do, so hand the
        // whole thing to the cleartext server, which carries the same
        // settings and the HTTP/1.1 codec as well.
        let Some(tls_config) = &self.tls_config else {
            return self.cleartext(addr, version_str).await;
        };
        let acceptor = TlsAcceptor::from(Arc::new(tls_config.load_config_for_protocols(alpn)?));

        let count = self
            .workers
            .unwrap_or_else(accept::default_workers)
            .max(1);

        let descriptors = if self.raise_file_limit {
            crate::server::limits::raise()
        } else {
            crate::server::limits::current()
        };
        let cap = self.max_connections.unwrap_or_else(|| {
            crate::server::limits::default_max_connections(descriptors.soft, count)
        });
        log::info!(
            "descriptor limit {} (hard {}), capping connections at {cap} per worker across {count}",
            descriptors.soft,
            descriptors.hard
        );

        let secured = Secured {
            service: self.service.clone(),
            acceptor,
            http_version: self.http_version,
            cors: self.cors.clone(),
            max_body_size: self.max_body_size,
            body_idle: self.body_idle,
            permits: Some(Arc::new(tokio::sync::Semaphore::new(cap))),
        };
        let reuse_port = self.reuse_port && accept::reuseport_supported();
        let grace = self.shutdown_grace;
        let drain_delay = self.drain_delay;

        if reuse_port && accept::port_already_held(addr) {
            log::warn!(
                "{addr} is already held by another socket; binding anyway through SO_REUSEPORT. \
                 Both processes will be given connections until the other one exits."
            );
        }

        let shutdown = accept::shutdown_channel();

        if count == 1 {
            log::info!("Listening on https://{addr} ({version_str})");
            let listener = accept::bind(addr, reuse_port)?;
            return tls_accept_loop(listener, secured, shutdown, grace, drain_delay, true).await;
        }

        log::info!("Listening on https://{addr} ({version_str}, {count} workers)");

        // Bind the first listener on this thread, so a bad address fails
        // here, where the error can still be returned, rather than inside a
        // worker thread.
        let mut first = Some(accept::bind(addr, reuse_port)?);
        let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<Result<()>>(count);

        for index in 0..count {
            let secured = secured.clone();
            let shutdown = shutdown.clone();
            let done = done_tx.clone();
            let listener = first.take().map(|l| l.into_std()).transpose()?;

            std::thread::Builder::new()
                .name(format!("toxi-tls-{index}"))
                .spawn(move || {
                    let runtime = match tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        Ok(runtime) => runtime,
                        Err(e) => {
                            let _ = done.blocking_send(Err(Error::InternalServerError(format!(
                                "tls worker runtime: {e}"
                            ))));
                            return;
                        }
                    };

                    let outcome = runtime.block_on(async move {
                        let listener = match listener {
                            Some(std_listener) => {
                                std_listener.set_nonblocking(true)?;
                                TcpListener::from_std(std_listener)?
                            }
                            None => accept::bind(addr, reuse_port)?,
                        };
                        tls_accept_loop(listener, secured, shutdown, grace, drain_delay, index == 0)
                            .await
                    });
                    let _ = done.blocking_send(outcome);
                })
                .map_err(|e| Error::InternalServerError(format!("tls worker thread: {e}")))?;
        }
        drop(done_tx);

        let mut first_error = None;
        while let Some(outcome) = done_rx.recv().await {
            if let Err(e) = outcome {
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// No certificate configured.
    async fn cleartext(self, addr: SocketAddr, version_str: &str) -> Result<()> {
        log::info!("No TLS configured, serving cleartext on http://{addr} ({version_str})");
        let mut server = crate::server::Server::new(self.service)
            .with_http_version(self.http_version)
            .with_body_limit(self.max_body_size)
            .with_body_idle_timeout(self.body_idle)
            .reuse_port(self.reuse_port)
            .drain_delay(self.drain_delay)
            .shutdown_timeout(self.shutdown_grace);
        if let Some(cors) = self.cors {
            server = server.with_cors(cors);
        }
        if let Some(workers) = self.workers {
            server = server.workers(workers);
        }
        if let Some(cap) = self.max_connections {
            server = server.max_connections(cap);
        }
        server = server.raise_file_limit(self.raise_file_limit);
        server.listen(addr).await
    }
}

/// Accept TLS connections on one listener until told to stop, then drain.
async fn tls_accept_loop<S>(
    listener: TcpListener,
    secured: Secured<S>,
    mut shutdown: watch::Receiver<bool>,
    grace: Duration,
    drain_delay: Duration,
    announce: bool,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let (drain, mut drained) = tokio::sync::mpsc::channel::<()>(1);
    // Connections are told to stop only once the listener has actually
    // closed, which is not the same instant as the signal when there is a
    // drain delay.
    let (conn_tx, conn_rx) = watch::channel(false);
    let mut stop_accepting_at: Option<tokio::time::Instant> = None;

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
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

                // Nagle off, for the same reason the cleartext path turns
                // it off: small responses stall behind delayed ACKs.
                let _ = stream.set_nodelay(true);

                let secured = secured.clone();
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
                let closing = conn_rx.clone();
                let token = drain.clone();
                tokio::task::spawn(async move {
                    serve_tls_connection(stream, secured, closing).await;
                    drop(permit);
                    drop(token);
                });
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

/// Handshake one connection and serve it on whichever version ALPN picked.
async fn serve_tls_connection<S>(
    stream: TcpStream,
    secured: Secured<S>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let tls_stream = match secured.acceptor.accept(stream).await {
        Ok(tls_stream) => tls_stream,
        Err(err) => {
            // A scanner, a wrong SNI or a client that gave up. Routine.
            log::debug!("TLS handshake failed: {err}");
            return;
        }
    };

    // Read the negotiated protocol before the stream moves into TokioIo.
    let negotiated = if matches!(secured.http_version, HttpVersion::Auto) {
        match tls_stream.get_ref().1.alpn_protocol() {
            Some(b"h2") => HttpVersion::Http2,
            _ => HttpVersion::Http1,
        }
    } else {
        secured.http_version
    };

    let io = TokioIo::new(tls_stream);
    let service = BodyAdapter::new(secured.service)
        .with_cors(secured.cors)
        .with_body_limit(secured.max_body_size)
        .with_body_idle_timeout(secured.body_idle);
    let hyper_service = TowerToHyperService::new(service);

    let result = match negotiated {
        HttpVersion::Http1 => {
            let conn = http1::Builder::new()
                .max_buf_size(32 * 1024)
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(Duration::from_secs(75))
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
