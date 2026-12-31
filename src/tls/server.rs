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

use tokio_rustls::TlsAcceptor;

use super::accept::{tls_accept_loop, Secured};
use super::TlsConfig;
use crate::error::{Error, Result};
use crate::router::CorsConfig;
use crate::server::accept;
use crate::server::{HttpVersion, DEFAULT_SHUTDOWN_GRACE};


/// Server builder with HTTPS support
pub struct SecureServer<S> {
    service: S,
    tls_config: Option<TlsConfig>,
    rustls_config: Option<Box<rustls::ServerConfig>>,
    http_version: HttpVersion,
    workers: Option<usize>,
    max_body_size: usize,
    body_idle: Duration,
    head_timeout: Duration,
    cors: Option<CorsConfig>,
    max_connections: Option<usize>,
    reuse_port: bool,
    shutdown_grace: Duration,
    drain_delay: Duration,
    raise_file_limit: bool,
    hooks: crate::server::shutdown::Hooks,
    #[cfg(feature = "acme")]
    auto_tls: Option<super::AutoTls>,
}

impl<S: crate::service::HttpService> SecureServer<S> {
    /// Create a new `SecureServer` wrapping the given service.
    ///
    /// By default no TLS is configured and ALPN offers both versions.
    pub fn new(service: S) -> Self {
        Self {
            service,
            tls_config: None,
            rustls_config: None,
            http_version: HttpVersion::Auto,
            workers: None,
            max_body_size: 10 * 1024 * 1024,
            body_idle: Duration::from_secs(30),
            head_timeout: crate::server::DEFAULT_HEAD_TIMEOUT,
            cors: None,
            max_connections: None,
            raise_file_limit: true,
            reuse_port: true,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            drain_delay: Duration::ZERO,
            hooks: Default::default(),
            #[cfg(feature = "acme")]
            auto_tls: None,
        }
    }

    /// Enable HTTPS with TLS certificates
    pub fn with_tls(mut self, tls_config: TlsConfig) -> Self {
        self.tls_config = Some(tls_config);
        self.rustls_config = None;
        #[cfg(feature = "acme")]
        {
            self.auto_tls = None;
        }
        self
    }

    /// Get the certificate from Let's Encrypt (or any ACME directory) and
    /// keep it renewed. Needs the `acme` feature.
    ///
    /// ```rust,no_run
    /// # use toxi_core::{tls::{AutoTls, SecureServer}, Router};
    /// # async fn run(router: Router) -> toxi_core::Result<()> {
    /// SecureServer::new(router)
    ///     .auto_tls(AutoTls::new(["example.com"]).contact("admin@example.com"))
    ///     .listen("0.0.0.0:443".parse().unwrap())
    ///     .await
    /// # }
    /// ```
    ///
    /// The listener answers the TLS-ALPN-01 challenge on its own port, so
    /// that port has to be 443 as the internet sees it. A cached
    /// certificate is served from the first handshake; renewal runs in the
    /// background and a failed one keeps the old certificate in service.
    /// Replaces [`with_tls`](Self::with_tls) and
    /// [`with_rustls_config`](Self::with_rustls_config).
    #[cfg(feature = "acme")]
    pub fn auto_tls(mut self, auto: impl Into<super::AutoTls>) -> Self {
        self.auto_tls = Some(auto.into());
        self.tls_config = None;
        self.rustls_config = None;
        self
    }

    /// Enable HTTPS from a `rustls::ServerConfig` the caller built.
    ///
    /// The escape hatch for anything [`TlsConfig`] does not express: a
    /// client certificate verifier, SNI resolving to more than one
    /// certificate, a pinned cipher list. It replaces a [`with_tls`] call
    /// rather than adding to one.
    ///
    /// ALPN is left alone when the config already names protocols, and
    /// filled in from [`with_http_version`] when it does not, so an
    /// injected config does not have to repeat the version choice.
    ///
    /// [`with_tls`]: Self::with_tls
    /// [`with_http_version`]: Self::with_http_version
    pub fn with_rustls_config(mut self, config: rustls::ServerConfig) -> Self {
        self.rustls_config = Some(Box::new(config));
        self.tls_config = None;
        #[cfg(feature = "acme")]
        {
            self.auto_tls = None;
        }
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

    /// How long a client has, in total, to deliver a request head.
    /// Default is 75 seconds.
    ///
    /// A total, not an idle window, so a client dribbling a byte at a time
    /// is cut off rather than held. The clock runs from the first byte of
    /// a head, so an idle keep-alive connection is not on it.
    pub fn with_head_timeout(mut self, total: Duration) -> Self {
        self.head_timeout = total.max(Duration::from_millis(1));
        self
    }

    /// CORS settings, applied to every response including errors.
    pub fn with_cors(mut self, cors_config: CorsConfig) -> Self {
        self.cors = Some(cors_config);
        self
    }

    /// Cap concurrent connections, across every worker.
    pub fn max_connections(mut self, total: usize) -> Self {
        self.max_connections = Some(total.max(1));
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

    /// Also start a graceful shutdown when `signal` finishes, as well as
    /// on Ctrl-C or SIGTERM.
    pub fn with_graceful_shutdown(mut self, signal: impl std::future::Future<Output = ()> + Send + 'static) -> Self {
        self.hooks.set_signal(signal);
        self
    }

    /// Stop with a [`ShutdownHandle`](crate::server::ShutdownHandle), and
    /// follow the stop from elsewhere in the app.
    pub fn with_shutdown_handle(mut self, handle: crate::server::ShutdownHandle) -> Self {
        self.hooks.set_handle(handle);
        self
    }

    /// Start the server.
    ///
    /// Handles SIGTERM and Ctrl-C: the listener closes at once, live
    /// connections are told to finish and stop, and whatever is still
    /// running at the deadline is dropped.
    pub async fn listen(mut self, addr: SocketAddr) -> Result<()> {
        let (alpn, version_str): (&[&[u8]], &str) = match self.http_version {
            HttpVersion::Http1 => (&[b"http/1.1"], "HTTP/1.1"),
            HttpVersion::Http2 => (&[b"h2"], "HTTP/2"),
            HttpVersion::Auto => (&[b"h2", b"http/1.1"], "HTTP/1.1 + HTTP/2 (ALPN)"),
        };

        // Without a certificate there is no handshake to do, so hand the
        // whole thing to the cleartext server, which carries the same
        // settings and the HTTP/1.1 codec as well.
        // held until listen returns: dropping the last handle stops renewal
        #[cfg(feature = "acme")]
        let _auto = match self.auto_tls.take() {
            Some(auto) => {
                self.rustls_config = Some(Box::new(auto.rustls_config(alpn)?));
                auto.start()?;
                Some(auto)
            }
            None => None,
        };

        let server_config = match (self.tls_config.take(), self.rustls_config.take()) {
            (Some(tls_config), _) => tls_config.load_config_for_protocols(alpn)?,
            (None, Some(mut ready)) => {
                if ready.alpn_protocols.is_empty() {
                    ready.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
                }
                *ready
            }
            (None, None) => return self.cleartext(addr, version_str).await,
        };
        let acceptor = TlsAcceptor::from(Arc::new(server_config));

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
            crate::server::limits::default_total_connections(descriptors.soft)
        });
        log::info!(
            "descriptor limit {} (hard {}), capping connections at {cap} across {count} workers",
            descriptors.soft,
            descriptors.hard
        );

        let secured = Secured {
            service: self.service.clone().into_http_service(),
            acceptor,
            http_version: self.http_version,
            cors: self.cors.clone(),
            max_body_size: self.max_body_size,
            body_idle: self.body_idle,
            head_timeout: self.head_timeout,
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

        let (shutdown, _stopped) = std::mem::take(&mut self.hooks).channel(None);

        if count == 1 {
            log::info!("Listening on https://{addr} ({version_str})");
            let listener = accept::bind(addr, reuse_port)?;
            return tls_accept_loop(listener, secured, shutdown, grace, drain_delay, true, None).await;
        }

        log::info!("Listening on https://{addr} ({version_str}, {count} workers)");

        // Bind the first listener on this thread, so a bad address fails
        // here, where the error can still be returned, rather than inside a
        // worker thread.
        let mut first = Some(accept::bind(addr, reuse_port)?);
        let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<Result<()>>(count);
        let mut peers = accept::Balance::split(count).into_iter();

        for index in 0..count {
            let peers = peers.next();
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
                            Some(std_listener) => accept::WorkerListener::new(std_listener)?,
                            None => accept::WorkerListener::bind(addr, reuse_port)?,
                        };
                        tls_accept_loop(listener, secured, shutdown, grace, drain_delay, index == 0, peers)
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
            .with_head_timeout(self.head_timeout)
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
        server.hooks = self.hooks;
        server.listen(addr).await
    }
}
