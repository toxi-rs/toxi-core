//! Binding a port and serving what arrives on it.
//!
//! [`Server`] wraps anything that is a `tower::Service` from
//! [`ToxiRequest`] to [`ToxiResponse`], which a [`Router`](crate::Router)
//! is. Every setting is a builder method and every one has a default, so
//! `Server::new(router).listen(8080)` is a complete server.
//!
//! ```rust,no_run
//! use std::time::Duration;
//! use toxi_core::{Response, Result, Router, Server};
//!
//! async fn hello() -> Result<Response> { Ok(Response::text("hi")) }
//!
//! #[tokio::main]
//! async fn main() -> Result<()> {
//!     let mut router = Router::new();
//!     router.get("/", hello);
//!
//!     Server::new(router)
//!         .workers(4)
//!         .max_connections(20_000)
//!         .with_body_limit(2 * 1024 * 1024)
//!         .with_body_idle_timeout(Duration::from_secs(15))
//!         .with_write_idle_timeout(Duration::from_secs(30))
//!         .with_head_timeout(Duration::from_secs(20))
//!         .drain_delay(Duration::from_secs(5))
//!         .shutdown_timeout(Duration::from_secs(45))
//!         .listen("0.0.0.0:8080")
//!         .await
//! }
//! ```
//!
//! | Setting | Default |
//! | --- | --- |
//! | [`workers`](Server::workers) | one per core, per listener |
//! | [`max_connections`](Server::max_connections) | derived, see [`limits::default_total_connections`](crate::server::limits::default_total_connections) |
//! | [`with_body_limit`](Server::with_body_limit) | 10 MB |
//! | [`with_body_idle_timeout`](Server::with_body_idle_timeout) | 30 seconds |
//! | [`with_write_idle_timeout`](Server::with_write_idle_timeout) | unset |
//! | [`with_head_timeout`](Server::with_head_timeout) | 75 seconds |
//! | [`reuse_port`](Server::reuse_port) | on |
//! | [`raise_file_limit`](Server::raise_file_limit) | on |
//! | [`drain_delay`](Server::drain_delay) | zero |
//! | [`shutdown_timeout`](Server::shutdown_timeout) | 30 seconds |
//! | [`with_http_version`](Server::with_http_version) | [`HttpVersion::Http1`] |
//! | [`with_cors`](Server::with_cors) | none |
//!
//! Each worker is a thread with its own single-threaded runtime and its own
//! listener sharing the address through SO_REUSEPORT, so a connection is
//! served on the core that accepted it. They share one connection
//! semaphore, which is why [`max_connections`](Server::max_connections) is
//! a figure for the whole process. See [`limits`](crate::server::limits) for how the default is
//! derived and what happens past it, and `docs/server.md` for shutdown,
//! the timeouts and the HTTP/1.1 framing rules.

use std::net::SocketAddr;
use crate::addr::ListenAddr;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};
use crate::router::CorsConfig;
use tower_service::Service;



// WebSocket upgrades are handled by route handlers via the WebSocketUpgrade extractor.
// No default WS interception here, route handlers (agent, sandbox terminal, etc.)
// receive the OnUpgrade future from hyper's request extensions.

/// How long a shutdown waits for in-flight requests by default.
///
/// Matches Kubernetes' default terminationGracePeriodSeconds, so the pod is
/// not killed partway through the drain it was asked to do.
pub const DEFAULT_SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

/// How long a request head has to arrive, in total, by default.
///
/// Generous on purpose: a 64 KiB head, the most this codec will take, needs
/// about 7 kbit/s sustained to make it, which a bad mobile link clears.
pub const DEFAULT_HEAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(75);

/// HTTP protocol version for the server.
#[derive(Debug, Clone, Copy, Default)]
pub enum HttpVersion {
    /// Serve only HTTP/1.1 (default).
    #[default]
    Http1,
    /// Serve only HTTP/2.
    Http2,
    /// Auto-detect: try HTTP/2 first, fall back to HTTP/1.1.
    Auto,
}

/// Executor for HTTP/2 connections.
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

/// HTTP/3 (QUIC) server module, enabled with the `http3` feature flag.
#[cfg(feature = "http3")]
pub mod http3_server;

#[cfg(feature = "http3")]
pub use http3_server::Http3Server;

pub(crate) mod accept;
#[cfg(feature = "h1")]
mod h1;
pub(crate) mod adapter;
mod cors;
mod bound;
#[cfg(any(feature = "serverless", feature = "idle-exit"))]
pub(crate) mod held;
#[cfg(feature = "idle-exit")]
mod idle;
pub mod limits;

pub use adapter::BodyAdapter;
use accept::Serving;

///
/// Binds a TCP listener, adapts incoming hyper requests via [`BodyAdapter`],
/// and serves them over HTTP/1.1 or HTTP/2. Supports optional CORS configuration
/// and graceful shutdown.
pub struct Server<S> {
    service: S,
    addr: Option<Result<SocketAddr>>,
    cors_config: Option<CorsConfig>,
    http_version: HttpVersion,
    max_body_size: usize,
    body_idle: std::time::Duration,
    write_idle: Option<std::time::Duration>,
    head_timeout: std::time::Duration,
    raise_file_limit: bool,
    workers: Option<usize>,
    max_connections: Option<usize>,
    reuse_port: bool,
    shutdown_grace: std::time::Duration,
    drain_delay: std::time::Duration,
    #[cfg(feature = "idle-exit")]
    idle_exit: Option<std::time::Duration>,
}

impl<S> Server<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    /// Create a new `Server` wrapping the given service.
    ///
    /// Default settings:
    /// - HTTP version: HTTP/1.1
    /// - Max body size: 10 MB
    pub fn new(service: S) -> Self {
        Self {
            service,
            addr: None,
            cors_config: None,
            http_version: HttpVersion::default(),
            max_connections: None,
            max_body_size: 10 * 1024 * 1024, // 10 MB
            body_idle: std::time::Duration::from_secs(30),
            write_idle: None,
            head_timeout: DEFAULT_HEAD_TIMEOUT,
            raise_file_limit: true,
            workers: None,
            reuse_port: true,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            drain_delay: std::time::Duration::ZERO,
            #[cfg(feature = "idle-exit")]
            idle_exit: None,
        }
    }

    /// Choose the address to listen on, and keep building.
    ///
    /// Takes a port, a string, a tuple or a `SocketAddr` - see [`ListenAddr`].
    /// An address that cannot be read is reported by [`run`](Self::run) rather
    /// than here, so the builder chain stays unbroken.
    ///
    /// ```rust,no_run
    /// # async fn example(router: toxi_core::Router) -> toxi_core::Result<()> {
    /// toxi_core::Server::new(router).bind(8080).run().await
    /// # }
    /// ```
    pub fn bind(mut self, addr: impl ListenAddr) -> Self {
        self.addr = Some(addr.listen_addr());
        self
    }

    /// Configure CORS for the server (applies to all responses including errors)
    pub fn with_cors(mut self, cors_config: CorsConfig) -> Self {
        self.cors_config = Some(cors_config);
        self
    }

    /// Set the maximum request body size in bytes.
    ///
    /// Requests exceeding this limit receive a `413 Payload Too Large` response.
    /// Default is 10 MB.
    ///
    /// ```rust,no_run
    /// # async fn example(router: toxi_core::Router, addr: &str) -> toxi_core::Result<()> {
    /// toxi_core::Server::new(router)
    ///     .with_body_limit(5 * 1024 * 1024) // 5 MB
    ///     .listen(addr)
    ///     .await
    /// # }
    /// ```
    pub fn with_body_limit(mut self, max_bytes: usize) -> Self {
        self.max_body_size = max_bytes;
        self
    }

    /// How long a request body may go without delivering a byte before the
    /// connection is dropped. Default is 30 seconds.
    ///
    /// This is an idle limit, not a total one: an upload that keeps arriving
    /// is never cut off, however long it takes. Applies to the built-in
    /// HTTP/1.1 path.
    pub fn with_body_idle_timeout(mut self, idle: std::time::Duration) -> Self {
        self.body_idle = idle.max(std::time::Duration::from_millis(1));
        self
    }

    /// How many accept loops to run.
    ///
    /// Each worker is its own thread, its own single-threaded runtime and its
    /// own listener sharing the address through SO_REUSEPORT, so a connection
    /// stays on the core that accepted it. Defaults to one per core where the
    /// platform supports it; `workers(1)` goes back to a single accept loop on
    /// the surrounding runtime.
    ///
    /// Per listener, not per process: this and every other listener in the
    /// process each default to one per core, so they multiply. A worker is
    /// a serving thread as well as an accepting one, since a connection's
    /// task runs on the runtime that accepted it.
    pub fn workers(mut self, count: usize) -> Self {
        self.workers = Some(count.max(1));
        self
    }

    /// How long a response write may be blocked on the socket before the
    /// connection is dropped. Unset means never, which is the default.
    ///
    /// This measures time blocked on the socket, not time between frames.
    /// A handler with nothing to send yet is waiting on its own body, not
    /// on the client, so an event stream that ticks once an hour is
    /// unaffected. A client that stops reading is not: once its receive
    /// window closes and our send buffer fills, the write blocks, and that
    /// is what this bounds.
    ///
    /// Worth setting on anything that streams. A reader that goes away
    /// without closing the socket otherwise holds a connection, a task and
    /// the buffers behind it for as long as the kernel keeps the socket
    /// alive, which with the default keepalive settings is two hours.
    ///
    /// Applies to the built-in HTTP/1.1 path.
    pub fn with_write_idle_timeout(mut self, idle: std::time::Duration) -> Self {
        self.write_idle = Some(idle.max(std::time::Duration::from_millis(1)));
        self
    }

    /// How long a client has, in total, to deliver a request head. Default
    /// is 75 seconds.
    ///
    /// This is the slowloris bound. It is a total, not an idle window: the
    /// clock starts at the first byte of a head and is not reset by the
    /// next one, so a client dribbling a byte at a time is cut off here
    /// rather than holding a connection for as long as the 64 KiB head
    /// budget lasts. A connection sitting idle between keep-alive requests
    /// is not on the clock until it starts a head.
    ///
    /// A head that runs out of time gets a 408 and the connection is
    /// closed. One that simply goes quiet is dropped without an answer,
    /// after the same 75 seconds of silence.
    ///
    /// 75 seconds is what the hyper paths use for `header_read_timeout`,
    /// so every listener in the crate bounds a head the same way. Worth
    /// lowering in front of a load balancer that has already taken the
    /// slow clients.
    pub fn with_head_timeout(mut self, total: std::time::Duration) -> Self {
        self.head_timeout = total.max(std::time::Duration::from_millis(1));
        self
    }

    /// Cap concurrent connections, across every worker.
    ///
    /// Unset, the cap is derived from the process descriptor limit, which
    /// the server raises toward its hard limit at startup. See
    /// [`limits::default_total_connections`].
    pub fn max_connections(mut self, total: usize) -> Self {
        self.max_connections = Some(total.max(1));
        self
    }

    /// Whether to raise the soft descriptor limit toward the hard limit at
    /// startup. On by default.
    ///
    /// The soft limit is 1024 on most Linux distributions and every
    /// connection is a descriptor, so a process with room for hundreds of
    /// thousands of connections otherwise stops at a few hundred with
    /// EMFILE. Raising it needs no privilege, never touches the hard limit
    /// and never lowers anything, so a container or unit file that set a
    /// deliberate ceiling keeps it.
    ///
    /// Turn it off if something else in the process owns the limit.
    pub fn raise_file_limit(mut self, raise: bool) -> Self {
        self.raise_file_limit = raise;
        self
    }

    /// Share the listening address with other sockets through SO_REUSEPORT.
    ///
    /// On by default. It is what lets the per-core workers each hold their
    /// own listener, and it is what lets a restarting process bind while the
    /// one it replaces is still draining.
    ///
    /// Turning it off makes a bind fail loudly when something else already
    /// holds the port, which is worth having if a stale process answering
    /// requests would be worse than a failed start. Toxi logs that case
    /// either way.
    pub fn reuse_port(mut self, share: bool) -> Self {
        self.reuse_port = share;
        self
    }

    /// Keep accepting for this long after the shutdown signal, before the
    /// listener closes and the drain begins.
    ///
    /// Behind a load balancer this is the difference between a clean rolling
    /// restart and a handful of refused connections: the signal and the
    /// endpoint being taken out of rotation do not happen at the same
    /// instant, and whatever arrives in between has to land somewhere. A
    /// readiness endpoint that starts failing on the signal, plus a delay
    /// here longer than the probe interval, is the pair that works.
    ///
    /// Zero by default, which closes the listener as soon as the signal
    /// arrives.
    pub fn drain_delay(mut self, delay: std::time::Duration) -> Self {
        self.drain_delay = delay;
        self
    }

    /// How long a shutdown waits for in-flight requests before closing them.
    ///
    /// Once the listener has closed, every live connection is told to finish
    /// its current exchange and stop. Whatever is still running when this
    /// elapses is dropped. Default is 30 seconds, which is also Kubernetes'
    /// default termination grace period.
    pub fn shutdown_timeout(mut self, grace: std::time::Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    /// Set the HTTP version to serve.
    ///
    /// - `HttpVersion::Http1`: HTTP/1.1 only (default)
    /// - `HttpVersion::Http2`: HTTP/2 only (useful when behind a TLS-terminating proxy)
    /// - `HttpVersion::Auto`: try HTTP/2 first, fall back to HTTP/1.1
    pub fn with_http_version(mut self, version: HttpVersion) -> Self {
        self.http_version = version;
        self
    }

    /// Start serving.
    ///
    /// With no address given, the one in `toxi.toml` is used, and the
    /// environment overrides that - so a container host setting `PORT` is
    /// obeyed without the application mentioning it. Failing all of those,
    /// `127.0.0.1:3000`.
    ///
    /// ```rust,no_run
    /// # async fn example(router: toxi_core::Router) -> toxi_core::Result<()> {
    /// toxi_core::Server::new(router).run().await
    /// # }
    /// ```
    pub async fn run(mut self) -> Result<()> {
        let addr = match self.addr.take() {
            Some(chosen) => chosen?,
            None => configured_addr()?,
        };
        self.serve_on(addr).await
    }

    /// Bind a TCP listener to the given address and serve requests.
    ///
    /// Handles SIGTERM/SIGINT for graceful shutdown: stops accepting new
    /// connections and waits for in-flight requests to complete.
    pub async fn listen(mut self, addr: impl ListenAddr) -> Result<()> {
        let addr = addr.listen_addr()?;
        self.addr = None;
        self.serve_on(addr).await
    }

    /// Bind a TCP listener to a resolved address and serve requests.
    async fn serve_on(self, addr: SocketAddr) -> Result<()> {
        #[cfg(feature = "idle-exit")]
        if let Some(after) = self.idle_exit {
            let (server, idle) = self.watch_idle(after);
            return server.serve_until(addr, Some(idle)).await;
        }
        self.serve_until(addr, None).await
    }

    async fn serve_until(self, addr: SocketAddr, stop: Option<bound::Stop>) -> Result<()> {
        let version_str = match self.http_version {
            HttpVersion::Http1 => "HTTP/1.1",
            HttpVersion::Http2 => "HTTP/2",
            HttpVersion::Auto => "HTTP/1.1 + HTTP/2",
        };

        let count = self.workers.unwrap_or_else(accept::default_workers).max(1);
        let reuse_port = self.reuse_port && accept::reuseport_supported();
        let grace = self.shutdown_grace;
        let drain_delay = self.drain_delay;

        // A successful bind no longer proves the port was free, so say so
        // when it was not. A stale process still answering is the thing
        // SO_REUSEPORT hides, and it is the thing worth knowing about.
        if reuse_port && accept::port_already_held(addr) {
            log::warn!(
                "{addr} is already held by another socket; binding anyway through SO_REUSEPORT. \
                 Both processes will be given connections until the other one exits."
            );
        }

        // Before the cap is derived, because the cap is derived from it.
        let descriptors = if self.raise_file_limit {
            limits::raise()
        } else {
            limits::current()
        };
        // The workers share one semaphore, so this is the whole process's
        // ceiling. The per-worker figure here would cap the process at one
        // worker's share of it.
        let cap = self
            .max_connections
            .unwrap_or_else(|| limits::default_total_connections(descriptors.soft));
        log::info!(
            "descriptor limit {} (hard {}), capping connections at {cap} across {count} workers",
            descriptors.soft,
            descriptors.hard
        );

        let shutdown = accept::shutdown_channel_or(stop);
        let serving = Serving {
            service: self.service,
            resolved_cors: self
                .cors_config
                .as_ref()
                .map(|c| std::sync::Arc::new(adapter::ResolvedCors::resolve(c))),
            cors: self.cors_config,
            http_version: self.http_version,
            max_body_size: self.max_body_size,
            body_idle: self.body_idle,
            write_idle: self.write_idle,
            head_timeout: self.head_timeout,
            permits: Some(std::sync::Arc::new(tokio::sync::Semaphore::new(cap))),
        };

        if count > 1 {
            log::info!("Listening on http://{addr} ({version_str}, {count} workers)");
            return accept::workers(addr, serving, count, shutdown, grace, drain_delay, reuse_port)
                .await;
        }

        log::info!("Listening on http://{addr} ({version_str})");
        // One worker gets SO_REUSEPORT too. Without it a single-core host,
        // which is where available_parallelism lands on one vCPU, cannot
        // rebind while the process it replaces is still letting go.
        let listener = accept::bind(addr, reuse_port)?;
        accept::accept_loop(listener, serving, shutdown, grace, drain_delay, true).await
    }

    /// Serve HTTP/1.1 and HTTP/2 over TCP and HTTP/3 over UDP, on one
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

/// The address `toxi.toml` and the environment agree on.
///
/// `Config::load` layers real environment variables over the file, so `PORT`
/// from a host wins over anything written down - which is what every container
/// platform expects.
fn configured_addr() -> Result<SocketAddr> {
    let config = toxi_config::Config::load()
        .map_err(|e| Error::InternalServerError(format!("config: {e}")))?;
    format!("{}:{}", config.server.host, config.server.port).listen_addr()
}

#[cfg(test)]
mod reuseport_tests;
