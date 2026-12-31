//! Binding a port and serving what arrives on it.
//!
//! [`Server`] serves anything that is a `tower::Service` from a request to
//! an `http::Response<B>` or a [`ToxiResponse`]: a [`Router`](crate::Router),
//! or a router under tower and tower-http layers (see
//! [`service`](crate::service)). Every setting is a builder method and every one has a default, so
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
use crate::addr::{ListenAddr, ListenTarget};
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};
use crate::router::CorsConfig;
use tower_service::Service;
use crate::service::HttpService;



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

/// WebTransport sessions on the HTTP/3 server, with the `webtransport`
/// feature.
#[cfg(feature = "webtransport")]
pub mod webtransport;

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
mod memory;
mod settings;
pub(crate) mod shutdown;
#[cfg(unix)]
mod unix;
#[cfg(feature = "http3")]
mod h3_pair;
#[cfg(feature = "http3")]
mod h3_body;

pub use adapter::BodyAdapter;
pub use shutdown::ShutdownHandle;
use accept::Serving;

/// An HTTP server.
///
/// Binds a TCP listener (or, on unix, a unix domain socket), adapts incoming hyper requests via [`BodyAdapter`],
/// and serves them over HTTP/1.1 or HTTP/2. Supports optional CORS configuration
/// and graceful shutdown.
pub struct Server<S> {
    service: S,
    addr: Option<Result<ListenTarget>>,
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
    pub(crate) hooks: shutdown::Hooks,
    #[cfg(unix)]
    unix_mode: Option<u32>,
    #[cfg(feature = "idle-exit")]
    idle_exit: Option<std::time::Duration>,
}

impl<S: HttpService> Server<S> {
    /// Create a new `Server` wrapping the given service.
    ///
    /// A [`Router`](crate::Router) is one, and so is a router under any
    /// stack of tower or tower-http layers; see [`HttpService`].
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
            hooks: Default::default(),
            #[cfg(unix)]
            unix_mode: None,
            #[cfg(feature = "idle-exit")]
            idle_exit: None,
        }
    }

    /// Choose the address to listen on, and keep building.
    ///
    /// Takes a port, a string, a tuple, a `SocketAddr` or, on unix, a
    /// `"unix:/path"` socket - see [`ListenAddr`].
    /// An address that cannot be read is reported by [`run`](Self::run) rather
    /// than here, so the builder chain stays unbroken.
    ///
    /// ```rust,no_run
    /// # async fn example(router: toxi_core::Router) -> toxi_core::Result<()> {
    /// toxi_core::Server::new(router).bind(8080).run().await
    /// # }
    /// ```
    pub fn bind(mut self, addr: impl ListenAddr) -> Self {
        self.addr = Some(addr.listen_target());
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
            None => ListenTarget::Tcp(configured_addr()?),
        };
        self.map_service(S::into_http_service).serve_on(addr).await
    }

    /// Bind the given address and serve requests.
    ///
    /// Handles SIGTERM/SIGINT for graceful shutdown: stops accepting new
    /// connections and waits for in-flight requests to complete.
    ///
    /// On unix, `"unix:/run/app.sock"` or a `Path` serves a unix domain
    /// socket through the same connection handling as TCP. See
    /// `docs/server.md` for how an existing socket file and its
    /// permissions are handled.
    pub async fn listen(mut self, addr: impl ListenAddr) -> Result<()> {
        let addr = addr.listen_target()?;
        self.addr = None;
        self.map_service(S::into_http_service).serve_on(addr).await
    }
}

impl<S> Server<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    /// Bind a resolved address and serve requests.
    async fn serve_on(self, addr: ListenTarget) -> Result<()> {
        #[cfg(feature = "idle-exit")]
        if let Some(after) = self.idle_exit {
            let (server, idle) = self.watch_idle(after);
            return server.serve_until(addr, Some(idle)).await;
        }
        self.serve_until(addr, None).await
    }

    async fn serve_until(self, target: ListenTarget, stop: Option<bound::Stop>) -> Result<()> {
        match target {
            ListenTarget::Tcp(addr) => self.serve_tcp(addr, stop).await,
            #[cfg(unix)]
            ListenTarget::Unix(path) => self.serve_unix(path, stop).await,
        }
    }

    async fn serve_tcp(mut self, addr: SocketAddr, stop: Option<bound::Stop>) -> Result<()> {
        let version_str = self.version_str();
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

        let cap = self.connection_cap(count);
        let (shutdown, _stopped) = std::mem::take(&mut self.hooks).channel(stop);
        let serving = self.into_serving(cap);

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

    fn version_str(&self) -> &'static str {
        match self.http_version {
            HttpVersion::Http1 => "HTTP/1.1",
            HttpVersion::Http2 => "HTTP/2",
            HttpVersion::Auto => "HTTP/1.1 + HTTP/2",
        }
    }

    /// The process-wide connection cap, raising the descriptor limit first
    /// when asked to.
    fn connection_cap(&self, count: usize) -> usize {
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
        cap
    }

    fn into_serving(self, cap: usize) -> Serving<S> {
        Serving {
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
