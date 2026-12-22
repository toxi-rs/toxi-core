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

// the http3 listener below runs its own HTTP/1.1 half, so it needs these
#[cfg(feature = "http3")]
use std::error::Error as StdError;
#[cfg(feature = "http3")]
use hyper::server::conn::http1;
#[cfg(feature = "http3")]
use hyper_util::rt::TokioIo;
#[cfg(feature = "http3")]
use hyper_util::service::TowerToHyperService;

pub(crate) mod accept;
#[cfg(feature = "h1")]
mod h1;
pub(crate) mod adapter;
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
    raise_file_limit: bool,
    workers: Option<usize>,
    max_connections: Option<usize>,
    reuse_port: bool,
    shutdown_grace: std::time::Duration,
    drain_delay: std::time::Duration,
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
            raise_file_limit: true,
            workers: None,
            reuse_port: true,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            drain_delay: std::time::Duration::ZERO,
        }
    }

    /// Choose the address to listen on, and keep building.
    ///
    /// Takes a port, a string, a tuple or a `SocketAddr` - see [`ListenAddr`].
    /// An address that cannot be read is reported by [`run`](Self::run) rather
    /// than here, so the builder chain stays unbroken.
    ///
    /// ```rust,ignore
    /// Server::new(router).bind(8080).run().await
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
    /// # Example
    ///
    /// ```rust,ignore
    /// Server::new(router)
    ///     .with_body_limit(5 * 1024 * 1024) // 5 MB
    ///     .listen(addr)
    ///     .await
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
    /// ```rust,ignore
    /// Server::new(router).run().await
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

        let shutdown = accept::shutdown_channel();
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

    /// Listen with both HTTP/1.1 and HTTP/3 support
    #[cfg(feature = "http3")]
    pub async fn listen_h3(
        self,
        addr: impl ListenAddr,
        cert_pem: &str,
        key_pem: &str,
    ) -> Result<()> {
        let addr = addr.listen_addr()?;
        use rustls::ServerConfig;  
        use rustls_pemfile::{certs, pkcs8_private_keys};
        use std::io::Cursor;
        
        let cors_config = self.cors_config.clone();
        
        // Setup HTTP/1.1 server in background
        let http1_addr = addr;
        let http1_service = self.service.clone();
        let http1_cors = cors_config.clone();
        
        tokio::spawn(async move {
            // Both of these used to unwrap. A port already taken panicked a
            // worker thread instead of reporting anything, and an accept()
            // error did the same from inside the loop, which is reachable
            // with EMFILE: the hole every other accept loop had fixed.
            let listener = match tokio::net::TcpListener::bind(http1_addr).await {
                Ok(listener) => listener,
                Err(e) => {
                    log::error!("HTTP/1.1 half of the HTTP/3 listener could not bind {http1_addr}: {e}");
                    return;
                }
            };
            log::info!("HTTP/1.1 server listening on http://{}", http1_addr);

            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        let out_of_descriptors = matches!(
                            e.raw_os_error(),
                            Some(code) if code == 24 || code == 23
                        );
                        if out_of_descriptors {
                            accept::report_out_of_descriptors(&e);
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        } else {
                            log::debug!("accept failed: {e}");
                        }
                        continue;
                    }
                };
                let io = TokioIo::new(stream);
                let service = http1_service.clone();
                let cors = http1_cors.clone();
                
                tokio::task::spawn(async move {
                    let service = BodyAdapter::new(service).with_cors(cors);
                    let hyper_service = TowerToHyperService::new(service);
                    
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(io, hyper_service)
                        .with_upgrades()
                        .await
                    {
                        // Only log server errors, not client errors
                        if let Some(service_err) = err.source().and_then(|e: &(dyn StdError + 'static)| e.downcast_ref::<Error>()) {
                            if service_err.is_server_error() {
                                log::error!("HTTP/1.1 server error: {}", service_err);
                            }
                        } else {
                            let err_msg = err.to_string();
                            if !err_msg.contains("NotFound") && !err_msg.contains("connection closed") {
                                log::warn!("HTTP/1.1 connection error: {}", err);
                            }
                        }
                    }
                });
            }
        });
        
        // Setup HTTP/3 server
        let cert_chain = certs(&mut Cursor::new(cert_pem))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;
        
        let mut keys = pkcs8_private_keys(&mut Cursor::new(key_pem))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        
        if keys.is_empty() {
            return Err(crate::error::Error::InternalServerError("No private keys found".to_string()));
        }
        
        // Naming the provider rather than letting rustls infer it from
        // crate features: with tls-aws-lc on, both are enabled and the
        // inference panics instead of choosing.
        let tls_config = ServerConfig::builder_with_provider(crate::tls::default_provider())
            .with_safe_default_protocol_versions()
            .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(cert_chain, rustls::pki_types::PrivateKeyDer::Pkcs8(keys.remove(0)))
            .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;
        
        let http3_server = Http3Server::new(self.service);
        http3_server.listen(addr, tls_config).await?;
        
        Ok(())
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
mod reuseport_tests {
    use super::*;

    #[derive(Clone)]
    struct Hello;

    impl Service<ToxiRequest> for Hello {
        type Response = ToxiResponse;
        type Error = Error;
        type Future = std::pin::Pin<
            Box<dyn std::future::Future<Output = std::result::Result<ToxiResponse, Error>> + Send>,
        >;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: ToxiRequest) -> Self::Future {
            Box::pin(async move { Ok(ToxiResponse::text("hi")) })
        }
    }

    fn a_free_port() -> SocketAddr {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap()
    }

    /// A single-vCPU host gets `workers(1)` without asking for it, and that
    /// is the configuration a rolling restart has to survive. If the live
    /// listener does not carry SO_REUSEPORT, the replacement cannot bind.
    #[tokio::test]
    async fn one_worker_still_shares_the_port() {
        if !accept::reuseport_supported() {
            return;
        }
        let addr = a_free_port();
        let server = tokio::spawn(async move {
            let _ = Server::new(Hello).workers(1).listen(addr).await;
        });

        // Wait for it to be answering before testing the bind.
        let mut up = false;
        for _ in 0..100 {
            if tokio::net::TcpStream::connect(addr).await.is_ok() {
                up = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(up, "the server never came up on {addr}");

        let replacement = accept::bind(addr, true);
        server.abort();
        assert!(
            replacement.is_ok(),
            "a replacement process cannot bind {addr} while workers(1) holds it: {:?}",
            replacement.err()
        );
    }

    /// The opt-out has to actually opt out, or the loud-failure case is
    /// gone for the people who want it.
    #[tokio::test]
    async fn reuse_port_off_keeps_the_bind_exclusive() {
        let addr = a_free_port();
        let server = tokio::spawn(async move {
            let _ = Server::new(Hello)
                .workers(1)
                .reuse_port(false)
                .listen(addr)
                .await;
        });

        let mut up = false;
        for _ in 0..100 {
            if tokio::net::TcpStream::connect(addr).await.is_ok() {
                up = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(up, "the server never came up on {addr}");

        let second = accept::bind(addr, true);
        server.abort();
        assert!(second.is_err(), "reuse_port(false) still shared {addr}");
    }

    #[test]
    fn sharing_the_port_is_the_default() {
        assert!(Server::new(Hello).reuse_port);
        assert_eq!(Server::new(Hello).shutdown_grace, DEFAULT_SHUTDOWN_GRACE);
    }
}
