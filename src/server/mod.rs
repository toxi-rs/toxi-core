use std::net::SocketAddr;
use crate::addr::ListenAddr;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};
use crate::router::CorsConfig;
use tower_service::Service;



// WebSocket upgrades are handled by route handlers via the WebSocketUpgrade extractor.
// No default WS interception here, route handlers (agent, sandbox terminal, etc.)
// receive the OnUpgrade future from hyper's request extensions.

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
mod adapter;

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
    workers: Option<usize>,
    max_connections: Option<usize>,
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
            workers: None,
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
    pub fn workers(mut self, count: usize) -> Self {
        self.workers = Some(count.max(1));
        self
    }

    /// Cap concurrent connections per worker. Unset means no cap.
    pub fn max_connections(mut self, per_worker: usize) -> Self {
        self.max_connections = Some(per_worker.max(1));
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
            permits: self
                .max_connections
                .map(|n| std::sync::Arc::new(tokio::sync::Semaphore::new(n))),
        };

        if count > 1 {
            log::info!("Listening on http://{addr} ({version_str}, {count} workers)");
            return accept::workers(addr, serving, count, shutdown).await;
        }

        log::info!("Listening on http://{addr} ({version_str})");
        let listener = accept::bind(addr, false)?;
        accept::accept_loop(listener, serving, shutdown, true).await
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
                            log::error!("accept: out of file descriptors, pausing 100ms ({e})");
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
        
        // same deliberate exception as tls.rs: ring over a C toolchain
        #[allow(deprecated)]
        let tls_config = ServerConfig::builder()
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
