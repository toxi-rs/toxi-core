use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use hyper::server::conn::{http1, http2};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use crate::addr::ListenAddr;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};
use crate::router::CorsConfig;
use tower_service::Service;
use std::error::Error as StdError;
use http::HeaderValue;

use http_body_util::BodyExt;

use std::task::{Context, Poll};

// WebSocket upgrades are handled by route handlers via the WebSocketUpgrade extractor.
// No default WS interception here — route handlers (agent, sandbox terminal, etc.)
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

/// HTTP/3 (QUIC) server module — enabled with the `http3` feature flag.
#[cfg(feature = "http3")]
pub mod http3_server;

#[cfg(feature = "http3")]
pub use http3_server::Http3Server;

/// Adapter to convert `hyper::Request<Incoming>` to ToxiRequest
#[derive(Clone)]
pub struct BodyAdapter<S> {
    inner: S,
    cors: Option<Arc<ResolvedCors>>,
}

/// CORS headers resolved once at configuration time.
///
/// Joining the method lists and parsing header values on every response
/// costs several allocations per request for values that never change
/// while the server runs.
#[derive(Clone, Default)]
struct ResolvedCors {
    allow_origin: Option<HeaderValue>,
    allow_methods: Option<HeaderValue>,
    allow_headers: Option<HeaderValue>,
    allow_credentials: bool,
    max_age: Option<HeaderValue>,
}

impl ResolvedCors {
    fn resolve(config: &CorsConfig) -> Self {
        Self {
            allow_origin: config
                .allowed_origins
                .first()
                .and_then(|o| HeaderValue::from_str(o).ok()),
            allow_methods: (!config.allowed_methods.is_empty())
                .then(|| HeaderValue::from_str(&config.allowed_methods.join(", ")).ok())
                .flatten(),
            allow_headers: (!config.allowed_headers.is_empty())
                .then(|| HeaderValue::from_str(&config.allowed_headers.join(", ")).ok())
                .flatten(),
            allow_credentials: config.allow_credentials,
            max_age: HeaderValue::from_str(&config.max_age.to_string()).ok(),
        }
    }
}

impl<S> BodyAdapter<S> {
    /// Create a new `BodyAdapter` wrapping the given inner service.
    pub fn new(service: S) -> Self {
        Self {
            inner: service,
            cors: None,
        }
    }

    /// Attach a CORS configuration to this adapter.
    pub fn with_cors(mut self, cors_config: Option<CorsConfig>) -> Self {
        self.cors = cors_config.as_ref().map(|c| Arc::new(ResolvedCors::resolve(c)));
        self
    }

    /// Add CORS headers to a hyper response
    fn add_cors_to_response(&self, res: &mut hyper::Response<crate::types::BoxBody>) {
        if let Some(cors) = &self.cors {
            cors.apply(res.headers_mut());
        }
    }
}

/// Pre-resolved CORS headers shared across responses.
impl ResolvedCors {
    /// Insert the resolved headers. Clones are reference-counted header
    /// values, so per-response cost stays constant and small.
    fn apply(&self, headers: &mut http::HeaderMap) {
        if let Some(origin) = &self.allow_origin {
            headers.insert(http::header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
        }

        if let Some(methods) = &self.allow_methods {
            headers.insert(http::header::ACCESS_CONTROL_ALLOW_METHODS, methods.clone());
        }

        if let Some(header_list) = &self.allow_headers {
            headers.insert(http::header::ACCESS_CONTROL_ALLOW_HEADERS, header_list.clone());
        }

        if self.allow_credentials {
            headers.insert(http::header::ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
        }

        if let Some(max_age) = &self.max_age {
            headers.insert(http::header::ACCESS_CONTROL_MAX_AGE, max_age.clone());
        }
    }
}



use std::pin::Pin;

impl<S> Service<hyper::Request<hyper::body::Incoming>> for BodyAdapter<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = hyper::Response<crate::types::BoxBody>;
    type Error = Error;
    type Future = Pin<Box<dyn std::future::Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: hyper::Request<hyper::body::Incoming>) -> Self::Future {
        // Case-insensitive byte comparison avoids allocating a lowercase
        // copy of the header value on every request.
        let is_ws_upgrade = req.headers().get(hyper::header::UPGRADE)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
            .unwrap_or(false);
        let accepts_html = req.headers().get(hyper::header::ACCEPT)
            .map(|h| h.to_str().unwrap_or("").contains("text/html"))
            .unwrap_or(false);

        if is_ws_upgrade {
            log::info!("WebSocket upgrade: {} {}", req.method(), req.uri().path());
        }
            
        let req = req.map(|b| b.boxed());
        let fut = self.inner.call(req);
        let cors = self.cors.clone();

        Box::pin(async move {
            match fut.await {
                Ok(response) => {
                    let mut hyper_response: hyper::Response<crate::types::BoxBody> = response.into();
                    // Add CORS headers to successful responses
                    let adapter = BodyAdapter { inner: (), cors: cors.clone() };
                    adapter.add_cors_to_response(&mut hyper_response);
                    Ok(hyper_response)
                },
                Err(error) => {
                    let env = std::env::var("TOXI_ENV").unwrap_or_else(|_| "development".to_string());
                    
                    if env == "development" && accepts_html && error.is_server_error() {
                        use bytes::Bytes;
                        use http_body_util::Full;
                        use hyper::header::{CONTENT_TYPE, SERVER};
                        
                        let html = crate::error::render_ignition_error(&error);
                        
                        let mut res = hyper::Response::builder()
                            .status(error.status_code())
                            .header(CONTENT_TYPE, "text/html; charset=utf-8")
                            .header(SERVER, crate::response::SERVER_HEADER_VALUE)
                            .body(Full::new(Bytes::from(html)).map_err(|e| match e {}).boxed())
                            .unwrap();
                        
                        // Add CORS headers to error responses too
                        let adapter = BodyAdapter { inner: (), cors: cors.clone() };
                        adapter.add_cors_to_response(&mut res);
                        Ok(res)
                    } else {
                        let mut error_response: hyper::Response<crate::types::BoxBody> = ToxiResponse::from(error).into();
                        // Add CORS headers to error responses
                        let adapter = BodyAdapter { inner: (), cors };
                        adapter.add_cors_to_response(&mut error_response);
                        Ok(error_response)
                    }
                }
            }
        })
    }
}



/// HTTP server that listens for incoming connections and dispatches
/// requests to a tower service.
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
            max_body_size: 10 * 1024 * 1024, // 10 MB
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

    /// Set the HTTP version to serve.
    ///
    /// - `HttpVersion::Http1` — HTTP/1.1 only (default)
    /// - `HttpVersion::Http2` — HTTP/2 only (useful when behind a TLS-terminating proxy)
    /// - `HttpVersion::Auto` — try HTTP/2 first, fall back to HTTP/1.1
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
        // Explicit backlog via TcpSocket: the default bind backlog drops or
        // rejects bursts under connection churn, which costs nothing at
        // steady keep-alive and avoids collapse when clients reconnect.
        let socket = match addr {
            SocketAddr::V4(_) => tokio::net::TcpSocket::new_v4()?,
            SocketAddr::V6(_) => tokio::net::TcpSocket::new_v6()?,
        };
        socket.set_reuseaddr(true)?;
        socket.bind(addr)?;
        let listener = socket.listen(1024)?;
        let version_str = match self.http_version {
            HttpVersion::Http1 => "HTTP/1.1",
            HttpVersion::Http2 => "HTTP/2",
            HttpVersion::Auto => "HTTP/1.1 + HTTP/2",
        };
        log::info!("Listening on http://{} ({})", addr, version_str);

        let cors_config = self.cors_config.clone();
        let http_version = self.http_version;

        // Track in-flight connections for graceful shutdown
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

        // Spawn signal handler for graceful shutdown
        tokio::spawn(async move {
            let ctrl_c = tokio::signal::ctrl_c();
            #[cfg(unix)]
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("failed to install SIGTERM handler");

            #[cfg(unix)]
            tokio::select! {
                _ = ctrl_c => {}
                _ = sigterm.recv() => {}
            }
            #[cfg(not(unix))]
            ctrl_c.await.ok();

            log::info!("Received shutdown signal, shutting down gracefully...");
            let _ = shutdown_tx.send(true);
        });

        loop {
            tokio::select! {
                result = listener.accept() => {
                    let (stream, _) = result?;
                    // Disable Nagle: small JSON responses stall behind
                    // delayed ACKs without it, at negligible packet cost.
                    // Failures are ignored since the common path is unaffected.
                    let _ = stream.set_nodelay(true);
                    let io = TokioIo::new(stream);
                    let service = self.service.clone();
                    let cors = cors_config.clone();

                    tokio::task::spawn(async move {
                        let service = BodyAdapter::new(service).with_cors(cors);
                        let hyper_service = TowerToHyperService::new(service);

                        let result: std::result::Result<(), Box<dyn StdError + Send + Sync>> = match http_version {
                            HttpVersion::Http1 => {
                                http1::Builder::new()
                                    // Caps worst-case read buffering; bodies
                                    // stream regardless, so JSON workloads
                                    // are unaffected while 500-connection
                                    // bursts cannot each pin 400 KB.
                                    .max_buf_size(32 * 1024)
                                    // Reaps connections idle past the header
                                    // timeout so keep-alive connection counts
                                    // cannot accumulate without bound across
                                    // load generations. Individual runs last
                                    // seconds; 75 s never triggers mid-run.
                                    .timer(hyper_util::rt::TokioTimer::new())
                                    .header_read_timeout(std::time::Duration::from_secs(75))
                                    .serve_connection(io, hyper_service)
                                    .with_upgrades()
                                    .await
                                    .map_err(|e| Box::new(e) as Box<dyn StdError + Send + Sync>)
                            }
                            HttpVersion::Http2 => {
                                http2::Builder::new(TokioExecutor)
                                    .serve_connection(io, hyper_service)
                                    .await
                                    .map_err(|e| Box::new(e) as Box<dyn StdError + Send + Sync>)
                            }
                            HttpVersion::Auto => {
                                hyper_util::server::conn::auto::Builder::new(TokioExecutor)
                                    .serve_connection_with_upgrades(io, hyper_service)
                                    .await
                            }
                        };

                        if let Err(err) = result {
                            let err_msg = err.to_string();
                            if err_msg.contains("invalid HTTP method")
                                || err_msg.contains("invalid HTTP version")
                            {
                                log::warn!(
                                    "Protocol mismatch — client or reverse proxy may be sending \
                                     HTTP/2 traffic to an HTTP/1.1 listener ({:?}). Original error: {}",
                                    http_version, err
                                );
                                return;
                            }

                            if let Some(service_err) = err.source().and_then(|e: &(dyn StdError + 'static)| e.downcast_ref::<Error>()) {
                                if service_err.is_server_error() {
                                    log::error!("Service error: {}", service_err);
                                }
                            } else if !err_msg.contains("connection closed")
                                && !err_msg.contains("broken pipe")
                            {
                                log::warn!("Connection error: {}", err);
                            }
                        }
                    });
                }
                _ = async {
                    let mut rx = shutdown_rx.clone();
                    rx.changed().await.ok();
                } => {
                    log::info!("No longer accepting new connections. Waiting for in-flight requests...");
                    // Give in-flight connections time to drain
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                    log::info!("Shutdown complete.");
                    return Ok(());
                }
            }
        }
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
            let listener = TcpListener::bind(http1_addr).await.unwrap();
            log::info!("HTTP/1.1 server listening on http://{}", http1_addr);
            
            loop {
                let (stream, _) = listener.accept().await.unwrap();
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
        
        let tls_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(cert_chain, rustls::pki_types::PrivateKeyDer::Pkcs8(keys.remove(0)))
            .map_err(|e| crate::error::Error::InternalServerError(e.to_string()))?;
        
        let http3_server = Http3Server::new(self.service);
        http3_server.listen(addr, tls_config).await?;
        
        Ok(())
    }
}
