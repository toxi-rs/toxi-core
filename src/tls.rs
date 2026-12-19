//! HTTPS and HTTP/2 support for Toxi

use std::net::SocketAddr;
use tokio::net::{TcpListener, TcpStream};
use hyper::server::conn::{http1, http2};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;
use std::sync::Arc;
use std::fs::File;
use std::io::BufReader;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};
use crate::server::{BodyAdapter, HttpVersion};
use tower_service::Service;

/// TLS configuration for HTTPS
pub struct TlsConfig {
    pub cert_path: String,
    pub key_path: String,
}

impl TlsConfig {
    /// Create a new TLS configuration referencing the given certificate and key file paths.
    pub fn new(cert_path: impl Into<String>, key_path: impl Into<String>) -> Self {
        Self {
            cert_path: cert_path.into(),
            key_path: key_path.into(),
        }
    }
    
    /// Load certificates and private key, advertising both HTTP/1.1 and HTTP/2 via ALPN.
    pub fn load_config(&self) -> Result<ServerConfig> {
        self.load_config_with_alpn(true)
    }

    /// Load certificates and private key with optional ALPN negotiation.
    ///
    /// When `enable_alpn` is true, the server advertises both `h2` and `http/1.1`
    /// so clients (and proxies) can negotiate HTTP/2 via TLS ALPN.
    pub fn load_config_with_alpn(&self, enable_alpn: bool) -> Result<ServerConfig> {
        self.load_config_for_protocols(if enable_alpn {
            &[b"h2", b"http/1.1"]
        } else {
            &[]
        })
    }

    /// Load certificates and advertise exactly these ALPN protocols.
    ///
    /// A listener that speaks one version must advertise that one and not the
    /// other. Advertising nothing is worse still: an h2 client refuses the
    /// handshake outright.
    pub fn load_config_for_protocols(&self, protocols: &[&[u8]]) -> Result<ServerConfig> {
        // rustls 0.23 selects no crypto provider by default; without an
        // explicit install every TLS handshake panics at runtime. One is
        // installed here so every TLS user is covered. The call is idempotent
        // and a repeated install from another crate is ignored.
        //
        // ring is the default because aws-lc-rs wants a C compiler and cmake,
        // which is what moving to rustls got rid of, and it breaks the static
        // musl build the CLI ships. aws-lc-rs is quicker at AES-GCM, so the
        // `tls-aws-lc` feature picks it for anyone serving enough TLS to care
        // and able to carry the toolchain.
        #[cfg(feature = "tls-aws-lc")]
        let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());

        // rustls deprecated this in 0.23.48, pointing at aws-lc-rs for
        // post-quantum key exchange. There is no non-deprecated way to build a
        // ring provider, the backing type is private, so the choice is this
        // line or a C toolchain.
        #[cfg(not(feature = "tls-aws-lc"))]
        #[allow(deprecated)]
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());

        let _ = rustls::crypto::CryptoProvider::install_default((*provider).clone());

        let certs = load_certs(&self.cert_path)?;
        let key = load_private_key(&self.key_path)?;

        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InternalServerError(e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| Error::InternalServerError(e.to_string()))?;

        config.alpn_protocols = protocols.iter().map(|p| p.to_vec()).collect();

        Ok(config)
    }
}

fn load_certs(path: &str) -> Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path).map_err(|e| Error::InternalServerError(format!("Failed to open cert file: {}", e)))?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::certs(&mut reader)
        .map(|res| res.map_err(|e| Error::InternalServerError(format!("Failed to parse cert: {}", e))))
        .collect::<Result<Vec<_>>>()
}

fn load_private_key(path: &str) -> Result<PrivateKeyDer<'static>> {
    let file = File::open(path).map_err(|e| Error::InternalServerError(format!("Failed to open key file: {}", e)))?;
    let mut reader = BufReader::new(file);

    // Try to read the first private key
    loop {
        match rustls_pemfile::read_one(&mut reader).map_err(|e| Error::InternalServerError(format!("Failed to parse key: {}", e)))? {
            Some(rustls_pemfile::Item::Pkcs1Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Pkcs8Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Sec1Key(key)) => return Ok(key.into()),
            None => break,
            _ => {} // Ignore other items like certificates
        }
    }

    Err(Error::InternalServerError("No supported private key found".to_string()))
}

/// Server builder with HTTPS support
pub struct SecureServer<S> {
    service: S,
    tls_config: Option<TlsConfig>,
    http_version: HttpVersion,
    workers: Option<usize>,
    max_body_size: usize,
}

impl<S> SecureServer<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    /// Create a new `SecureServer` wrapping the given service.
    ///
    /// By default no TLS is configured and HTTP/1.1 is used.
    pub fn new(service: S) -> Self {
        Self {
            service,
            tls_config: None,
            http_version: HttpVersion::Auto,
            workers: None,
            max_body_size: 10 * 1024 * 1024,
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
    /// that accepted it. This is what the cleartext
    /// [`Server`](crate::server::Server) already does. A single accept loop
    /// cannot keep much more than one core busy once TLS handshakes are in
    /// the path, however many cores the runtime behind it has.
    pub fn with_workers(mut self, count: usize) -> Self {
        self.workers = Some(count.max(1));
        self
    }

    /// Largest request body accepted, 10 MB by default.
    pub fn with_body_limit(mut self, max_bytes: usize) -> Self {
        self.max_body_size = max_bytes;
        self
    }

    /// Start the server
    pub async fn listen(self, addr: SocketAddr) -> Result<()> {
        if let Some(tls_config) = self.tls_config {
            Self::listen_https(
                addr,
                self.service,
                tls_config,
                self.http_version,
                self.workers,
                self.max_body_size,
            )
            .await
        } else {
            Self::listen_http(addr, self.service, self.max_body_size).await
        }
    }
    
    /// Listen on HTTP
    async fn listen_http(addr: SocketAddr, service: S, max_body_size: usize) -> Result<()> {
        let listener = TcpListener::bind(addr).await?;
        println!("Listening on http://{}", addr);

        loop {
            let (stream, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(err) => {
                    // out of descriptors is temporary, so back off rather
                    // than end the loop and drop every live connection
                    eprintln!("accept error: {err}");
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            };
            let _ = stream.set_nodelay(true);
            let io = TokioIo::new(stream);
            let service = service.clone();

            tokio::task::spawn(async move {
                let service = BodyAdapter::new(service).with_body_limit(max_body_size);
                let hyper_service = TowerToHyperService::new(service);

                if let Err(err) = http1::Builder::new()
                    .max_buf_size(32 * 1024)
                    .timer(hyper_util::rt::TokioTimer::new())
                    .header_read_timeout(std::time::Duration::from_secs(75))
                    .serve_connection(io, hyper_service)
                    .with_upgrades()
                    .await
                {
                    eprintln!("Error serving connection: {:?}", err);
                }
            });
        }
    }
    
    /// Listen on HTTPS with ALPN-based protocol negotiation.
    ///
    /// When `HttpVersion::Auto` is set, the TLS configuration advertises both
    /// `h2` and `http/1.1` via ALPN. The client (or reverse proxy) picks the
    /// highest mutually-supported version. The server then dispatches to the
    /// matching hyper connection builder.
    async fn listen_https(
        addr: SocketAddr,
        service: S,
        tls_config: TlsConfig,
        http_version: HttpVersion,
        workers: Option<usize>,
        max_body_size: usize,
    ) -> Result<()> {
        let alpn: &[&[u8]] = match http_version {
            HttpVersion::Http1 => &[b"http/1.1"],
            HttpVersion::Http2 => &[b"h2"],
            HttpVersion::Auto => &[b"h2", b"http/1.1"],
        };
        let server_config = tls_config.load_config_for_protocols(alpn)?;
        let acceptor = TlsAcceptor::from(Arc::new(server_config));

        let version_str = match http_version {
            HttpVersion::Http1 => "HTTP/1.1",
            HttpVersion::Http2 => "HTTP/2",
            HttpVersion::Auto => "HTTP/1.1 + HTTP/2 (ALPN)",
        };

        let count = workers
            .unwrap_or_else(crate::server::accept::default_workers)
            .max(1);

        if count == 1 {
            println!("Listening on https://{} ({})", addr, version_str);
            let listener = crate::server::accept::bind(addr, false)?;
            return tls_accept_loop(listener, acceptor, service, http_version, max_body_size).await;
        }

        println!(
            "Listening on https://{} ({}, {} workers)",
            addr, version_str, count
        );

        // Bind the first listener on this thread, so a bad address or a port
        // already taken fails here, where the error can still be returned,
        // rather than inside a worker thread.
        let mut first = Some(crate::server::accept::bind(addr, true)?);

        let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<Result<()>>(count);

        for index in 0..count {
            let acceptor = acceptor.clone();
            let service = service.clone();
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
                            None => crate::server::accept::bind(addr, true)?,
                        };
                        tls_accept_loop(listener, acceptor, service, http_version, max_body_size).await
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
}

/// Accept TLS connections on one listener until told to stop.
async fn tls_accept_loop<S>(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    service: S,
    http_version: HttpVersion,
    max_body_size: usize,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                // Returning here would drop this worker along with every
                // connection on it. EMFILE and ENFILE are the ones that
                // matter, they arrive when the server is busiest, and they
                // clear as in-flight connections hand their descriptors back.
                let out_of_descriptors =
                    matches!(e.raw_os_error(), Some(code) if code == 24 || code == 23);
                if out_of_descriptors {
                    eprintln!("TLS accept: out of file descriptors, pausing 100ms ({})", e);
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                } else {
                    eprintln!("TLS accept failed: {}", e);
                }
                continue;
            }
        };

        // Nagle off, for the same reason the cleartext path turns it off:
        // small responses otherwise stall behind delayed ACKs.
        let _ = stream.set_nodelay(true);

        let acceptor = acceptor.clone();
        let service = service.clone();
        tokio::task::spawn(serve_tls_connection(
            stream,
            acceptor,
            service,
            http_version,
            max_body_size,
        ));
    }
}

/// Handshake one connection and serve it on whichever version ALPN picked.
async fn serve_tls_connection<S>(
    stream: TcpStream,
    acceptor: TlsAcceptor,
    service: S,
    http_version: HttpVersion,
    max_body_size: usize,
) where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let tls_stream = match acceptor.accept(stream).await {
        Ok(tls_stream) => tls_stream,
        Err(err) => {
            eprintln!("TLS accept error: {:?}", err);
            return;
        }
    };

    // Read the negotiated protocol before the stream moves into TokioIo.
    let negotiated = if matches!(http_version, HttpVersion::Auto) {
        match tls_stream.get_ref().1.alpn_protocol() {
            Some(b"h2") => HttpVersion::Http2,
            _ => HttpVersion::Http1,
        }
    } else {
        http_version
    };

    let io = TokioIo::new(tls_stream);
    let service = BodyAdapter::new(service).with_body_limit(max_body_size);
    let hyper_service = TowerToHyperService::new(service);

    let result = match negotiated {
        HttpVersion::Http1 => {
            http1::Builder::new()
                .max_buf_size(32 * 1024)
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(std::time::Duration::from_secs(75))
                .serve_connection(io, hyper_service)
                .with_upgrades()
                .await
        }
        HttpVersion::Http2 => {
            // Same values as accept.rs tune_h2. This file has its own
            // TokioExecutor, so the builder types differ and the function
            // cannot be shared. Change one, change the other.
            let mut builder = http2::Builder::new(TokioExecutor);
            builder
                .initial_stream_window_size(256 * 1024)
                .initial_connection_window_size(1024 * 1024)
                .timer(hyper_util::rt::TokioTimer::new())
                .keep_alive_interval(std::time::Duration::from_secs(30))
                .keep_alive_timeout(std::time::Duration::from_secs(20))
                .serve_connection(io, hyper_service)
                .await
        }
        HttpVersion::Auto => unreachable!(),
    };

    if let Err(err) = result {
        let err_msg = err.to_string();
        if err_msg.contains("invalid HTTP method") || err_msg.contains("invalid HTTP version") {
            eprintln!(
                "TLS connection error: protocol mismatch. The client or proxy \
                 sent incompatible traffic. Original error: {}",
                err
            );
        } else {
            eprintln!("TLS connection error: {}", err);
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
