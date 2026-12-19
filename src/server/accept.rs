//! Accepting connections and handing them to hyper.
//!
//! The interesting part is [`workers`]: one listener and one single-threaded
//! runtime per core, each with SO_REUSEPORT, so the kernel spreads incoming
//! connections and a connection is served start to finish on the thread that
//! accepted it. The alternative - one accept loop feeding a work-stealing
//! runtime - moves half of them to another core first.

use std::error::Error as StdError;
use std::net::SocketAddr;

use hyper::server::conn::{http1, http2};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tower_service::Service;

use super::{BodyAdapter, HttpVersion, TokioExecutor};
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};

/// Everything a worker needs to serve a connection.
pub(crate) struct Serving<S> {
    pub service: S,
    pub cors: Option<crate::router::CorsConfig>,
    /// The same CORS settings, resolved once per server rather than per
    /// response. The h1 path uses this; hyper's path resolves inside
    /// BodyAdapter.
    pub resolved_cors: Option<std::sync::Arc<super::adapter::ResolvedCors>>,
    pub http_version: HttpVersion,
    pub max_body_size: usize,
    pub body_idle: std::time::Duration,
    pub permits: Option<std::sync::Arc<tokio::sync::Semaphore>>,
}

impl<S: Clone> Clone for Serving<S> {
    fn clone(&self) -> Self {
        Self {
            service: self.service.clone(),
            cors: self.cors.clone(),
            resolved_cors: self.resolved_cors.clone(),
            http_version: self.http_version,
            max_body_size: self.max_body_size,
            body_idle: self.body_idle,
            permits: self.permits.clone(),
        }
    }
}

/// Bind a listener with a real backlog.
///
/// The default bind backlog drops or rejects bursts under connection churn.
/// `reuseport` lets several listeners share the address, which is how the
/// per-core workers each get their own.
pub(crate) fn bind(addr: SocketAddr, reuseport: bool) -> Result<TcpListener> {
    let socket = match addr {
        SocketAddr::V4(_) => tokio::net::TcpSocket::new_v4()?,
        SocketAddr::V6(_) => tokio::net::TcpSocket::new_v6()?,
    };
    socket.set_reuseaddr(true)?;
    #[cfg(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))]
    if reuseport {
        socket.set_reuseport(true)?;
    }
    #[cfg(not(all(unix, not(target_os = "solaris"), not(target_os = "illumos"))))]
    let _ = reuseport;
    socket.bind(addr)?;
    Ok(socket.listen(1024)?)
}

/// How many workers to run when nothing says otherwise.
pub(crate) fn default_workers() -> usize {
    // Only worth it where SO_REUSEPORT exists; elsewhere one accept loop on a
    // multi-threaded runtime is what we had and it stays.
    if cfg!(all(unix, not(target_os = "solaris"), not(target_os = "illumos"))) {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
    } else {
        1
    }
}

/// Listen for the signals that mean "stop", once per process.
pub(crate) fn shutdown_channel() -> watch::Receiver<bool> {
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");

        #[cfg(unix)]
        tokio::select! {
            _ = ctrl_c => {}
            _ = sigterm.recv() => {}
        }
        #[cfg(not(unix))]
        ctrl_c.await.ok();

        log::info!("Received shutdown signal, shutting down gracefully...");
        let _ = tx.send(true);
    });
    rx
}

/// Accept until told to stop, then let in-flight requests finish.
pub(crate) async fn accept_loop<S>(
    listener: TcpListener,
    serving: Serving<S>,
    mut shutdown: watch::Receiver<bool>,
    announce: bool,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    loop {
        tokio::select! {
            result = listener.accept() => {
                // Returning here would drop the worker and everything on
                // it. EMFILE is the one that matters, and it arrives when
                // the server is busiest.
                let (stream, _) = match result {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        let out_of_descriptors = matches!(
                            e.raw_os_error(),
                            Some(libc_emfile) if libc_emfile == 24 || libc_emfile == 23
                        );
                        if out_of_descriptors {
                            // Let in-flight connections hand theirs back.
                            log::error!("accept: out of file descriptors, pausing 100ms ({e})");
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        } else {
                            log::debug!("accept failed: {e}");
                        }
                        continue;
                    }
                };
                let serving = serving.clone();
                // Held for the connection's life; dropped with the task.
                let permit = match &serving.permits {
                    Some(permits) => match permits.clone().try_acquire_owned() {
                        Ok(permit) => Some(permit),
                        Err(_) => {
                            log::debug!("at the connection limit, dropping a connection");
                            continue;
                        }
                    },
                    None => None,
                };
                tokio::task::spawn(async move {
                    serve_connection(stream, serving).await;
                    drop(permit);
                });
            }
            _ = shutdown.changed() => {
                if announce {
                    log::info!("No longer accepting new connections. Waiting for in-flight requests...");
                }
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                if announce {
                    log::info!("Shutdown complete.");
                }
                return Ok(());
            }
        }
    }
}

async fn serve_connection<S>(stream: TcpStream, serving: Serving<S>)
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    // Nagle off: small JSON responses stall behind delayed ACKs otherwise, at
    // negligible packet cost. A failure here doesn't change the common path.
    let _ = stream.set_nodelay(true);

    // Toxi's own HTTP/1.1 path. A connection that opens with the HTTP/2
    // preface is handed back to hyper below, so this never costs a protocol.
    #[cfg(feature = "h1")]
    let stream = match serving.http_version {
        HttpVersion::Http1 | HttpVersion::Auto => {
            let mut stream = stream;
            let mut service = serving.service.clone();
            match super::h1::serve(
                &mut stream,
                &mut service,
                serving.max_body_size,
                serving.body_idle,
                serving.resolved_cors.as_ref(),
            )
            .await
            {
                Ok(super::h1::Outcome::Done) => return,
                // Not ours: hand hyper the bytes we already read along with
                // the socket, or it starts reading midway through a request.
                Ok(super::h1::Outcome::NotOurProtocol(read)) => {
                    let io = TokioIo::new(super::h1::Rewind::new(read, stream));
                    serve_with_hyper(io, serving).await;
                    return;
                }
                Err(e) => {
                    report(&e, serving.http_version);
                    return;
                }
            }
        }
        HttpVersion::Http2 => stream,
    };

    let io = TokioIo::new(stream);
    serve_with_hyper(io, serving).await;
}

// Flow-control credit, not buffers: this bounds how much a peer may have
// in flight per stream, it does not change idle connection memory.
const H2_STREAM_WINDOW: u32 = 256 * 1024;
const H2_CONNECTION_WINDOW: u32 = 1024 * 1024;

/// Windows and timer for an h2 builder. No timer means no keepalive.
fn tune_h2(builder: &mut http2::Builder<TokioExecutor>) -> &mut http2::Builder<TokioExecutor> {
    builder
        .initial_stream_window_size(H2_STREAM_WINDOW)
        .initial_connection_window_size(H2_CONNECTION_WINDOW)
        // No adaptive_window. It measured 3.5 to 5% slower on the TLS h2
        // path, and upstream h2 has open reports of a connection deadlock
        // with it over TLS.
        .timer(hyper_util::rt::TokioTimer::new())
        .keep_alive_interval(std::time::Duration::from_secs(30))
        .keep_alive_timeout(std::time::Duration::from_secs(20))
}

/// hyper serves HTTP/2, upgrades, and everything when the h1 feature is off.
async fn serve_with_hyper<S, I>(io: TokioIo<I>, serving: Serving<S>)
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{

    let http_version = serving.http_version;
    let service = BodyAdapter::new(serving.service)
        .with_cors(serving.cors)
        .with_body_limit(serving.max_body_size);
    let hyper_service = TowerToHyperService::new(service);

    let result: std::result::Result<(), Box<dyn StdError + Send + Sync>> = match http_version {
        HttpVersion::Http1 => {
            http1::Builder::new()
                // Caps worst-case read buffering; bodies stream regardless, so
                // JSON workloads are unaffected while 500-connection bursts
                // cannot each pin 400 KB.
                .max_buf_size(32 * 1024)
                // Reaps connections idle past the header timeout, so keep-alive
                // counts cannot accumulate without bound.
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(std::time::Duration::from_secs(75))
                .serve_connection(io, hyper_service)
                .with_upgrades()
                .await
                .map_err(|e| Box::new(e) as Box<dyn StdError + Send + Sync>)
        }
        HttpVersion::Http2 => {
            let mut builder = http2::Builder::new(TokioExecutor);
            tune_h2(&mut builder)
                .serve_connection(io, hyper_service)
                .await
                .map_err(|e| Box::new(e) as Box<dyn StdError + Send + Sync>)
        }
        HttpVersion::Auto => {
            let mut builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor);
            // Same windows as the HTTP/2-only path: an Auto server that
            // negotiates h2 should not reserve more per connection than one
            // configured for h2 outright.
            builder
                .http2()
                .initial_stream_window_size(H2_STREAM_WINDOW)
                .initial_connection_window_size(H2_CONNECTION_WINDOW)
                .adaptive_window(true)
                .timer(hyper_util::rt::TokioTimer::new())
                .keep_alive_interval(std::time::Duration::from_secs(30))
                .keep_alive_timeout(std::time::Duration::from_secs(20));
            builder.serve_connection_with_upgrades(io, hyper_service).await
        }
    };

    if let Err(err) = result {
        report(&*err, http_version);
    }
}

/// Decide whether a connection error is worth anyone's attention.
///
/// Clients disconnect, port scanners knock, proxies speak the wrong protocol.
/// None of that is the application's fault, and logging it at error level
/// buries the things that are.
fn report(err: &(dyn StdError + Send + Sync), http_version: HttpVersion) {
    let text = err.to_string();

    if text.contains("invalid HTTP method") || text.contains("invalid HTTP version") {
        log::warn!(
            "Protocol mismatch - a client or reverse proxy may be sending HTTP/2 traffic to an \
             HTTP/1.1 listener ({http_version:?}). Original error: {err}"
        );
        return;
    }

    if let Some(service_err) = err
        .source()
        .and_then(|e: &(dyn StdError + 'static)| e.downcast_ref::<Error>())
    {
        if service_err.is_server_error() {
            log::error!("Service error: {service_err}");
        }
        return;
    }

    // A client that went away mid-request is routine.
    const EXPECTED: [&str; 5] = [
        "connection closed",
        "broken pipe",
        "connection reset",
        "unexpected end of file",
        "error shutting down connection",
    ];
    if EXPECTED.iter().any(|m| text.contains(m)) {
        log::debug!("Connection closed early: {err}");
        return;
    }

    log::warn!("Connection error: {err}");
}

/// One listener and one single-threaded runtime per worker.
pub(crate) async fn workers<S>(
    addr: SocketAddr,
    serving: Serving<S>,
    count: usize,
    shutdown: watch::Receiver<bool>,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    // Bind the first listener on this thread so a bad address fails here,
    // where the error can still be returned, rather than inside a worker.
    let mut first = Some(bind(addr, true)?);

    let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<Result<()>>(count);

    for index in 0..count {
        let serving = serving.clone();
        let shutdown = shutdown.clone();
        let done = done_tx.clone();
        let listener = first.take().map(|l| l.into_std()).transpose()?;

        std::thread::Builder::new()
            .name(format!("toxi-worker-{index}"))
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(e) => {
                        let _ = done.blocking_send(Err(Error::InternalServerError(format!(
                            "worker runtime: {e}"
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
                        None => bind(addr, true)?,
                    };
                    // Only the first worker narrates, or shutdown is logged
                    // once per core.
                    accept_loop(listener, serving, shutdown, index == 0).await
                });
                let _ = done.blocking_send(outcome);
            })
            .map_err(|e| Error::InternalServerError(format!("worker thread: {e}")))?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workers_default_to_one_per_core_where_reuseport_exists() {
        let n = default_workers();
        assert!(n >= 1);
        if cfg!(all(unix, not(target_os = "solaris"), not(target_os = "illumos"))) {
            assert_eq!(n, std::thread::available_parallelism().map(|p| p.get()).unwrap_or(1));
        } else {
            assert_eq!(n, 1);
        }
    }

    #[tokio::test]
    async fn several_listeners_can_share_one_address() {
        // the whole per-core design rests on this
        let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
        let first = bind(addr, true).expect("first listener");
        let shared = first.local_addr().expect("addr");
        let second = bind(shared, true).expect("second listener on the same address");
        assert_eq!(second.local_addr().unwrap().port(), shared.port());
    }

    #[tokio::test]
    async fn without_reuseport_a_second_bind_is_refused() {
        let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
        let first = bind(addr, false).expect("first listener");
        let shared = first.local_addr().expect("addr");
        assert!(bind(shared, false).is_err(), "SO_REUSEADDR alone must not share a live socket");
    }
}
