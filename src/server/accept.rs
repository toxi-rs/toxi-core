//! Accepting connections and handing them to hyper.
//!
//! The interesting part is [`workers`]: one listener and one single-threaded
//! runtime per core, each with SO_REUSEPORT, so the kernel spreads incoming
//! connections and a connection is served start to finish on the thread that
//! accepted it. The alternative - one accept loop feeding a work-stealing
//! runtime - moves half of them to another core first.

use std::error::Error as StdError;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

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
    pub write_idle: Option<std::time::Duration>,
    pub head_timeout: std::time::Duration,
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
            write_idle: self.write_idle,
            head_timeout: self.head_timeout,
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

/// Whether this platform has SO_REUSEPORT at all.
pub(crate) const fn reuseport_supported() -> bool {
    cfg!(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))
}

/// Whether a live socket already holds this address.
///
/// SO_REUSEPORT means a bind can no longer tell you that, and that signal is
/// worth keeping: a stale process still answering on the port is the one
/// thing a successful bind now hides. SO_REUSEADDR alone is refused by a
/// live listener but not by a socket in TIME_WAIT, which is exactly the
/// distinction wanted. Startup only.
pub(crate) fn port_already_held(addr: SocketAddr) -> bool {
    match bind(addr, false) {
        Ok(listener) => {
            drop(listener);
            false
        }
        Err(_) => true,
    }
}

/// Milliseconds since the first call, never zero.
fn since_start() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    START.get_or_init(std::time::Instant::now).elapsed().as_millis() as u64 + 1
}

/// A log line that cannot flood.
///
/// EMFILE arrives thousands of times a second, and the log is where you go
/// to find out why. 347 identical ERROR lines in a few seconds is the
/// incident report burying the incident.
pub(crate) struct LogThrottle {
    last: AtomicU64,
    skipped: AtomicU64,
}

impl LogThrottle {
    pub(crate) const fn new() -> Self {
        Self {
            last: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
        }
    }

    /// `Some(dropped)` when this line should be written, with the number
    /// suppressed since the last one. `None` to stay quiet.
    pub(crate) fn allow(&self, every: Duration) -> Option<u64> {
        let now = since_start();
        let last = self.last.load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last) < every.as_millis() as u64 {
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        if self
            .last
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            // somebody else took this window
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        Some(self.skipped.swap(0, Ordering::Relaxed))
    }
}

/// Shared across every accept loop in the process, which is the point: the
/// descriptor table they are running out of is shared too.
pub(crate) static EMFILE_LOG: LogThrottle = LogThrottle::new();

/// How often an out-of-descriptors line is allowed through.
pub(crate) const EMFILE_EVERY: Duration = Duration::from_secs(1);

/// One throttled line for an accept that found no descriptors.
pub(crate) fn report_out_of_descriptors(e: &std::io::Error) {
    if let Some(dropped) = EMFILE_LOG.allow(EMFILE_EVERY) {
        if dropped > 0 {
            log::error!("accept: out of file descriptors, pausing 100ms ({e}) [{dropped} more suppressed]");
        } else {
            log::error!("accept: out of file descriptors, pausing 100ms ({e})");
        }
    }
}

/// `sleep_until`, but it never resolves when there is no deadline, so it is
/// safe to leave in a `select!` arm that is sometimes disabled.
pub(crate) async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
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
    shutdown_channel_or(None)
}

/// The signals, or `also` finishing, whichever is first.
pub(crate) fn shutdown_channel_or(
    also: Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>,
) -> watch::Receiver<bool> {
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let also = async move {
            match also {
                Some(f) => f.await,
                None => std::future::pending().await,
            }
        };
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");

        #[cfg(unix)]
        tokio::select! {
            _ = ctrl_c => {}
            _ = sigterm.recv() => {}
            _ = also => {
                let _ = tx.send(true);
                return;
            }
        }
        #[cfg(not(unix))]
        tokio::select! {
            _ = ctrl_c => {}
            _ = also => {
                let _ = tx.send(true);
                return;
            }
        }

        log::info!("Received shutdown signal, shutting down gracefully...");
        let _ = tx.send(true);
    });
    rx
}

/// Accept until told to stop, then let in-flight requests finish.
///
/// The drain is a channel rather than a counter: every connection task holds
/// a sender clone for its whole life, so once the listener is gone and the
/// last clone drops, `recv` returns `None` and the loop knows there is
/// nothing left in flight. `grace` is the point at which whatever is still
/// running is abandoned.
pub(crate) async fn accept_loop<S>(
    listener: TcpListener,
    serving: Serving<S>,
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

    // Connections are told to stop from here, not from the process-wide
    // signal. During a drain delay the listener is still open and what it
    // accepts has to be served normally, so the two have to be separable.
    // It also means a connection accepted after the signal still gets told,
    // which a clone of an already-observed receiver would not.
    let (conn_tx, conn_rx) = watch::channel(false);

    // Set once the signal arrives and there is a delay to serve out.
    let mut stop_accepting_at: Option<tokio::time::Instant> = None;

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
                            report_out_of_descriptors(&e);
                            tokio::time::sleep(Duration::from_millis(100)).await;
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
                let closing = conn_rx.clone();
                let token = drain.clone();
                tokio::task::spawn(async move {
                    serve_connection(stream, serving, closing).await;
                    drop(permit);
                    drop(token);
                });
            }
            _ = shutdown.changed(), if stop_accepting_at.is_none() => {
                if drain_delay.is_zero() {
                    break;
                }
                // Closing the listener the instant SIGTERM lands is what
                // turns a rolling restart into refused connections: the
                // load balancer is still sending work when the socket
                // goes. Keep accepting, and keep answering the readiness
                // probe, until it has had time to take this instance out.
                if announce {
                    log::info!(
                        "Shutdown signalled. Still accepting for {drain_delay:?} so callers can be routed away."
                    );
                }
                stop_accepting_at = Some(tokio::time::Instant::now() + drain_delay);
            }
            _ = sleep_until(stop_accepting_at), if stop_accepting_at.is_some() => break,
        }
    }

    // Nothing new gets in from here. Releasing the listener also releases
    // the port, so a replacement process can bind while this one drains.
    drop(listener);
    drop(drain);
    let _ = conn_tx.send(true);

    if announce {
        log::info!("No longer accepting new connections. Waiting for in-flight requests...");
    }

    // recv resolves with None once every connection task has dropped its
    // token, which is the real "everything finished".
    match tokio::time::timeout(grace, drained.recv()).await {
        Ok(_) => {
            if announce {
                log::info!("Shutdown complete.");
            }
        }
        Err(_) => {
            if announce {
                log::warn!(
                    "Shutdown deadline of {:?} reached with requests still in flight, closing them",
                    grace
                );
            }
        }
    }
    Ok(())
}

/// Serve one connection.
///
/// The hyper calls below are boxed. Both are cold, an HTTP/1.1 connection
/// never reaches them, and inlining them put hyper's whole connection state
/// into the size of every spawned task.
async fn serve_connection<S>(
    stream: TcpStream,
    serving: Serving<S>,
    shutdown: watch::Receiver<bool>,
) where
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
            let closing = shutdown.clone();
            match super::h1::serve(
                &mut stream,
                &mut service,
                serving.max_body_size,
                serving.body_idle,
                serving.write_idle,
                serving.head_timeout,
                serving.resolved_cors.as_ref(),
                closing,
            )
            .await
            {
                Ok(super::h1::Outcome::Done) => return,
                // Not ours: hand hyper the bytes we already read along with
                // the socket, or it starts reading midway through a request.
                Ok(super::h1::Outcome::NotOurProtocol(read)) => {
                    let io = TokioIo::new(super::h1::Rewind::new(read, stream));
                    Box::pin(serve_with_hyper(io, serving, shutdown)).await;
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
    Box::pin(serve_with_hyper(io, serving, shutdown)).await;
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
///
/// On shutdown each connection is told to finish what it is doing and stop:
/// hyper sends GOAWAY or closes after the current response rather than
/// having the socket pulled out from under a half-written reply.
async fn serve_with_hyper<S, I>(
    io: TokioIo<I>,
    serving: Serving<S>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{

    let http_version = serving.http_version;
    let head_timeout = serving.head_timeout;
    let service = BodyAdapter::new(serving.service)
        .with_cors(serving.cors)
        .with_body_limit(serving.max_body_size);
    let hyper_service = TowerToHyperService::new(service);

    let result: std::result::Result<(), Box<dyn StdError + Send + Sync>> = match http_version {
        HttpVersion::Http1 => {
            let conn = http1::Builder::new()
                // Caps worst-case read buffering; bodies stream regardless, so
                // JSON workloads are unaffected while 500-connection bursts
                // cannot each pin 400 KB.
                .max_buf_size(32 * 1024)
                // Reaps connections idle past the header timeout, so keep-alive
                // counts cannot accumulate without bound.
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
            .map_err(|e| Box::new(e) as Box<dyn StdError + Send + Sync>)
        }
        HttpVersion::Http2 => {
            let mut builder = http2::Builder::new(TokioExecutor);
            let conn = tune_h2(&mut builder).serve_connection(io, hyper_service);
            tokio::pin!(conn);
            tokio::select! {
                outcome = conn.as_mut() => outcome,
                _ = shutdown.changed() => {
                    conn.as_mut().graceful_shutdown();
                    conn.await
                }
            }
            .map_err(|e| Box::new(e) as Box<dyn StdError + Send + Sync>)
        }
        HttpVersion::Auto => {
            let mut builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor);
            // An Auto server that negotiates h2 gets the same settings as
            // one configured for h2 outright. These two drifted apart once,
            // with adaptive_window on here and off there.
            builder
                .http2()
                .initial_stream_window_size(H2_STREAM_WINDOW)
                .initial_connection_window_size(H2_CONNECTION_WINDOW)
                .timer(hyper_util::rt::TokioTimer::new())
                .keep_alive_interval(Duration::from_secs(30))
                .keep_alive_timeout(Duration::from_secs(20));
            let conn = builder.serve_connection_with_upgrades(io, hyper_service);
            tokio::pin!(conn);
            tokio::select! {
                outcome = conn.as_mut() => outcome,
                _ = shutdown.changed() => {
                    conn.as_mut().graceful_shutdown();
                    conn.await
                }
            }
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
    grace: Duration,
    drain_delay: Duration,
    reuseport: bool,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    // Bind the first listener on this thread so a bad address fails here,
    // where the error can still be returned, rather than inside a worker.
    let mut first = Some(bind(addr, reuseport)?);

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
                        None => bind(addr, reuseport)?,
                    };
                    // Only the first worker narrates, or shutdown is logged
                    // once per core.
                    accept_loop(listener, serving, shutdown, grace, drain_delay, index == 0).await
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

#[cfg(test)]
mod shutdown_tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A handler that takes `delay` to answer and records that it did.
    #[derive(Clone)]
    struct Slow {
        delay: Duration,
        answered: Arc<AtomicBool>,
    }

    impl Service<ToxiRequest> for Slow {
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
            let delay = self.delay;
            let answered = self.answered.clone();
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                answered.store(true, Ordering::SeqCst);
                Ok(ToxiResponse::text("done"))
            })
        }
    }

    fn serving(service: Slow) -> Serving<Slow> {
        Serving {
            service,
            cors: None,
            resolved_cors: None,
            http_version: HttpVersion::Http1,
            max_body_size: 1024 * 1024,
            body_idle: Duration::from_secs(5),
            write_idle: None,
            head_timeout: Duration::from_secs(75),
            permits: None,
        }
    }

    /// The whole point of a graceful shutdown: the request that was already
    /// running gets its answer. A fixed sleep returns while it is still
    /// going and the client sees a broken pipe.
    #[tokio::test]
    async fn an_in_flight_request_is_waited_for() {
        let answered = Arc::new(AtomicBool::new(false));
        let listener = bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = watch::channel(false);
        let loop_handle = tokio::spawn(accept_loop(
            listener,
            serving(Slow {
                // longer than any fixed wait would be
                delay: Duration::from_millis(3500),
                answered: answered.clone(),
            }),
            rx,
            Duration::from_secs(20),
            Duration::ZERO,
            false,
        ));

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(150)).await;
        tx.send(true).unwrap();

        loop_handle.await.unwrap().unwrap();
        assert!(
            answered.load(Ordering::SeqCst),
            "the accept loop stopped while a request was still running"
        );

        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();
        let text = String::from_utf8_lossy(&response);
        assert!(text.starts_with("HTTP/1.1 200"), "response was: {text:?}");
        assert!(text.ends_with("done"), "truncated response: {text:?}");
    }

    /// Draining is bounded. A handler that never finishes must not hold the
    /// process open for ever.
    #[tokio::test]
    async fn the_drain_gives_up_at_the_deadline() {
        let listener = bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = watch::channel(false);
        let loop_handle = tokio::spawn(accept_loop(
            listener,
            serving(Slow {
                delay: Duration::from_secs(60),
                answered: Arc::new(AtomicBool::new(false)),
            }),
            rx,
            Duration::from_millis(300),
            Duration::ZERO,
            false,
        ));

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /stuck HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = std::time::Instant::now();
        tx.send(true).unwrap();
        loop_handle.await.unwrap().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the deadline was not honoured: waited {:?}",
            started.elapsed()
        );
    }

    /// An idle keep-alive connection has nothing to finish, so it must not
    /// hold the drain open until the deadline.
    #[tokio::test]
    async fn an_idle_connection_does_not_hold_the_drain() {
        let listener = bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = watch::channel(false);
        let loop_handle = tokio::spawn(accept_loop(
            listener,
            serving(Slow {
                delay: Duration::from_millis(1),
                answered: Arc::new(AtomicBool::new(false)),
            }),
            rx,
            Duration::from_secs(20),
            Duration::ZERO,
            false,
        ));

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /quick HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut head = [0u8; 12];
        client.read_exact(&mut head).await.unwrap();

        // Connection stays open and goes quiet, as a browser's would.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = std::time::Instant::now();
        tx.send(true).unwrap();
        loop_handle.await.unwrap().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "an idle connection held the drain for {:?}",
            started.elapsed()
        );
    }

    /// A rolling restart signals the process before the load balancer has
    /// finished routing away from it. Closing the listener at the signal
    /// turns that window into refused connections, which is a 502 for
    /// somebody. With a delay the socket stays open long enough to be taken
    /// out of rotation cleanly.
    #[tokio::test]
    async fn a_drain_delay_keeps_accepting_after_the_signal() {
        let listener = bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = watch::channel(false);
        let loop_handle = tokio::spawn(accept_loop(
            listener,
            serving(Slow {
                delay: Duration::from_millis(1),
                answered: Arc::new(AtomicBool::new(false)),
            }),
            rx,
            Duration::from_secs(20),
            Duration::from_millis(800),
            false,
        ));

        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(true).unwrap();

        // Well after the signal, and well before the delay is up: a health
        // check arriving here has to be answered, not refused.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut late = TcpStream::connect(addr)
            .await
            .expect("connection refused during the drain delay");
        late.write_all(b"GET /readyz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut answer = Vec::new();
        late.read_to_end(&mut answer).await.unwrap();
        let text = String::from_utf8_lossy(&answer);
        assert!(
            text.starts_with("HTTP/1.1 200"),
            "a request accepted during the drain delay was not served: {text:?}"
        );

        loop_handle.await.unwrap().unwrap();

        // Once the delay is spent the listener is gone for good.
        assert!(
            TcpStream::connect(addr).await.is_err(),
            "the listener outlived the drain delay"
        );
    }

    #[test]
    fn the_emfile_log_throttles() {
        let throttle = LogThrottle::new();
        assert!(throttle.allow(Duration::from_secs(60)).is_some());
        for _ in 0..500 {
            assert!(throttle.allow(Duration::from_secs(60)).is_none());
        }
        // Zero window lets the next one out, carrying the count it swallowed.
        assert_eq!(throttle.allow(Duration::ZERO), Some(500));
    }
}
