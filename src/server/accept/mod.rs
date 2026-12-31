//! Accepting connections and handing them to hyper.
//!
//! The interesting part is [`workers`]: one listener and one single-threaded
//! runtime per core, each with SO_REUSEPORT, so the kernel spreads incoming
//! connections and a connection is served start to finish on the thread that
//! accepted it. The alternative - one accept loop feeding a work-stealing
//! runtime - moves half of them to another core first.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tower_service::Service;

use super::HttpVersion;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};

pub(crate) mod balance;
mod conn;
mod raw;
mod signal;
mod throttle;
mod workers;

use conn::serve_connection;
pub(crate) use signal::{shutdown_channel, shutdown_channel_or};
pub(crate) use throttle::report_out_of_descriptors;
pub(crate) use workers::workers;
pub(crate) use raw::WorkerListener;
pub(crate) use balance::{moved_in, next, settle, take, Balance, Peers};
use balance::Counted;

/// A bound socket the accept loop can take connections from.
///
/// TCP and, on unix, a unix domain socket. Everything after the accept is
/// the same code for both.
pub(crate) trait Listener: Send + Sync + 'static {
    type Io: AsyncRead + AsyncWrite + Unpin + Send + 'static;

    /// The connection while it moves between worker runtimes.
    type Moved: Send + 'static;

    fn accept_io(&self) -> impl std::future::Future<Output = std::io::Result<Self::Io>> + Send;

    /// A connection not yet on any runtime, for a worker that may pass it on.
    fn accept_raw(&self) -> impl std::future::Future<Output = std::io::Result<Self::Moved>> + Send {
        async move { Self::detach(self.accept_io().await?) }
    }

    /// Per-connection socket options, run on the connection's own task.
    fn tune(_io: &Self::Io) {}

    /// Who is on the other end, put in each request's extensions.
    fn peer(_io: &Self::Io) -> Option<crate::PeerAddr> {
        None
    }

    /// Take a connection off this runtime's reactor.
    fn detach(io: Self::Io) -> std::io::Result<Self::Moved>;

    /// Put it on the current one.
    fn attach(moved: Self::Moved) -> std::io::Result<Self::Io>;
}

impl Listener for TcpListener {
    type Io = TcpStream;
    type Moved = std::net::TcpStream;

    fn accept_io(&self) -> impl std::future::Future<Output = std::io::Result<TcpStream>> + Send {
        async move { self.accept().await.map(|(stream, _)| stream) }
    }

    fn tune(stream: &TcpStream) {
        // Nagle off: small JSON responses stall behind delayed ACKs otherwise, at
        // negligible packet cost. A failure here doesn't change the common path.
        let _ = stream.set_nodelay(true);
    }

    fn peer(stream: &TcpStream) -> Option<crate::PeerAddr> {
        stream.peer_addr().ok().map(crate::PeerAddr::from)
    }

    fn detach(io: TcpStream) -> std::io::Result<std::net::TcpStream> {
        io.into_std()
    }

    fn attach(moved: std::net::TcpStream) -> std::io::Result<TcpStream> {
        TcpStream::from_std(moved)
    }
}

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


/// Accept until told to stop, then let in-flight requests finish.
///
/// The drain is a channel rather than a counter: every connection task holds
/// a sender clone for its whole life, so once the listener is gone and the
/// last clone drops, `recv` returns `None` and the loop knows there is
/// nothing left in flight. `grace` is the point at which whatever is still
/// running is abandoned.
pub(crate) async fn accept_loop<S, L>(
    listener: L,
    serving: Serving<S>,
    shutdown: watch::Receiver<bool>,
    grace: Duration,
    drain_delay: Duration,
    announce: bool,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    L: Listener,
{
    accept_loop_with(listener, serving, shutdown, grace, drain_delay, announce, None).await
}

/// [`accept_loop`], as one of several workers that even out their load.
pub(crate) async fn accept_loop_with<S, L>(
    listener: L,
    serving: Serving<S>,
    mut shutdown: watch::Receiver<bool>,
    grace: Duration,
    drain_delay: Duration,
    announce: bool,
    mut peers: Option<Peers<L::Moved>>,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    L: Listener,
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
            result = balance::next(&listener, peers.is_some()) => {
                // Returning here would drop the worker and everything on
                // it. EMFILE is the one that matters, and it arrives when
                // the server is busiest.
                let stream = match result {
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
                let Some((stream, permit, counted)) = balance::settle::<L>(&peers, stream, permit) else {
                    continue;
                };
                spawn_conn::<S, L>(stream, &serving, &conn_rx, &drain, permit, counted);
            }
            moving = balance::moved_in(&mut peers) => {
                if let Some((stream, permit, counted)) = moving.and_then(|m| balance::take::<L>(m, &peers)) {
                    spawn_conn::<S, L>(stream, &serving, &conn_rx, &drain, permit, counted);
                }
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
    // Senders get theirs back from now on. What already arrived is served.
    if let Some(p) = peers.as_mut() {
        p.inbox.close();
    }
    while let Some(moving) = peers.as_mut().and_then(|p| p.inbox.try_recv().ok()) {
        if let Some((stream, permit, counted)) = balance::take::<L>(moving, &peers) {
            spawn_conn::<S, L>(stream, &serving, &conn_rx, &drain, permit, counted);
        }
    }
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

fn spawn_conn<S, L>(
    stream: L::Io,
    serving: &Serving<S>,
    closing: &watch::Receiver<bool>,
    drain: &tokio::sync::mpsc::Sender<()>,
    permit: balance::Permit,
    counted: Option<Counted<L::Moved>>,
) where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    L: Listener,
{
    let serving = serving.clone();
    let closing = closing.clone();
    let token = drain.clone();
    tokio::task::spawn(async move {
        serve_connection::<S, L>(stream, serving, closing).await;
        drop(permit);
        drop(counted);
        drop(token);
    });
}

#[cfg(test)]
mod tests;
