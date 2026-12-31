//! The builder's settings, one method each.

use super::{HttpVersion, Server};
use crate::router::CorsConfig;
use crate::service::HttpService;

impl<S: HttpService> Server<S> {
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
    /// [`limits::default_total_connections`](crate::server::limits::default_total_connections).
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

    /// Also start a graceful shutdown when `signal` finishes, as well as on
    /// Ctrl-C or SIGTERM. `listen` returns once the requests in flight are
    /// done.
    ///
    /// ```rust,no_run
    /// # async fn example(router: toxi_core::Router) -> toxi_core::Result<()> {
    /// let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    /// # drop(stop);
    /// toxi_core::Server::new(router)
    ///     .with_graceful_shutdown(async move {
    ///         let _ = stopped.await;
    ///     })
    ///     .listen(8080)
    ///     .await
    /// # }
    /// ```
    pub fn with_graceful_shutdown(
        mut self,
        signal: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Self {
        self.hooks.set_signal(signal);
        self
    }

    /// Stop with a [`ShutdownHandle`](super::ShutdownHandle), and follow the
    /// stop from elsewhere in the app: `handle.stopping()` resolves when it
    /// begins, whatever began it, and `handle.stopped()` once the requests
    /// in flight are done.
    pub fn with_shutdown_handle(mut self, handle: super::ShutdownHandle) -> Self {
        self.hooks.set_handle(handle);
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


    /// File mode for a unix domain socket, applied right after it is bound.
    ///
    /// Unset, the process umask decides, which with the usual 022 lets only
    /// the owning user connect: connecting needs write permission on the
    /// socket file. `0o660` lets the owning group in too, which is what a
    /// reverse proxy running as another user in that group needs. Ignored
    /// for TCP.
    ///
    /// ```rust,no_run
    /// # async fn example(router: toxi_core::Router) -> toxi_core::Result<()> {
    /// toxi_core::Server::new(router)
    ///     .unix_socket_mode(0o660)
    ///     .listen("unix:/run/app/app.sock")
    ///     .await
    /// # }
    /// ```
    #[cfg(unix)]
    pub fn unix_socket_mode(mut self, mode: u32) -> Self {
        self.unix_mode = Some(mode);
        self
    }
}
