//! Plumbing the serverless adapters share with `Server`: swapping the
//! service for a wrapped one, and serving a listener bound elsewhere.

use std::future::Future;
use std::pin::Pin;

use tokio::net::TcpListener;
use tower_service::Service;

use super::{accept, adapter, Serving, Server};
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};

/// Something besides a signal that ends the server.
pub(crate) type Stop = Pin<Box<dyn Future<Output = ()> + Send>>;

impl<S> Server<S> {
    /// The same settings around another service.
    #[allow(dead_code)]
    pub(crate) fn map_service<T>(self, wrap: impl FnOnce(S) -> T) -> Server<T> {
        Server {
            service: wrap(self.service),
            addr: self.addr,
            cors_config: self.cors_config,
            http_version: self.http_version,
            max_body_size: self.max_body_size,
            body_idle: self.body_idle,
            write_idle: self.write_idle,
            head_timeout: self.head_timeout,
            raise_file_limit: self.raise_file_limit,
            workers: self.workers,
            max_connections: self.max_connections,
            reuse_port: self.reuse_port,
            shutdown_grace: self.shutdown_grace,
            drain_delay: self.drain_delay,
            hooks: self.hooks,
            #[cfg(unix)]
            unix_mode: self.unix_mode,
            #[cfg(feature = "idle-exit")]
            idle_exit: self.idle_exit,
        }
    }
}

impl<S> Server<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    /// One accept loop on a listener that is already bound. No worker
    /// threads, no descriptor limit games: a function instance has one
    /// core and serves one caller.
    #[allow(dead_code)]
    pub(crate) async fn serve_bound(self, listener: TcpListener, stop: Option<Stop>) -> Result<()> {
        let shutdown = accept::shutdown_channel_or(stop);
        let serving = Serving {
            resolved_cors: self
                .cors_config
                .as_ref()
                .map(|c| std::sync::Arc::new(adapter::ResolvedCors::resolve(c))),
            cors: self.cors_config,
            service: self.service,
            http_version: self.http_version,
            max_body_size: self.max_body_size,
            body_idle: self.body_idle,
            write_idle: self.write_idle,
            head_timeout: self.head_timeout,
            permits: self.max_connections.map(|cap| std::sync::Arc::new(tokio::sync::Semaphore::new(cap))),
        };
        accept::accept_loop(listener, serving, shutdown, self.shutdown_grace, self.drain_delay, true).await
    }
}
