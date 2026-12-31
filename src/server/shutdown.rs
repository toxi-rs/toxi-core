//! Stopping a server from your own code, and knowing when it has stopped.
//!
//! Ctrl-C and SIGTERM always start a graceful shutdown. A
//! [`ShutdownHandle`] adds a trigger of your own and lets the rest of the
//! app follow along: wait for the stop to begin, then wait for the last
//! in-flight request to finish.
//!
//! ```rust,no_run
//! use toxi_core::server::ShutdownHandle;
//! use toxi_core::{Result, Router, Server};
//!
//! # async fn example(router: Router) -> Result<()> {
//! let handle = ShutdownHandle::new();
//!
//! // a background worker that stops with the server
//! let worker = {
//!     let handle = handle.clone();
//!     tokio::spawn(async move {
//!         loop {
//!             tokio::select! {
//!                 _ = handle.stopping() => break,
//!                 _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
//!                     // periodic work
//!                 }
//!             }
//!         }
//!         // requests may still be finishing; wait for them before
//!         // closing what they use
//!         handle.stopped().await;
//!     })
//! };
//!
//! Server::new(router)
//!     .with_shutdown_handle(handle.clone())
//!     .listen("0.0.0.0:8080")
//!     .await?;
//! let _ = worker.await;
//! # Ok(())
//! # }
//! ```

use std::future::Future;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use super::bound::Stop;

const RUNNING: u8 = 0;
const STOPPING: u8 = 1;
const STOPPED: u8 = 2;

/// Starts a graceful shutdown from your code and tells you how it goes.
///
/// Give a clone to [`Server::with_shutdown_handle`](crate::Server::with_shutdown_handle)
/// (or the same method on [`SecureServer`](crate::tls::SecureServer) and
/// `Http3Server`) and keep the rest. Clones share one state, and one
/// handle may be given to several listeners so they stop together.
///
/// - [`shutdown`](Self::shutdown) starts the stop, the same as SIGTERM.
/// - [`stopping`](Self::stopping) resolves once a stop has begun, whatever
///   started it: this handle, a signal, or a
///   [`with_graceful_shutdown`](crate::Server::with_graceful_shutdown) future.
/// - [`stopped`](Self::stopped) resolves once the listener has closed and
///   the requests in flight have finished, or
///   [`shutdown_timeout`](crate::Server::shutdown_timeout) has passed.
#[derive(Clone)]
pub struct ShutdownHandle {
    state: Arc<watch::Sender<u8>>,
}

impl Default for ShutdownHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ShutdownHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match *self.state.borrow() {
            RUNNING => "running",
            STOPPING => "stopping",
            _ => "stopped",
        };
        f.debug_struct("ShutdownHandle").field("state", &state).finish()
    }
}

impl ShutdownHandle {
    /// A handle for a server that has not stopped.
    pub fn new() -> Self {
        let (tx, _) = watch::channel(RUNNING);
        Self { state: Arc::new(tx) }
    }

    /// Start a graceful shutdown: stop accepting (after any `drain_delay`),
    /// let requests in flight finish, then return from `listen`.
    pub fn shutdown(&self) {
        self.advance(STOPPING);
    }

    /// Whether a shutdown has begun.
    pub fn is_stopping(&self) -> bool {
        *self.state.borrow() >= STOPPING
    }

    /// Whether the server has finished stopping.
    pub fn is_stopped(&self) -> bool {
        *self.state.borrow() >= STOPPED
    }

    /// Resolves once a shutdown has begun.
    pub async fn stopping(&self) {
        self.reach(STOPPING).await
    }

    /// Resolves once the server has closed its listener and the requests
    /// in flight are done, or the shutdown timeout cut them off.
    pub async fn stopped(&self) {
        self.reach(STOPPED).await
    }

    async fn reach(&self, at: u8) {
        let mut rx = self.state.subscribe();
        let _ = rx.wait_for(|s| *s >= at).await;
    }

    fn advance(&self, to: u8) {
        self.state.send_if_modified(|s| {
            if *s < to {
                *s = to;
                true
            } else {
                false
            }
        });
    }
}

/// What a builder collected: a future of the app's own, and a handle.
#[derive(Default)]
pub(crate) struct Hooks {
    // in a Mutex only so the builder stays Sync
    signal: Mutex<Option<Stop>>,
    handle: Option<ShutdownHandle>,
}

impl Hooks {
    pub(crate) fn set_signal(&mut self, signal: impl Future<Output = ()> + Send + 'static) {
        *self.signal.get_mut().unwrap_or_else(|e| e.into_inner()) = Some(Box::pin(signal));
    }

    pub(crate) fn set_handle(&mut self, handle: ShutdownHandle) {
        self.handle = Some(handle);
    }

    /// The stop channel for an accept loop: signals, `also`, the app's
    /// future and the handle, whichever comes first. The guard marks the
    /// handle stopped when it drops, which is after the drain.
    pub(crate) fn channel(self, also: Option<Stop>) -> (watch::Receiver<bool>, Stopped) {
        let signal = self.signal.into_inner().unwrap_or_else(|e| e.into_inner());
        let handle = self.handle;
        let stop = merge(merge(also, signal), handle.clone().map(|h| -> Stop {
            Box::pin(async move { h.stopping().await })
        }));
        let rx = super::accept::shutdown_channel_or(stop);
        if let Some(handle) = &handle {
            // a signal starts the stop too, and the handle should say so
            let handle = handle.clone();
            let mut seen = rx.clone();
            tokio::spawn(async move {
                if seen.wait_for(|stop| *stop).await.is_ok() {
                    handle.advance(STOPPING);
                }
            });
        }
        (rx, Stopped(handle))
    }
}

/// Marks the handle stopped once the listener that holds it returns.
pub(crate) struct Stopped(Option<ShutdownHandle>);

impl Drop for Stopped {
    fn drop(&mut self) {
        if let Some(handle) = &self.0 {
            handle.advance(STOPPED);
        }
    }
}

fn merge(a: Option<Stop>, b: Option<Stop>) -> Option<Stop> {
    match (a, b) {
        (Some(a), Some(b)) => Some(Box::pin(async move {
            tokio::select! {
                _ = a => {}
                _ = b => {}
            }
        })),
        (a, None) => a,
        (None, b) => b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_handle_walks_through_its_states() {
        let handle = ShutdownHandle::new();
        assert!(!handle.is_stopping());
        let (mut rx, guard) = Hooks { handle: Some(handle.clone()), ..Default::default() }.channel(None);
        handle.shutdown();
        rx.wait_for(|s| *s).await.unwrap();
        assert!(handle.is_stopping() && !handle.is_stopped());
        drop(guard);
        handle.stopped().await;
        assert!(handle.is_stopped());
    }
}
