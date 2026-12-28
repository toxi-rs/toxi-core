//! Exit once nobody has asked for anything in a while. `idle-exit` only.
//!
//! For hosts that stop a machine when its process exits and start it again
//! on the next request, so an idle app stops costing anything.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::Instant;

use tower_service::Service;

use super::bound::Stop;
use super::held::hold_until_sent;
use super::Server;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};

impl<S> Server<S> {
    /// Shut down gracefully after `after` with no request in flight.
    ///
    /// A request counts until its response is fully sent, so a long
    /// download or an event stream keeps the process up. Idle keep-alive
    /// connections do not. Nothing ticks in the meantime: one timer is
    /// armed for the moment the window would close and re-armed if a
    /// request came in first.
    ///
    /// Only worth it where the platform starts the process again on the
    /// next request, such as a Fly.io Machine with `auto_start_machines`.
    ///
    /// ```rust,no_run
    /// # async fn example(router: toxi_core::Router) -> toxi_core::Result<()> {
    /// use std::time::Duration;
    ///
    /// toxi_core::Server::new(router)
    ///     .exit_when_idle(Duration::from_secs(300))
    ///     .listen("0.0.0.0:8080")
    ///     .await
    /// # }
    /// ```
    pub fn exit_when_idle(mut self, after: Duration) -> Self {
        self.idle_exit = Some(after.max(Duration::from_secs(1)));
        self
    }

    pub(crate) fn watch_idle(self, after: Duration) -> (Server<Idle<S>>, Stop) {
        let state = Arc::new(State {
            started: Instant::now(),
            last: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
        });
        let stop = Box::pin(wait_idle(state.clone(), after));
        (self.map_service(|inner| Idle { inner, state }), stop)
    }
}

struct State {
    started: Instant,
    /// Milliseconds since `started` at the last request start or finish.
    last: AtomicU64,
    in_flight: AtomicUsize,
}

impl State {
    fn touch(&self) {
        let now = self.started.elapsed().as_millis() as u64;
        self.last.fetch_max(now, Ordering::Relaxed);
    }
}

async fn wait_idle(state: Arc<State>, after: Duration) {
    let window = after.as_millis() as u64;
    loop {
        let last = state.last.load(Ordering::Relaxed);
        let now = state.started.elapsed().as_millis() as u64;
        let quiet = now.saturating_sub(last);
        if quiet >= window && state.in_flight.load(Ordering::Relaxed) == 0 {
            log::info!("no requests for {after:?}, shutting down");
            return;
        }
        // Busy right now: look again a full window later.
        let wait = if quiet >= window { window } else { window - quiet };
        tokio::time::sleep(Duration::from_millis(wait)).await;
    }
}

struct InFlight(Arc<State>);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.touch();
        self.0.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
pub(crate) struct Idle<S> {
    inner: S,
    state: Arc<State>,
}

impl<S> Service<ToxiRequest> for Idle<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error>,
    S::Future: Send + 'static,
{
    type Response = ToxiResponse;
    type Error = Error;
    type Future = Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: ToxiRequest) -> Self::Future {
        self.state.in_flight.fetch_add(1, Ordering::Relaxed);
        self.state.touch();
        let guard = InFlight(self.state.clone());
        let fut = self.inner.call(req);
        Box::pin(async move {
            let response = fut.await?;
            Ok(hold_until_sent(response, guard))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> Arc<State> {
        Arc::new(State { started: Instant::now(), last: AtomicU64::new(0), in_flight: AtomicUsize::new(0) })
    }

    #[tokio::test(start_paused = true)]
    async fn fires_after_the_window() {
        let s = state();
        let begun = tokio::time::Instant::now();
        wait_idle(s, Duration::from_secs(5)).await;
        assert!(begun.elapsed() >= Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn waits_while_a_request_is_open() {
        let s = state();
        s.in_flight.fetch_add(1, Ordering::Relaxed);
        let guard = InFlight(s.clone());
        let waiter = tokio::spawn(wait_idle(s.clone(), Duration::from_secs(2)));
        tokio::time::sleep(Duration::from_secs(7)).await;
        assert!(!waiter.is_finished());
        drop(guard);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(waiter.is_finished());
    }

    #[tokio::test]
    async fn a_quiet_server_returns_from_listen() {
        let server = Server::new(crate::Router::new())
            .workers(1)
            .exit_when_idle(Duration::from_secs(1))
            .listen("127.0.0.1:0");
        let begun = std::time::Instant::now();
        let outcome = tokio::time::timeout(Duration::from_secs(10), server).await;
        assert!(matches!(outcome, Ok(Ok(()))), "{outcome:?}");
        assert!(begun.elapsed() >= Duration::from_secs(1));
    }
}
