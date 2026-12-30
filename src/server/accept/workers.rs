//! Per-core workers, each with its own listener and runtime.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::sync::watch;
use tower_service::Service;

use super::{accept_loop_with, bind, Balance, Serving, WorkerListener};
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};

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
    let mut peers = Balance::split(count).into_iter();

    for index in 0..count {
        let peers = peers.next();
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
                        Some(std_listener) => WorkerListener::new(std_listener)?,
                        None => WorkerListener::bind(addr, reuseport)?,
                    };
                    // Only the first worker narrates, or shutdown is logged
                    // once per core.
                    accept_loop_with(listener, serving, shutdown, grace, drain_delay, index == 0, peers)
                        .await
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
