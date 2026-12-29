//! The process-wide stop signal.

use tokio::sync::watch;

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
