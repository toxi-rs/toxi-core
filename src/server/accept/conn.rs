//! One accepted connection, from the first byte to the last.

use std::error::Error as StdError;
use std::time::Duration;

use hyper::server::conn::{http1, http2};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tower_service::Service;

use super::Serving;
use crate::error::Error;
use crate::server::{BodyAdapter, HttpVersion, TokioExecutor};
use crate::types::{ToxiRequest, ToxiResponse};

/// Serve one connection.
///
/// The hyper calls below are boxed. Both are cold, an HTTP/1.1 connection
/// never reaches them, and inlining them put hyper's whole connection state
/// into the size of every spawned task.
pub(super) async fn serve_connection<S>(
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
            match crate::server::h1::serve(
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
                Ok(crate::server::h1::Outcome::Done) => return,
                // Not ours: hand hyper the bytes we already read along with
                // the socket, or it starts reading midway through a request.
                Ok(crate::server::h1::Outcome::NotOurProtocol(read)) => {
                    let io = TokioIo::new(crate::server::h1::Rewind::new(read, stream));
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
