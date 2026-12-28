//! Vercel Functions, behind the `serverless` feature.
//!
//! A Vercel function is an ordinary HTTP server on loopback plus a Unix
//! socket to the runtime. The process says `server-started` on the socket
//! once it is listening, gets plain HTTP requests carrying two internal
//! headers, and says `end` for each one when the response is done. Billing
//! for the instance stops once every request has ended, so `end` has to go
//! out promptly and exactly once.
//!
//! [`serve`] does all of that around a router. The same call runs behind
//! Vercel's own proxy or in a container (both set `PORT`) and on a laptop
//! (neither is set), so one entry point covers every layout. `docs/vercel.md` has the
//! project setup.

use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::net::UnixStream;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use tower_service::Service;

use crate::error::{Error, Result};
use crate::server::held::hold_until_sent;
use crate::server::Server;
use crate::types::{ToxiRequest, ToxiResponse};

/// The socket the runtime hands over. Set only inside a function.
pub const IPC_ENV: &str = "VERCEL_IPC_PATH";

const PING: &str = "/_vercel/ping";
const INVOCATION_ID: &str = "x-vercel-internal-invocation-id";
const REQUEST_ID: &str = "x-vercel-internal-request-id";
const INTERNAL_PREFIX: &str = "x-vercel-internal-";

/// True when Vercel started this process, in either layout.
pub fn in_vercel() -> bool {
    std::env::var_os(IPC_ENV).is_some() || std::env::var("VERCEL").as_deref() == Ok("1")
}

/// Serve a router as a Vercel function, with default server settings.
///
/// ```rust,no_run
/// use toxi_core::{Response, Result, Router};
///
/// async fn hello() -> Result<Response> { Ok(Response::text("hi")) }
///
/// #[tokio::main]
/// async fn main() -> Result<()> {
///     let mut router = Router::new();
///     router.get("/", hello);
///     toxi_core::serverless::vercel::serve(router).await
/// }
/// ```
pub async fn serve<S>(service: S) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    serve_with(Server::new(service)).await
}

/// [`serve`] with a `Server` you configured: body limit, CORS, timeouts.
/// Worker count and the listen address are chosen here.
pub async fn serve_with<S>(server: Server<S>) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let began = Instant::now();
    // Behind Vercel's proxy, in a container, or `PORT=8080 cargo run`.
    if let Some(port) = env_port("PORT") {
        return plain(server, SocketAddr::from(([0, 0, 0, 0], port))).await;
    }
    let Some(path) = std::env::var_os(IPC_ENV) else {
        return plain(server, SocketAddr::from(([127, 0, 0, 1], 3000))).await;
    };
    let port = env_port("VERCEL_DEV_PORT").unwrap_or(3000);
    native(server, std::path::Path::new(&path), port, began).await
}

/// The function layout: our own listener, and the runtime on a socket.
async fn native<S>(server: Server<S>, path: &std::path::Path, port: u16, began: Instant) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let ipc = UnixStream::connect(path).map_err(|e| {
        Error::InternalServerError(format!("{IPC_ENV}: connect {}: {e}", path.to_string_lossy()))
    })?;
    let ipc = Arc::new(Mutex::new(ipc));

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = crate::server::accept::bind(addr, false)?;

    let started = serde_json::json!({
        "type": "server-started",
        "payload": { "initDuration": began.elapsed().as_millis() as u64, "httpPort": port },
    });
    send(&ipc, &started).map_err(|e| Error::InternalServerError(format!("{IPC_ENV}: {e}")))?;

    server
        .map_service(|inner| Invocations { inner, ipc })
        .serve_bound(listener, None)
        .await
}

async fn plain<S>(server: Server<S>, addr: SocketAddr) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let listener = crate::server::accept::bind(addr, false)?;
    log::info!("Listening on http://{addr}");
    server.serve_bound(listener, None).await
}

fn env_port(name: &str) -> Option<u16> {
    std::env::var(name).ok()?.trim().parse().ok()
}

fn send(ipc: &Mutex<UnixStream>, message: &serde_json::Value) -> std::io::Result<()> {
    let mut frame = serde_json::to_vec(message)?;
    frame.push(0);
    let mut stream = ipc.lock().unwrap_or_else(|p| p.into_inner());
    stream.write_all(&frame)
}

/// Says `end` when dropped, which is when the response has gone out or
/// the request was abandoned. Either way the invocation is over.
struct End {
    ipc: Arc<Mutex<UnixStream>>,
    invocation: String,
    request: u64,
}

impl Drop for End {
    fn drop(&mut self) {
        let message = serde_json::json!({
            "type": "end",
            "payload": {
                "context": { "invocationId": self.invocation, "requestId": self.request },
                "error": null,
            },
        });
        if let Err(e) = send(&self.ipc, &message) {
            log::error!("could not end invocation {}: {e}", self.invocation);
        }
    }
}

#[derive(Clone)]
struct Invocations<S> {
    inner: S,
    ipc: Arc<Mutex<UnixStream>>,
}

impl<S> Service<ToxiRequest> for Invocations<S>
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

    fn call(&mut self, mut req: ToxiRequest) -> Self::Future {
        if req.uri().path() == PING {
            return Box::pin(async { Ok(crate::Response::text("OK")) });
        }

        let headers = req.headers_mut();
        let invocation = headers.get(INVOCATION_ID).and_then(|v| v.to_str().ok()).map(str::to_owned);
        let request = headers
            .get(REQUEST_ID)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok());
        let internal: Vec<_> = headers
            .keys()
            .filter(|k| k.as_str().starts_with(INTERNAL_PREFIX))
            .cloned()
            .collect();
        for name in internal {
            headers.remove(name);
        }

        let end = match (invocation, request) {
            (Some(invocation), Some(request)) => Some(End { ipc: self.ipc.clone(), invocation, request }),
            // Not from the runtime, so nobody is waiting for an `end`.
            _ => None,
        };
        let fut = self.inner.call(req);
        Box::pin(async move {
            let response = fut.await?;
            Ok(hold_until_sent(response, end))
        })
    }
}

#[cfg(test)]
#[path = "vercel_tests.rs"]
mod tests;
