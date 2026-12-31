//! WebTransport over the HTTP/3 server.
//!
//! A CONNECT with `:protocol webtransport` on a registered path turns the
//! QUIC connection into a session. h3-webtransport keeps one session per
//! connection; ordinary requests on that connection still reach the
//! router.

mod session;

pub use session::{RecvStream, SendStream, SessionClose, WebTransportSession};

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use h3::ext::Protocol;
use h3::server::RequestStream;
use h3_webtransport::server::AcceptedBi;
use http::{Method, Request, Response, StatusCode};
use tokio::sync::{mpsc, Mutex as AsyncMutex};
use tower_service::Service;

use super::Http3Server;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};
use session::InnerSession;

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
type Handler = Arc<dyn Fn(WebTransportSession) -> BoxFuture + Send + Sync>;
pub(crate) type Routes = Arc<HashMap<String, Handler>>;
type Stream = RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>;

impl<S: crate::service::HttpService> Http3Server<S> {
    /// Accept WebTransport sessions on `path`. Needs the `webtransport`
    /// feature.
    ///
    /// ```rust,no_run
    /// use toxi_core::server::Http3Server;
    /// use tokio::io::{AsyncReadExt, AsyncWriteExt};
    ///
    /// # fn build(router: toxi_core::Router) {
    /// let h3 = Http3Server::new(router).webtransport("/echo", |session| async move {
    ///     while let Some((mut send, mut recv)) = session.accept_bi().await {
    ///         let mut buf = Vec::new();
    ///         if recv.read_to_end(&mut buf).await.is_ok() {
    ///             let _ = send.write_all(&buf).await;
    ///             let _ = send.shutdown().await;
    ///         }
    ///     }
    /// });
    /// # }
    /// ```
    ///
    /// The session ends when the handler returns.
    pub fn webtransport<F, Fut>(mut self, path: &str, handler: F) -> Self
    where
        F: Fn(WebTransportSession) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler: Handler = Arc::new(move |session| Box::pin(handler(session)));
        Arc::make_mut(&mut self.webtransport).insert(path.to_string(), handler);
        self
    }
}

fn is_webtransport(req: &Request<()>) -> bool {
    req.method() == Method::CONNECT && req.extensions().get::<Protocol>() == Some(&Protocol::WEB_TRANSPORT)
}

/// The connection loop when sessions are on. Requests are resolved in
/// their own tasks as before; a session CONNECT comes back here, since
/// taking the session needs the connection itself.
pub(crate) async fn serve_connection<S>(
    quic: quinn::Connection,
    service: S,
    max_body: usize,
    peer: crate::server::http3_server::H3Peer,
    routes: Routes,
    stopping: tokio::sync::watch::Receiver<bool>,
    grace: std::time::Duration,
) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    let mut h3_conn = h3::server::builder()
        .enable_webtransport(true)
        .enable_extended_connect(true)
        .enable_datagram(true)
        .max_webtransport_sessions(1)
        .send_grease(true)
        .build(h3_quinn::Connection::new(quic.clone()))
        .await
        .map_err(|e| Error::InternalServerError(e.to_string()))?;

    let (connect_tx, mut connect_rx) = mpsc::channel::<(Request<()>, Stream, Handler)>(1);

    let (req, stream, handler) = loop {
        tokio::select! {
            accepted = h3_conn.accept() => match accepted {
                Ok(Some(resolver)) => {
                    let service = service.clone();
                    let peer = peer.clone();
                    let routes = routes.clone();
                    let connect_tx = connect_tx.clone();
                    tokio::spawn(async move {
                        let (req, mut stream) = match resolver.resolve_request().await {
                            Ok(pair) => pair,
                            Err(e) => return log::debug!("h3 request header error: {e}"),
                        };
                        if !is_webtransport(&req) {
                            let _ = Http3Server::<S>::handle_request(req, stream, service, max_body, peer).await;
                            return;
                        }
                        match routes.get(req.uri().path()) {
                            Some(handler) => {
                                let _ = connect_tx.send((req, stream, handler.clone())).await;
                            }
                            None => {
                                let _ = stream
                                    .send_response(Response::builder().status(StatusCode::NOT_FOUND).body(()).unwrap())
                                    .await;
                                let _ = stream.finish().await;
                            }
                        }
                    });
                }
                Ok(None) => return Ok(()),
                Err(e) => return Err(Error::InternalServerError(format!("h3 accept: {e}"))),
            },
            Some(connect) = connect_rx.recv() => break connect,
            // no session yet: nothing to wait for
            _ = until_stopping(stopping.clone()) => {
                let _ = h3_conn.shutdown(1).await;
                return Ok(());
            }
        }
    };

    let (mut parts, _) = req.into_parts();
    peer.stamp(&mut parts.extensions);
    let inner = InnerSession::accept(Request::from_parts(parts.clone(), ()), stream, h3_conn)
        .await
        .map_err(|e| Error::InternalServerError(format!("webtransport accept: {e}")))?;
    let inner = Arc::new(inner);

    let (bi_tx, bi_rx) = mpsc::channel(32);
    let (uni_tx, uni_rx) = mpsc::channel(32);
    let session = WebTransportSession {
        reader: AsyncMutex::new(inner.datagram_reader()),
        sender: std::sync::Mutex::new(inner.datagram_sender()),
        inner: inner.clone(),
        quic: quic.clone(),
        request: parts,
        bi: AsyncMutex::new(bi_rx),
        uni: AsyncMutex::new(uni_rx),
        stopping: stopping.clone(),
    };

    let driver = tokio::spawn(drive(inner, bi_tx, uni_tx, service, max_body, peer));
    // the handler hears the stop through session.stopping(); one that
    // does not return within the grace period is closed here
    let deadline = async {
        until_stopping(stopping).await;
        tokio::time::sleep(grace).await;
    };
    tokio::select! {
        _ = handler(session) => {}
        _ = deadline => {
            quic.close(quinn::VarInt::from_u32(0x100), b"server shutting down");
        }
    }
    driver.abort();
    // handler done, session done
    quic.close(quinn::VarInt::from_u32(0), b"");
    Ok(())
}

async fn until_stopping(mut rx: tokio::sync::watch::Receiver<bool>) {
    if rx.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Keep the connection polled and route what arrives: streams to the
/// session, requests to the router.
async fn drive<S>(
    inner: Arc<InnerSession>,
    bi_tx: mpsc::Sender<(SendStream, RecvStream)>,
    uni_tx: mpsc::Sender<RecvStream>,
    service: S,
    max_body: usize,
    peer: crate::server::http3_server::H3Peer,
) where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    loop {
        tokio::select! {
            bi = inner.accept_bi() => {
                let Ok(Some(resolver)) = bi else { break };
                let bi_tx = bi_tx.clone();
                let service = service.clone();
                let peer = peer.clone();
                tokio::spawn(async move {
                    use h3::quic::BidiStream as _;
                    match resolver.resolve().await {
                        Ok(AcceptedBi::BidiStream(_, stream)) => {
                            let (send, recv) = stream.split();
                            let _ = bi_tx.send((SendStream(send), RecvStream(recv))).await;
                        }
                        Ok(AcceptedBi::Request(req, stream)) => {
                            let _ = Http3Server::<S>::handle_request(req, stream, service, max_body, peer).await;
                        }
                        Err(e) => log::debug!("webtransport stream: {e}"),
                    }
                });
            }
            uni = inner.accept_uni() => {
                let Ok(Some((_, recv))) = uni else { break };
                if uni_tx.send(RecvStream(recv)).await.is_err() {
                    break;
                }
            }
        }
    }
}
