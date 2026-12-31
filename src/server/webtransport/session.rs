//! What a WebTransport handler holds: the session and its streams.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use h3_datagram::datagram_handler::{DatagramReader, DatagramSender};
use h3_webtransport::server::WebTransportSession as Inner;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{mpsc, Mutex as AsyncMutex};

use crate::error::{Error, Result};

pub(crate) type Quic = h3_quinn::Connection;
pub(crate) type InnerSession = Inner<Quic, Bytes>;
type WtSend = h3_webtransport::stream::SendStream<h3_quinn::SendStream<Bytes>, Bytes>;
type WtRecv = h3_webtransport::stream::RecvStream<h3_quinn::RecvStream, Bytes>;
type Reader = DatagramReader<<Quic as h3_datagram::quic_traits::DatagramConnectionExt<Bytes>>::RecvDatagramHandler>;
type Sender = DatagramSender<<Quic as h3_datagram::quic_traits::DatagramConnectionExt<Bytes>>::SendDatagramHandler, Bytes>;

/// The send half of a WebTransport stream. Write with
/// [`tokio::io::AsyncWriteExt`]; `shutdown()` finishes the stream.
pub struct SendStream(pub(crate) WtSend);

/// The receive half of a WebTransport stream. Read with
/// [`tokio::io::AsyncReadExt`]; a read of zero bytes is the end.
pub struct RecvStream(pub(crate) WtRecv);

impl AsyncWrite for SendStream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl AsyncRead for RecvStream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl std::fmt::Debug for SendStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SendStream")
    }
}

impl std::fmt::Debug for RecvStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecvStream")
    }
}

/// How a session ended.
#[derive(Clone, Debug)]
pub struct SessionClose {
    /// The application code, when one was sent.
    pub code: Option<u64>,
    /// The reason text, or what went wrong underneath.
    pub reason: String,
}

/// One WebTransport session, handed to the handler registered with
/// [`Http3Server::webtransport`](crate::server::Http3Server::webtransport).
///
/// It ends when the handler returns, when [`close`](Self::close) is
/// called or when the client goes away.
pub struct WebTransportSession {
    pub(crate) inner: Arc<InnerSession>,
    pub(crate) quic: quinn::Connection,
    pub(crate) request: http::request::Parts,
    pub(crate) bi: AsyncMutex<mpsc::Receiver<(SendStream, RecvStream)>>,
    pub(crate) uni: AsyncMutex<mpsc::Receiver<RecvStream>>,
    pub(crate) reader: AsyncMutex<Reader>,
    pub(crate) sender: std::sync::Mutex<Sender>,
    pub(crate) stopping: tokio::sync::watch::Receiver<bool>,
}

impl std::fmt::Debug for WebTransportSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebTransportSession").field("path", &self.path()).finish_non_exhaustive()
    }
}

fn wrap<E: std::fmt::Display>(what: &str) -> impl Fn(E) -> Error + '_ {
    move |e| Error::InternalServerError(format!("webtransport {what}: {e}"))
}

impl WebTransportSession {
    /// The path the session was opened on.
    pub fn path(&self) -> &str {
        self.request.uri.path()
    }

    /// The CONNECT request that opened the session: headers, URI, and
    /// extensions such as [`PeerIdentity`](crate::tls::PeerIdentity).
    pub fn request(&self) -> &http::request::Parts {
        &self.request
    }

    /// The client's address.
    pub fn remote_addr(&self) -> std::net::SocketAddr {
        self.quic.remote_address()
    }

    /// Wait for the client to open a bidirectional stream. `None` once
    /// the session is over.
    pub async fn accept_bi(&self) -> Option<(SendStream, RecvStream)> {
        self.bi.lock().await.recv().await
    }

    /// Wait for the client to open a unidirectional stream.
    pub async fn accept_uni(&self) -> Option<RecvStream> {
        self.uni.lock().await.recv().await
    }

    /// Open a bidirectional stream to the client.
    pub async fn open_bi(&self) -> Result<(SendStream, RecvStream)> {
        use h3::quic::BidiStream as _;
        let stream = self.inner.open_bi(self.inner.session_id()).await.map_err(wrap("open_bi"))?;
        let (send, recv) = stream.split();
        Ok((SendStream(send), RecvStream(recv)))
    }

    /// Open a unidirectional stream to the client.
    pub async fn open_uni(&self) -> Result<SendStream> {
        let send = self.inner.open_uni(self.inner.session_id()).await.map_err(wrap("open_uni"))?;
        Ok(SendStream(send))
    }

    /// Send an unreliable datagram. Larger than
    /// [`max_datagram_size`](Self::max_datagram_size) is an error.
    pub fn send_datagram(&self, data: impl Into<Bytes>) -> Result<()> {
        self.sender
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .send_datagram(data.into())
            .map_err(wrap("datagram"))
    }

    /// The next datagram from the client. `None` once the session is over.
    pub async fn recv_datagram(&self) -> Option<Bytes> {
        let mut reader = self.reader.lock().await;
        reader.read_datagram().await.ok().map(|d| d.into_payload())
    }

    /// The largest datagram payload the path takes right now, if the
    /// client accepts datagrams at all.
    pub fn max_datagram_size(&self) -> Option<usize> {
        // a few bytes go on the quarter stream id in front
        self.quic.max_datagram_size().map(|n| n.saturating_sub(8))
    }

    /// End the session with an application code and a reason.
    pub fn close(&self, code: u32, reason: &str) {
        self.quic.close(quinn::VarInt::from_u32(code), reason.as_bytes());
    }

    /// Resolves once the server begins to shut down.
    ///
    /// Finish up and return (or [`close`](Self::close) with a code of your
    /// own) when it does. A session still open when `shutdown_timeout`
    /// runs out is closed by the server.
    pub async fn stopping(&self) {
        let mut rx = self.stopping.clone();
        let _ = rx.wait_for(|stop| *stop).await;
    }

    /// Whether the server has begun to shut down.
    pub fn is_stopping(&self) -> bool {
        *self.stopping.borrow()
    }

    /// Wait for the session to end, from either side.
    pub async fn closed(&self) -> SessionClose {
        match self.quic.closed().await {
            quinn::ConnectionError::ApplicationClosed(close) => SessionClose {
                code: Some(close.error_code.into_inner()),
                reason: String::from_utf8_lossy(&close.reason).into_owned(),
            },
            quinn::ConnectionError::LocallyClosed => {
                SessionClose { code: None, reason: "closed by the server".into() }
            }
            other => SessionClose { code: None, reason: other.to_string() },
        }
    }
}
