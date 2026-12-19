//! WebSocket sockets for handlers that took the upgrade.
//!
//! The point of this type is what [`WebSocket::recv`] does before it blocks.
//! Frames the last read already decoded come back without touching the
//! socket, and replies queued meanwhile go out in a single write once there
//! is nothing left to hand over. A handler written one message at a time
//! still answers a pipelined client one wakeup at a time.

use std::future::poll_fn;
use std::task::Poll;

use futures_util::{SinkExt, StreamExt};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::WebSocketStream;

pub use tokio_tungstenite::tungstenite::protocol::{Message, Role, WebSocketConfig};
pub use tokio_tungstenite::tungstenite::Error as WsError;

/// A WebSocket connection, reading and writing frames.
pub struct WebSocket<S> {
    inner: WebSocketStream<S>,
    unflushed: bool,
}

/// What [`WebSocketUpgrade::on_upgrade_socket`] hands a handler.
pub type UpgradedSocket = WebSocket<TokioIo<hyper::upgrade::Upgraded>>;

impl<S> WebSocket<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    /// Take over an already upgraded stream.
    pub async fn from_raw(io: S, role: Role, config: Option<WebSocketConfig>) -> Self {
        Self {
            inner: WebSocketStream::from_raw_socket(io, role, config).await,
            unflushed: false,
        }
    }

    /// The next message, or `None` once the connection is done.
    pub async fn recv(&mut self) -> Option<Result<Message, WsError>> {
        // Whatever the last read decoded is handed over first, with no write
        // in between: that is what lets one wakeup answer a batch of frames.
        if let Poll::Ready(next) = poll_fn(|cx| Poll::Ready(self.inner.poll_next_unpin(cx))).await {
            return next;
        }
        // Nothing decoded, so this call is about to block. Queued replies go
        // out first; blocking on a read with unwritten bytes in hand is how
        // both ends end up waiting for each other.
        if self.unflushed {
            self.unflushed = false;
            if let Err(e) = self.inner.flush().await {
                return Some(Err(e));
            }
        }
        self.inner.next().await
    }

    /// Queue a message. It leaves with the next flush, which [`Self::recv`]
    /// does before it blocks.
    pub async fn send(&mut self, msg: Message) -> Result<(), WsError> {
        self.unflushed = true;
        self.inner.feed(msg).await
    }

    /// Write queued messages now.
    pub async fn flush(&mut self) -> Result<(), WsError> {
        self.unflushed = false;
        self.inner.flush().await
    }

    /// Send a close frame and flush.
    pub async fn close(&mut self) -> Result<(), WsError> {
        self.unflushed = false;
        self.inner.close(None).await
    }

    /// The stream underneath, for anything this type does not cover.
    pub fn get_mut(&mut self) -> &mut WebSocketStream<S> {
        &mut self.inner
    }

    /// Give up the wrapper and keep the stream.
    pub fn into_inner(self) -> WebSocketStream<S> {
        self.inner
    }
}

impl crate::extract::WebSocketUpgrade {
    /// Upgrade and hand the handler a [`WebSocket`] rather than a raw stream.
    pub fn on_upgrade_socket<F, Fut>(self, callback: F) -> crate::Response
    where
        F: FnOnce(UpgradedSocket, http::Extensions) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.on_upgrade_socket_with(None, callback)
    }

    /// The same, with a tungstenite config of your own.
    pub fn on_upgrade_socket_with<F, Fut>(
        self,
        config: Option<WebSocketConfig>,
        callback: F,
    ) -> crate::Response
    where
        F: FnOnce(UpgradedSocket, http::Extensions) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.on_upgrade(move |upgraded, extensions| async move {
            let socket = WebSocket::from_raw(TokioIo::new(upgraded), Role::Server, config).await;
            callback(socket, extensions).await
        })
    }
}
