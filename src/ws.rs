//! WebSocket sockets for handlers that took the upgrade.
//!
//! The point of this type is what [`WebSocket::recv`](crate::ws::WebSocket::recv) does before it blocks.
//! Frames the last read already decoded come back without touching the
//! socket, and replies queued meanwhile go out in a single write once there
//! is nothing left to hand over. A handler written one message at a time
//! still answers a pipelined client one wakeup at a time.
//!
//! The handshake itself is [`WebSocketUpgrade`](crate::WebSocketUpgrade),
//! which is compiled whatever the features; this module is what turns the
//! upgraded stream into frames. `docs/websocket.md` has both halves.

use std::future::poll_fn;
use std::task::Poll;

use futures_util::{SinkExt, StreamExt};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::WebSocketStream;

pub use tokio_tungstenite::tungstenite::protocol::{Message, Role, WebSocketConfig};
pub use tokio_tungstenite::tungstenite::Error as WsError;

/// Consecutive empty probes before we stop asking.
const PROBE_MISSES: u8 = 4;
/// Messages served without probing before we ask again.
const PROBE_AGAIN_AFTER: u16 = 64;

/// A WebSocket connection, reading and writing frames.
pub struct WebSocket<S> {
    inner: WebSocketStream<S>,
    unflushed: bool,
    // A probe costs a read that finds nothing when the peer sends one message
    // at a time, so a client that never pipelines stops being asked.
    misses: u8,
    since_probe: u16,
    // Batching is only safe once something is reading: `recv` is what
    // flushes. A handler that only ever pushes never calls it.
    reading: bool,
}

/// What [`crate::extract::WebSocketUpgrade::on_upgrade_socket`] hands a handler.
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
            misses: 0,
            since_probe: 0,
            reading: false,
        }
    }

    /// The next message, or `None` once the connection is done.
    ///
    /// Cancel-safe: it can sit in a `tokio::select!` branch. Dropped
    /// before it returns, it loses no message, and replies it was still
    /// writing go out on the next call to `recv` or [`Self::flush`].
    ///
    /// ```rust,no_run
    /// # async fn run(mut socket: toxi_core::ws::UpgradedSocket,
    /// #              mut events: tokio::sync::mpsc::Receiver<String>) {
    /// use toxi_core::ws::Message;
    ///
    /// loop {
    ///     tokio::select! {
    ///         msg = socket.recv() => match msg {
    ///             Some(Ok(msg)) if !msg.is_close() => { /* handle it */ }
    ///             _ => break,
    ///         },
    ///         Some(event) = events.recv() => {
    ///             if socket.send(Message::text(event)).await.is_err() {
    ///                 break;
    ///             }
    ///         }
    ///     }
    /// }
    /// # }
    /// ```
    pub async fn recv(&mut self) -> Option<Result<Message, WsError>> {
        self.reading = true;
        if self.unflushed && self.worth_probing() {
            // Whatever the last read decoded is handed over first, with no
            // write in between: that is what lets one wakeup answer a batch.
            let probed = poll_fn(|cx| Poll::Ready(self.inner.poll_next_unpin(cx))).await;
            if let Poll::Ready(next) = probed {
                self.misses = 0;
                return next;
            }
            self.misses = self.misses.saturating_add(1);
        }
        if self.unflushed {
            // About to block. Queued replies go out first; waiting on a read
            // with unwritten bytes in hand is how both ends end up waiting
            // for each other. The flag clears only once the flush is done,
            // so a recv dropped mid-flush leaves it for the next one.
            if let Err(e) = self.inner.flush().await {
                self.unflushed = false;
                return Some(Err(e));
            }
            self.unflushed = false;
        }
        self.inner.next().await
    }

    fn worth_probing(&mut self) -> bool {
        if self.misses < PROBE_MISSES {
            self.since_probe = 0;
            return true;
        }
        // Still ask now and then: a connection that starts pipelining
        // halfway through should get the batching too.
        self.since_probe += 1;
        if self.since_probe >= PROBE_AGAIN_AFTER {
            self.since_probe = 0;
            self.misses = PROBE_MISSES - 1;
            return true;
        }
        false
    }

    /// Send a message.
    ///
    /// Once the handler has called [`Self::recv`] this queues the frame and
    /// lets the next `recv` write it, which is what batches a pipelined
    /// exchange into one write. Before the first `recv`, and so for a
    /// handler that only ever pushes, it writes immediately: nothing else
    /// would, and a queued frame would sit there for the life of the
    /// connection.
    pub async fn send(&mut self, msg: Message) -> Result<(), WsError> {
        if !self.reading {
            return self.inner.send(msg).await;
        }
        self.unflushed = true;
        self.inner.feed(msg).await
    }

    /// Write queued messages now.
    pub async fn flush(&mut self) -> Result<(), WsError> {
        let done = self.inner.flush().await;
        self.unflushed = false;
        done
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
