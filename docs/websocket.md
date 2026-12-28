# WebSocket

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

Two halves, and only the second needs a feature.

`WebSocketUpgrade`, the extractor that performs the handshake, is compiled
into every build. `ws::WebSocket`, which puts frames on top of the
upgraded stream, is behind the `ws` feature.

## The upgrade

```rust,ignore
pub struct WebSocketUpgrade {
    pub key: String,
    pub on_upgrade: Option<hyper::upgrade::OnUpgrade>,
    pub extensions: http::Extensions,
}

impl WebSocketUpgrade {
    pub fn response(&self) -> Response;

    pub fn on_upgrade<F, Fut>(self, callback: F) -> Response
    where
        F: FnOnce(hyper::upgrade::Upgraded, http::Extensions) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static;

    // behind `ws`
    pub fn on_upgrade_socket<F, Fut>(self, callback: F) -> Response
    where
        F: FnOnce(UpgradedSocket, http::Extensions) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static;

    pub fn on_upgrade_socket_with<F, Fut>(self, config: Option<WebSocketConfig>, callback: F) -> Response
    where
        F: FnOnce(UpgradedSocket, http::Extensions) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static;
}
```

All three return the 101 response immediately and spawn the callback for
when the upgrade completes. An upgrade that fails is logged at debug; the
101 has already gone out either way. The request's extensions are captured
and handed to the callback, so state the router put there is still
reachable inside the socket task.

`on_upgrade_socket` is `on_upgrade_socket_with(None, ..)`.

### What the handshake checks

The extractor reads two headers and compares one.

`Upgrade` has to be the token `websocket`, trimmed and compared without
regard to case, because RFC 6455 makes it case-insensitive and real
clients send `WebSocket`. `Sec-WebSocket-Key` has to be present and valid
UTF-8; its length and base64 form are not checked.

Nothing else is examined: not `Connection`, not `Sec-WebSocket-Version`,
not `Sec-WebSocket-Protocol`, not `Origin`. A handler that needs any of
those should read them itself.

A failed check is `Error::BadRequest`, so 400.

The 101 carries `upgrade: websocket`, `connection: upgrade` and
`sec-websocket-accept`, the last being
`base64(sha1(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))`. No
subprotocol is echoed back.

## The socket

```rust,ignore
pub use tokio_tungstenite::tungstenite::protocol::{Message, Role, WebSocketConfig};
pub use tokio_tungstenite::tungstenite::Error as WsError;

pub type UpgradedSocket = WebSocket<TokioIo<hyper::upgrade::Upgraded>>;

impl<S: AsyncRead + AsyncWrite + Unpin> WebSocket<S> {
    pub async fn from_raw(io: S, role: Role, config: Option<WebSocketConfig>) -> Self;
    pub async fn recv(&mut self) -> Option<Result<Message, WsError>>;
    pub async fn send(&mut self, msg: Message) -> Result<(), WsError>;
    pub async fn flush(&mut self) -> Result<(), WsError>;
    pub async fn close(&mut self) -> Result<(), WsError>;
    pub fn get_mut(&mut self) -> &mut WebSocketStream<S>;
    pub fn into_inner(self) -> WebSocketStream<S>;
}
```

`Message` is tungstenite's, re-exported, so `Message::Text("hi".into())`
and `msg.is_close()` are the usual API. tokio-tungstenite is pinned at
0.24.

```rust
use toxi_core::{Router, WebSocketUpgrade};

let mut router = Router::new();
router.get("/echo", |ws: WebSocketUpgrade| async move {
    ws.on_upgrade_socket(|mut socket, _extensions| async move {
        while let Some(Ok(msg)) = socket.recv().await {
            if msg.is_close() {
                break;
            }
            if (msg.is_text() || msg.is_binary()) && socket.send(msg).await.is_err() {
                break;
            }
        }
    })
});
```

### When a send is written and when it is batched

A handler that has never called `recv` gets an immediate write: `send` is
a feed plus a flush. That is what makes a push-only socket work, a
notification or live-updates endpoint that never reads, and it is also
what gets a greeting out before the first `recv`.

Once the handler has taken its first `recv`, `send` only feeds, and the
queued frames are flushed by the next `recv` when it is about to block on
the socket. Waiting on a read with unwritten bytes in hand is how both
ends end up waiting for each other, so the flush happens at exactly that
point and nowhere else.

Before flushing, `recv` tries one non-blocking poll of the read side. If a
message is already decoded it comes back with no write in between, which
is how one wakeup answers a whole pipelined batch. If four of those probes
in a row come back empty the probing stops, and it is re-enabled every 64
messages, so a request-response client does not pay for a probe it never
benefits from.

Measured on 16 cores with 4,096 connections: 13.3M frames a second at 16
frames in flight, against 2.06M with a flush per message, and batch
latency 4.9 ms against 31.9 ms. At one frame in flight it is 1.25M either
way.

`flush` forces the write without reading. `close` flushes and sends a
close frame.

## Serving

A WebSocket is an HTTP upgrade, so the connection goes to hyper rather
than the HTTP/1.1 codec, with the bytes already read replayed into it.
That happens whatever `with_http_version` is set to, and nothing has to be
configured for it. A server built by hand out of `BodyAdapter` and
`TowerToHyperService` needs hyper's `.with_upgrades()`.
