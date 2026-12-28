# WebSocket

Enable the `ws` feature and use the `WebSocketUpgrade` extractor:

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

`on_upgrade_socket` returns the `101 Switching Protocols` response right
away and runs your closure once the connection is upgraded. The closure
also gets the request's extensions.

## The socket

| Method | Does |
| --- | --- |
| `recv()` | next message, or `None` when closed |
| `send(msg)` | sends a message |
| `flush()` | writes any queued messages now |
| `close()` | sends a close frame |

`Message` is re-exported from tungstenite, so `Message::Text("hi".into())`,
`msg.is_text()` and `msg.is_close()` work as usual.

Before the first `recv`, each `send` is written immediately, so push-only
sockets work as expected. After that, sends are queued and written when
the next `recv` waits for input. Call `flush()` if you need a message out
right away.

To change frame and message size limits, pass a `WebSocketConfig` to
`on_upgrade_socket_with`.

## Handshake

The handshake requires an `Upgrade: websocket` header and a
`Sec-WebSocket-Key`; otherwise the request gets 400. `Origin` and
`Sec-WebSocket-Protocol` are not checked, so read them in your handler if
you need to.

Without the `ws` feature, `WebSocketUpgrade::on_upgrade` still performs the
handshake and gives you the raw upgraded connection.

WebSocket works with every `HttpVersion` setting; nothing needs to be
configured.
