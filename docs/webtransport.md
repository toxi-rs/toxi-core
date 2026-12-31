# WebTransport

WebTransport gives a browser (or any client) streams and datagrams over
one HTTP/3 connection. It is like a WebSocket that can have many
independent streams, plus unreliable messages for things like game state
or live positions.

It needs the `webtransport` feature, which turns on `http3` too:

```toml
toxi-core = { version = "4", features = ["webtransport"] }
```

## Accepting sessions

Register a handler for a path on the `Http3Server`. Each session gets its
own call, and the session ends when the handler returns.

```rust,no_run
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use toxi_core::server::Http3Server;
use toxi_core::tls::TlsConfig;
use toxi_core::{Response, Result, Router};

async fn hello() -> Result<Response> { Ok(Response::text("hi")) }

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/", hello);

    let server = Http3Server::new(router).webtransport("/echo", |session| async move {
        while let Some((mut send, mut recv)) = session.accept_bi().await {
            tokio::spawn(async move {
                let mut message = Vec::new();
                if recv.read_to_end(&mut message).await.is_ok() {
                    let _ = send.write_all(&message).await;
                    let _ = send.shutdown().await;
                }
            });
        }
    });

    server
        .listen_tls("0.0.0.0:443".parse().unwrap(), &TlsConfig::new("cert.pem", "key.pem"))
        .await
}
```

Normal requests to the same server still reach the router.

In the browser:

```js
const wt = new WebTransport("https://example.com/echo");
await wt.ready;
const stream = await wt.createBidirectionalStream();
```

A CONNECT to a path with no handler gets a 404.

## What a session can do

| Method | What it does |
| --- | --- |
| `accept_bi()` | Wait for the client to open a two way stream |
| `accept_uni()` | Wait for the client to open a one way stream |
| `open_bi()` | Open a two way stream to the client |
| `open_uni()` | Open a one way stream to the client |
| `send_datagram(bytes)` | Send an unreliable message |
| `recv_datagram()` | Wait for the next message from the client |
| `max_datagram_size()` | The largest message that fits right now |
| `close(code, reason)` | End the session |
| `closed()` | Wait until the session ends, from either side |
| `stopping()`, `is_stopping()` | The server has begun to shut down |
| `path()`, `request()`, `remote_addr()` | Who opened it and how |

`SendStream` and `RecvStream` work with tokio's `AsyncWriteExt` and
`AsyncReadExt`. Call `shutdown()` on a `SendStream` to tell the client you
are done writing. `accept_bi`, `accept_uni` and `recv_datagram` return
`None` once the session is over.

Datagrams can be lost or arrive out of order. Use streams for anything
that has to arrive.

Run the accept loops side by side with `tokio::select!` when one session
uses several of them:

```rust,no_run
# use toxi_core::server::webtransport::WebTransportSession;
async fn session(s: WebTransportSession) {
    loop {
        tokio::select! {
            Some((send, recv)) = s.accept_bi() => { /* a stream */ }
            Some(data) = s.recv_datagram() => { let _ = s.send_datagram(data); }
            close = s.closed() => {
                println!("session ended: {:?}", close.reason);
                break;
            }
        }
    }
}
```

## Shutdown

When the server begins to shut down, `session.stopping()` resolves. Finish
what you are doing and return, or `close` with a code the client
understands. A session still open when `shutdown_timeout` runs out is
closed by the server, so a session never holds up the stop for longer
than that.

```rust,no_run
# use toxi_core::server::webtransport::WebTransportSession;
async fn session(s: WebTransportSession) {
    tokio::select! {
        _ = s.stopping() => s.close(0, "server restarting"),
        _ = s.closed() => {}
    }
}
```

## Client certificates

If the `TlsConfig` asks for client certificates, the verified chain is in
`session.request().extensions` as a `PeerIdentity`, the same as for a
normal request. See [tls.md](tls.md#client-certificates-mtls).

## Limits

- One session per connection. Browsers open a new connection for each
  `WebTransport` object by default, so this rarely shows.
- `close` closes the QUIC connection with your code and reason, which
  ends the session the same way for the client.
- WebTransport runs only over HTTP/3, so a client that cannot use UDP to
  reach the server cannot use it.
