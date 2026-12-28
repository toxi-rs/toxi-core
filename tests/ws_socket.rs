//! The `ws` feature's socket API: batching has to be invisible to a handler
//! written one message at a time, and must never leave a reply unwritten
//! while the server waits for the next one.
#![cfg(feature = "ws")]

use std::net::SocketAddr;

use futures_util::{SinkExt, StreamExt};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;

fn echo_router() -> toxi_core::router::Router {
    use toxi_core::extract::WebSocketUpgrade;
    use toxi_core::router::Router;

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
    router
}

async fn serve(service: toxi_core::router::Router) -> (SocketAddr, oneshot::Sender<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, _) = accepted.unwrap();
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let adapter = toxi_core::server::BodyAdapter::new(service.clone());
                    tokio::spawn(async move {
                        let svc = hyper_util::service::TowerToHyperService::new(adapter);
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .with_upgrades()
                            .await;
                    });
                }
                _ = &mut rx => break,
            }
        }
    });

    (addr, tx)
}

/// 32 frames in one write, 32 back. A handler that never flushes by hand must
/// still answer a client waiting on the whole batch, or this hangs.
#[tokio::test]
async fn pipelined_batch_is_answered() {
    let (addr, _shutdown) = serve(echo_router()).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/echo"))
        .await
        .expect("connect");

    const N: usize = 32;
    for i in 0..N {
        ws.feed(Message::Text(format!("m{i}").into())).await.unwrap();
    }
    ws.flush().await.unwrap();

    let read = async {
        for i in 0..N {
            let got = ws.next().await.expect("no reply").expect("reply");
            assert_eq!(got.to_string(), format!("m{i}"));
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), read)
        .await
        .expect("batch unanswered: the server waited on a read with replies unwritten");
}

/// One at a time, with nothing else sent to push the reply out.
#[tokio::test]
async fn single_message_is_flushed() {
    let (addr, _shutdown) = serve(echo_router()).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/echo"))
        .await
        .expect("connect");

    for i in 0..4 {
        ws.send(Message::Text(format!("one{i}").into())).await.unwrap();
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
            .await
            .expect("reply never arrived, so it was left unflushed")
            .expect("no reply")
            .expect("reply");
        assert_eq!(got.to_string(), format!("one{i}"));
    }
}

/// A slow trickle: a gap between messages must not hold a reply back.
#[tokio::test]
async fn reply_arrives_before_the_next_message() {
    let (addr, _shutdown) = serve(echo_router()).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/echo"))
        .await
        .expect("connect");

    for i in 0..3 {
        ws.send(Message::Binary(vec![i as u8; 64].into())).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
            .await
            .expect("reply held back across an idle gap")
            .expect("no reply")
            .expect("reply");
        assert_eq!(got.into_data().len(), 64);
    }
}

/// Close still works, and the server does not answer with anything else.
#[tokio::test]
async fn close_is_answered() {
    let (addr, _shutdown) = serve(echo_router()).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/echo"))
        .await
        .expect("connect");

    ws.send(Message::Text("bye".into())).await.unwrap();
    let echoed = ws.next().await.expect("no echo").expect("echo");
    assert_eq!(echoed.to_string(), "bye");

    ws.close(None).await.unwrap();
    let last = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
        .await
        .expect("no answer to close");
    match last {
        None => {}
        Some(Ok(msg)) => assert!(msg.is_close(), "unexpected frame after close: {msg:?}"),
        Some(Err(_)) => {}
    }
}

/// A handler that only ever pushes. Nothing calls `recv`, so nothing else
/// is going to flush for it, and every frame has to go out on its own.
#[tokio::test]
async fn a_push_only_handler_reaches_the_client() {
    use toxi_core::extract::WebSocketUpgrade;
    use toxi_core::router::Router;

    let mut router = Router::new();
    router.get("/push", |ws: WebSocketUpgrade| async move {
        ws.on_upgrade_socket(|mut socket, _extensions| async move {
            for i in 0..3 {
                if socket.send(Message::Text(format!("tick {i}"))).await.is_err() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            // Stay open: a notification socket does not close after pushing.
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        })
    });

    let (addr, _stop) = serve(router).await;
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{addr}/push")).await.unwrap();

    for i in 0..3 {
        let got = tokio::time::timeout(std::time::Duration::from_secs(3), socket.next())
            .await
            .unwrap_or_else(|_| panic!("push {i} never arrived"))
            .expect("stream ended")
            .expect("frame");
        assert_eq!(got, Message::Text(format!("tick {i}")));
    }
}

/// The greeting a handler sends before it starts reading has to arrive
/// before the client says anything.
#[tokio::test]
async fn a_greeting_sent_before_the_first_recv_arrives() {
    use toxi_core::extract::WebSocketUpgrade;
    use toxi_core::router::Router;

    let mut router = Router::new();
    router.get("/greet", |ws: WebSocketUpgrade| async move {
        ws.on_upgrade_socket(|mut socket, _extensions| async move {
            let _ = socket.send(Message::Text("hello".into())).await;
            while let Some(Ok(msg)) = socket.recv().await {
                if msg.is_close() {
                    break;
                }
            }
        })
    });

    let (addr, _stop) = serve(router).await;
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{addr}/greet")).await.unwrap();

    let got = tokio::time::timeout(std::time::Duration::from_secs(3), socket.next())
        .await
        .expect("greeting never arrived")
        .expect("stream ended")
        .expect("frame");
    assert_eq!(got, Message::Text("hello".into()));
}

/// `recv` inside `select!` gets dropped whenever the other branch wins. If
/// that happens while it is writing queued replies, the next `recv` still
/// has to write them, or they sit in the buffer forever.
#[tokio::test]
async fn a_cancelled_recv_still_flushes_on_the_next_one() {
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::protocol::Role;
    use tokio_tungstenite::WebSocketStream;
    use toxi_core::ws::WebSocket;

    // tiny pipe, so the flush blocks until the client reads
    let (a, b) = tokio::io::duplex(64);
    let mut server = WebSocket::from_raw(a, Role::Server, None).await;
    let mut client = WebSocketStream::from_raw_socket(b, Role::Client, None).await;

    client.send(Message::text("hi")).await.unwrap();
    server.recv().await.unwrap().unwrap();

    let reply = "x".repeat(4096);
    server.send(Message::text(reply.clone())).await.unwrap();

    tokio::select! {
        _ = server.recv() => panic!("nothing was sent to read"),
        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
    }

    // the server waits for the next message, the client for the reply
    let next = tokio::spawn(async move {
        let got = server.recv().await;
        (server, got)
    });
    let got = tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .expect("the queued reply never arrived")
        .unwrap()
        .unwrap();
    assert_eq!(got.into_text().unwrap(), reply);

    client.send(Message::text("bye")).await.unwrap();
    let (_server, got) = next.await.unwrap();
    assert_eq!(got.unwrap().unwrap().into_text().unwrap(), "bye");
}
