//! Trace and deadline headers go only where the app sends them.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::propagate::Propagation;
use super::*;

/// One call's request head, then a 200.
async fn capture() -> (std::net::SocketAddr, tokio::sync::oneshot::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        let mut buf = [0u8; 4096];
        let read = sock.read(&mut buf).await.unwrap_or(0);
        let _ = tx.send(String::from_utf8_lossy(&buf[..read]).to_ascii_lowercase());
        let _ = sock.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").await;
    });
    (addr, rx)
}

async fn head_of(client: &Client, path: &str, per_call: bool) -> String {
    let (addr, request) = capture().await;
    let mut call = client.get(&format!("http://{addr}{path}"));
    if per_call {
        call = call.propagate_context();
    }
    call.send().await.unwrap();
    request.await.unwrap()
}

fn carries_both(head: &str) -> bool {
    head.contains("traceparent:") && head.contains("grpc-timeout:")
}

fn carries_neither(head: &str) -> bool {
    !head.contains("traceparent:") && !head.contains("grpc-timeout:")
}

#[tokio::test]
async fn a_host_nobody_named_gets_neither_header() {
    let client = Client::new().unwrap();
    let head = head_of(&client, "/x", false).await;
    assert!(carries_neither(&head), "{head}");
}

#[tokio::test]
async fn a_named_host_gets_both() {
    let client = Client::builder().propagate_to("127.0.0.1").build().unwrap();
    let head = head_of(&client, "/x", false).await;
    assert!(carries_both(&head), "{head}");

    let other = Client::builder().propagate_to("orders.internal").build().unwrap();
    let head = head_of(&other, "/x", false).await;
    assert!(carries_neither(&head), "{head}");
}

#[tokio::test]
async fn one_call_can_ask_for_them() {
    let client = Client::new().unwrap();
    let head = head_of(&client, "/x", true).await;
    assert!(carries_both(&head), "{head}");
}

#[tokio::test]
async fn everywhere_is_the_old_way_and_off_still_wins() {
    let client = Client::builder().propagate_everywhere().build().unwrap();
    assert!(carries_both(&head_of(&client, "/x", false).await));

    let client = Client::builder()
        .propagate_everywhere()
        .no_trace_propagation()
        .no_deadline_propagation()
        .build()
        .unwrap();
    assert!(carries_neither(&head_of(&client, "/x", true).await));
}

#[test]
fn host_patterns_match_a_name_or_a_suffix() {
    let hosts = Propagation::hosts(&["Orders.Internal", "*.svc.cluster.local", ".mesh"]);
    assert!(hosts.allows("orders.internal"));
    assert!(hosts.allows("ORDERS.internal"));
    assert!(hosts.allows("pay.svc.cluster.local"));
    assert!(!hosts.allows("svc.cluster.local.evil.com"));
    assert!(hosts.allows("a.b.mesh"));
    assert!(!hosts.allows("api.stripe.com"));
    assert!(!Propagation::hosts(&[]).allows("anything"));
    assert!(Propagation::Everywhere.allows("anything"));
}
