//! Tests that need a live socket on the other end.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

/// A one-shot HTTP/1.1 server. `reply` is called per connection with the
/// attempt number and returns the raw bytes to write, or None to hang.
async fn serve(
    hits: Arc<AtomicU32>,
    reply: impl Fn(u32) -> Option<Vec<u8>> + Send + Sync + 'static,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let hits = hits.clone();
            let n = hits.fetch_add(1, Ordering::SeqCst);
            let bytes = reply(n);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                match bytes {
                    Some(bytes) => {
                        let _ = sock.write_all(&bytes).await;
                        let _ = sock.flush().await;
                    }
                    None => {
                        // hold it open and say nothing
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                }
            });
        }
    });
    addr
}

fn ok_body(body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{}",
        body.len(),
        body
    )
    .into_bytes()
}

fn status_only(code: u16) -> Vec<u8> {
    format!("HTTP/1.1 {code} X\r\ncontent-length: 0\r\n\r\n").into_bytes()
}

#[tokio::test]
async fn a_json_round_trip() {
    let hits = Arc::new(AtomicU32::new(0));
    let addr = serve(hits.clone(), |_| Some(ok_body(r#"{"sku":"widget-1"}"#))).await;

    let client = Client::new().unwrap();
    let res = client
        .get(&format!("http://{addr}/orders"))
        .header("x-request-id", "abc")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), http::StatusCode::OK);
    let value: serde_json::Value = res.json().await.unwrap();
    assert_eq!(value["sku"], "widget-1");
}

#[test]
fn a_client_nobody_configured_still_has_a_deadline() {
    assert_eq!(Client::new().unwrap().timeout(), Some(DEFAULT_TIMEOUT));
    // Going without one takes saying so.
    assert_eq!(Client::builder().no_default_timeout().build().unwrap().timeout(), None);
}

#[tokio::test]
async fn a_silent_server_does_not_hang_the_caller() {
    let hits = Arc::new(AtomicU32::new(0));
    let addr = serve(hits.clone(), |_| None).await;

    let client = Client::builder()
        .timeout(Duration::from_millis(200))
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client
        .get(&format!("http://{addr}/x"))
        .send()
        .await
        .unwrap_err();
    assert!(err.is_timeout(), "{err}");
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
}

#[tokio::test]
async fn a_timeout_is_never_retried() {
    let hits = Arc::new(AtomicU32::new(0));
    let addr = serve(hits.clone(), |_| None).await;

    let client = Client::builder()
        .timeout(Duration::from_millis(150))
        .retry(RetryPolicy::new().max_retries(3))
        .build()
        .unwrap();
    let err = client
        .get(&format!("http://{addr}/x"))
        .send()
        .await
        .unwrap_err();
    assert!(err.is_timeout(), "{err}");
    assert_eq!(hits.load(Ordering::SeqCst), 1, "a timeout was retried");
}

#[tokio::test]
async fn a_refused_connection_is_retried_and_then_given_up_on() {
    // Port 1 refuses immediately on every platform we run on.
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .retry(
            RetryPolicy::new()
                .max_retries(2)
                .base_delay(Duration::from_millis(1)),
        )
        .build()
        .unwrap();
    let err = client.get("http://127.0.0.1:1/x").send().await.unwrap_err();
    assert!(err.is_connect(), "{err}");
}

#[tokio::test]
async fn post_is_not_replayed_but_get_is() {
    let hits = Arc::new(AtomicU32::new(0));
    let addr = serve(hits.clone(), |n| {
        Some(if n == 0 { status_only(503) } else { ok_body("{}") })
    })
    .await;

    let client = Client::builder()
        .retry(
            RetryPolicy::new()
                .base_delay(Duration::from_millis(1))
                .on_status(&[http::StatusCode::SERVICE_UNAVAILABLE]),
        )
        .build()
        .unwrap();

    let res = client.get(&format!("http://{addr}/x")).send().await.unwrap();
    assert_eq!(res.status(), http::StatusCode::OK);
    assert_eq!(hits.load(Ordering::SeqCst), 2);

    hits.store(0, Ordering::SeqCst);
    let res = client
        .post(&format!("http://{addr}/x"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(hits.load(Ordering::SeqCst), 1, "a POST was replayed");
}

#[tokio::test]
async fn the_breaker_stops_calling_a_host_that_is_not_answering() {
    let breaker = Arc::new(CircuitBreaker::new(BreakerConfig {
        failures: 2,
        cooldown: Duration::from_millis(50),
        successes: 1,
    }));
    let client = Client::builder()
        .timeout(Duration::from_millis(200))
        .circuit_breaker(breaker.clone())
        .build()
        .unwrap();

    for _ in 0..2 {
        let _ = client.get("http://127.0.0.1:1/x").send().await;
    }
    assert_eq!(breaker.state("127.0.0.1:1"), CircuitState::Open);

    let err = client.get("http://127.0.0.1:1/x").send().await.unwrap_err();
    assert!(err.is_circuit_open(), "{err}");
    assert_eq!(breaker.refused(), 1);
}

#[tokio::test]
async fn error_for_status_is_opt_in() {
    let hits = Arc::new(AtomicU32::new(0));
    let addr = serve(hits.clone(), |_| Some(status_only(404))).await;

    let client = Client::new().unwrap();
    let res = client.get(&format!("http://{addr}/x")).send().await.unwrap();
    assert_eq!(res.status(), http::StatusCode::NOT_FOUND);
    let err = res.error_for_status().unwrap_err();
    assert_eq!(err.status(), Some(http::StatusCode::NOT_FOUND));
}

#[tokio::test]
async fn the_pool_reuses_one_connection() {
    let hits = Arc::new(AtomicU32::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let connections = hits.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            connections.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                while let Ok(n) = sock.read(&mut buf).await {
                    if n == 0 {
                        return;
                    }
                    let _ = sock.write_all(&ok_body("{}")).await;
                }
            });
        }
    });

    let client = Client::new().unwrap();
    for _ in 0..5 {
        let res = client.get(&format!("http://{addr}/x")).send().await.unwrap();
        // The body has to be read for the connection to go back in the pool.
        let _ = res.bytes().await.unwrap();
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1, "the pool opened a connection per call");
}

#[tokio::test]
async fn a_per_call_deadline_overrides_the_client_s() {
    let hits = Arc::new(AtomicU32::new(0));
    let addr = serve(hits.clone(), |_| None).await;

    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client
        .get(&format!("http://{addr}/x"))
        .timeout(Duration::from_millis(120))
        .send()
        .await
        .unwrap_err();
    assert!(err.is_timeout(), "{err}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn a_streamed_body_is_never_replayed_however_the_policy_reads() {
    let hits = Arc::new(AtomicU32::new(0));
    let addr = serve(hits.clone(), |n| {
        Some(if n == 0 { status_only(503) } else { ok_body("{}") })
    })
    .await;

    let client = Client::builder()
        .retry(
            RetryPolicy::new()
                .on_non_idempotent()
                .base_delay(Duration::from_millis(1))
                .on_status(&[http::StatusCode::SERVICE_UNAVAILABLE]),
        )
        .build()
        .unwrap();

    let res = client
        .put(&format!("http://{addr}/x"))
        .stream(crate::types::Body::from("hello".to_string()))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_streamed_body_can_carry_the_deadline_and_fails_rather_than_hanging() {
    use http_body_util::BodyExt;

    // A server that sends the head and the first chunk, then stops.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf).await;
        let _ = sock
            .write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n")
            .await;
        let _ = sock.flush().await;
        tokio::time::sleep(Duration::from_secs(30)).await;
    });

    let client = Client::builder()
        .timeout(Duration::from_millis(250))
        .build()
        .unwrap();
    let res = client
        .get(&format!("http://{addr}/stream"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), http::StatusCode::OK);

    let started = Instant::now();
    let err = res.into_bounded_body().collect().await.err();
    assert!(err.is_some(), "a stalled stream read as complete");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the stream hung for {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn the_callee_is_told_how_long_the_call_has_left() {
    use std::sync::Mutex;

    let seen: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sink = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let sink = sink.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                *sink.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = sock.write_all(&ok_body("{}")).await;
            });
        }
    });

    let client = Client::builder()
        .timeout(Duration::from_millis(900))
        .propagate_to("127.0.0.1")
        .build()
        .unwrap();
    let _ = client.get(&format!("http://{addr}/x")).send().await.unwrap();

    let head = seen.lock().unwrap().to_lowercase();
    let line = head
        .lines()
        .find(|l| l.starts_with("grpc-timeout:"))
        .unwrap_or_else(|| panic!("no deadline on the wire:\n{head}"));
    let value = line.split_once(':').unwrap().1.trim();
    let left = crate::deadline::parse_timeout(value).unwrap_or_else(|| panic!("{value:?}"));
    assert!(
        left <= Duration::from_millis(900) && left > Duration::from_millis(600),
        "{left:?}"
    );

    // and a caller who set one keeps it
    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let _ = client
        .get(&format!("http://{addr}/x"))
        .header("grpc-timeout", "40m")
        .send()
        .await
        .unwrap();
    assert!(
        seen.lock().unwrap().to_lowercase().contains("grpc-timeout: 40m"),
        "{}",
        seen.lock().unwrap()
    );
}

#[tokio::test]
async fn turning_propagation_off_sends_nothing() {
    use std::sync::Mutex;

    let seen: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sink = seen.clone();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let n = sock.read(&mut buf).await.unwrap_or(0);
        *sink.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).to_string();
        let _ = sock.write_all(&ok_body("{}")).await;
    });

    let client = Client::builder()
        .propagate_to("127.0.0.1")
        .no_deadline_propagation()
        .build()
        .unwrap();
    let _ = client.get(&format!("http://{addr}/x")).send().await.unwrap();
    assert!(!seen.lock().unwrap().to_lowercase().contains("grpc-timeout"));
}

/// Capture the request line and headers of one call, then answer 200.
async fn capture() -> (SocketAddr, tokio::sync::oneshot::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        let mut buf = [0u8; 4096];
        let read = sock.read(&mut buf).await.unwrap_or(0);
        let _ = tx.send(String::from_utf8_lossy(&buf[..read]).into_owned());
        let _ = sock.write_all(&ok_body("{}")).await;
        let _ = sock.flush().await;
    });
    (addr, rx)
}

#[tokio::test]
async fn a_call_with_nothing_in_front_of_it_still_carries_a_trace() {
    let (addr, request) = capture().await;
    let client = Client::builder().propagate_to("127.0.0.1").build().unwrap();
    let _ = client.get(&format!("http://{addr}/x")).send().await.unwrap();

    let request = request.await.unwrap().to_ascii_lowercase();
    let sent = request
        .lines()
        .find_map(|l| l.strip_prefix("traceparent: "))
        .unwrap_or_else(|| panic!("no traceparent in\n{request}"))
        .trim()
        .to_string();
    assert_eq!(sent.len(), 55, "{sent}");

    // and a handler's context is what reaches the next hop unchanged
    let ctx = crate::trace::TraceContext::from_headers(&{
        let mut h = HeaderMap::new();
        h.insert(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                .parse()
                .unwrap(),
        );
        h
    });
    let (addr, request) = capture().await;
    let _ = client
        .get(&format!("http://{addr}/x"))
        .header("traceparent", ctx.traceparent().as_str())
        .send()
        .await
        .unwrap();
    let request = request.await.unwrap().to_ascii_lowercase();
    assert!(
        request.contains(&format!("traceparent: {}", ctx.traceparent())),
        "{request}"
    );
    assert!(!request.contains("00f067aa0ba902b7"), "{request}");
}

#[tokio::test]
async fn a_client_told_not_to_trace_sends_nothing() {
    let (addr, request) = capture().await;
    let client = Client::builder()
        .propagate_to("127.0.0.1")
        .no_trace_propagation()
        .build()
        .unwrap();
    let _ = client.get(&format!("http://{addr}/x")).send().await.unwrap();
    let request = request.await.unwrap().to_ascii_lowercase();
    assert!(!request.contains("traceparent"), "{request}");
}
