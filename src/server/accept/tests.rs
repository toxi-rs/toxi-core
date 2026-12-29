use super::*;
use std::sync::atomic::Ordering;
use tokio::net::TcpStream;

#[test]
fn workers_default_to_one_per_core_where_reuseport_exists() {
    let n = default_workers();
    assert!(n >= 1);
    if cfg!(all(unix, not(target_os = "solaris"), not(target_os = "illumos"))) {
        assert_eq!(n, std::thread::available_parallelism().map(|p| p.get()).unwrap_or(1));
    } else {
        assert_eq!(n, 1);
    }
}

#[tokio::test]
async fn several_listeners_can_share_one_address() {
    // the whole per-core design rests on this
    let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let first = bind(addr, true).expect("first listener");
    let shared = first.local_addr().expect("addr");
    let second = bind(shared, true).expect("second listener on the same address");
    assert_eq!(second.local_addr().unwrap().port(), shared.port());
}

#[tokio::test]
async fn without_reuseport_a_second_bind_is_refused() {
    let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let first = bind(addr, false).expect("first listener");
    let shared = first.local_addr().expect("addr");
    assert!(bind(shared, false).is_err(), "SO_REUSEADDR alone must not share a live socket");
}

mod shutdown_tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A handler that takes `delay` to answer and records that it did.
    #[derive(Clone)]
    struct Slow {
        delay: Duration,
        answered: Arc<AtomicBool>,
    }

    impl Service<ToxiRequest> for Slow {
        type Response = ToxiResponse;
        type Error = Error;
        type Future = std::pin::Pin<
            Box<dyn std::future::Future<Output = std::result::Result<ToxiResponse, Error>> + Send>,
        >;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: ToxiRequest) -> Self::Future {
            let delay = self.delay;
            let answered = self.answered.clone();
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                answered.store(true, Ordering::SeqCst);
                Ok(ToxiResponse::text("done"))
            })
        }
    }

    fn serving(service: Slow) -> Serving<Slow> {
        Serving {
            service,
            cors: None,
            resolved_cors: None,
            http_version: HttpVersion::Http1,
            max_body_size: 1024 * 1024,
            body_idle: Duration::from_secs(5),
            write_idle: None,
            head_timeout: Duration::from_secs(75),
            permits: None,
        }
    }

    /// The whole point of a graceful shutdown: the request that was already
    /// running gets its answer. A fixed sleep returns while it is still
    /// going and the client sees a broken pipe.
    #[tokio::test]
    async fn an_in_flight_request_is_waited_for() {
        let answered = Arc::new(AtomicBool::new(false));
        let listener = bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = watch::channel(false);
        let loop_handle = tokio::spawn(accept_loop(
            listener,
            serving(Slow {
                // longer than any fixed wait would be
                delay: Duration::from_millis(3500),
                answered: answered.clone(),
            }),
            rx,
            Duration::from_secs(20),
            Duration::ZERO,
            false,
        ));

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(150)).await;
        tx.send(true).unwrap();

        loop_handle.await.unwrap().unwrap();
        assert!(
            answered.load(Ordering::SeqCst),
            "the accept loop stopped while a request was still running"
        );

        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();
        let text = String::from_utf8_lossy(&response);
        assert!(text.starts_with("HTTP/1.1 200"), "response was: {text:?}");
        assert!(text.ends_with("done"), "truncated response: {text:?}");
    }

    /// Draining is bounded. A handler that never finishes must not hold the
    /// process open for ever.
    #[tokio::test]
    async fn the_drain_gives_up_at_the_deadline() {
        let listener = bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = watch::channel(false);
        let loop_handle = tokio::spawn(accept_loop(
            listener,
            serving(Slow {
                delay: Duration::from_secs(60),
                answered: Arc::new(AtomicBool::new(false)),
            }),
            rx,
            Duration::from_millis(300),
            Duration::ZERO,
            false,
        ));

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /stuck HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = std::time::Instant::now();
        tx.send(true).unwrap();
        loop_handle.await.unwrap().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the deadline was not honoured: waited {:?}",
            started.elapsed()
        );
    }

    /// An idle keep-alive connection has nothing to finish, so it must not
    /// hold the drain open until the deadline.
    #[tokio::test]
    async fn an_idle_connection_does_not_hold_the_drain() {
        let listener = bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = watch::channel(false);
        let loop_handle = tokio::spawn(accept_loop(
            listener,
            serving(Slow {
                delay: Duration::from_millis(1),
                answered: Arc::new(AtomicBool::new(false)),
            }),
            rx,
            Duration::from_secs(20),
            Duration::ZERO,
            false,
        ));

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /quick HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut head = [0u8; 12];
        client.read_exact(&mut head).await.unwrap();

        // Connection stays open and goes quiet, as a browser's would.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = std::time::Instant::now();
        tx.send(true).unwrap();
        loop_handle.await.unwrap().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "an idle connection held the drain for {:?}",
            started.elapsed()
        );
    }

    /// A rolling restart signals the process before the load balancer has
    /// finished routing away from it. Closing the listener at the signal
    /// turns that window into refused connections, which is a 502 for
    /// somebody. With a delay the socket stays open long enough to be taken
    /// out of rotation cleanly.
    #[tokio::test]
    async fn a_drain_delay_keeps_accepting_after_the_signal() {
        let listener = bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = watch::channel(false);
        let loop_handle = tokio::spawn(accept_loop(
            listener,
            serving(Slow {
                delay: Duration::from_millis(1),
                answered: Arc::new(AtomicBool::new(false)),
            }),
            rx,
            Duration::from_secs(20),
            Duration::from_millis(800),
            false,
        ));

        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(true).unwrap();

        // Well after the signal, and well before the delay is up: a health
        // check arriving here has to be answered, not refused.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut late = TcpStream::connect(addr)
            .await
            .expect("connection refused during the drain delay");
        late.write_all(b"GET /readyz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut answer = Vec::new();
        late.read_to_end(&mut answer).await.unwrap();
        let text = String::from_utf8_lossy(&answer);
        assert!(
            text.starts_with("HTTP/1.1 200"),
            "a request accepted during the drain delay was not served: {text:?}"
        );

        loop_handle.await.unwrap().unwrap();

        // Once the delay is spent the listener is gone for good.
        assert!(
            TcpStream::connect(addr).await.is_err(),
            "the listener outlived the drain delay"
        );
    }
}
