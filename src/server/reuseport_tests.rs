//! SO_REUSEPORT behaviour of the accept loop.

use super::*;

#[derive(Clone)]
struct Hello;

impl Service<ToxiRequest> for Hello {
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
        Box::pin(async move { Ok(ToxiResponse::text("hi")) })
    }
}

fn a_free_port() -> SocketAddr {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    probe.local_addr().unwrap()
}

/// A single-vCPU host gets `workers(1)` without asking for it, and that
/// is the configuration a rolling restart has to survive. If the live
/// listener does not carry SO_REUSEPORT, the replacement cannot bind.
#[tokio::test]
async fn one_worker_still_shares_the_port() {
    if !accept::reuseport_supported() {
        return;
    }
    let addr = a_free_port();
    let server = tokio::spawn(async move {
        let _ = Server::new(Hello).workers(1).listen(addr).await;
    });

    // Wait for it to be answering before testing the bind.
    let mut up = false;
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            up = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(up, "the server never came up on {addr}");

    let replacement = accept::bind(addr, true);
    server.abort();
    assert!(
        replacement.is_ok(),
        "a replacement process cannot bind {addr} while workers(1) holds it: {:?}",
        replacement.err()
    );
}

/// The opt-out has to actually opt out, or the loud-failure case is
/// gone for the people who want it.
#[tokio::test]
async fn reuse_port_off_keeps_the_bind_exclusive() {
    let addr = a_free_port();
    let server = tokio::spawn(async move {
        let _ = Server::new(Hello)
            .workers(1)
            .reuse_port(false)
            .listen(addr)
            .await;
    });

    let mut up = false;
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            up = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(up, "the server never came up on {addr}");

    let second = accept::bind(addr, true);
    server.abort();
    assert!(second.is_err(), "reuse_port(false) still shared {addr}");
}

#[test]
fn sharing_the_port_is_the_default() {
    assert!(Server::new(Hello).reuse_port);
    assert_eq!(Server::new(Hello).shutdown_grace, DEFAULT_SHUTDOWN_GRACE);
}
