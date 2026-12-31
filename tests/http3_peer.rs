//! An HTTP/3 request carries the client's address, over real QUIC.
#![cfg(feature = "http3")]

use std::time::Duration;

use toxi_core::server::Http3Server;
use toxi_core::{PeerAddr, Response, Result, Router};

mod h3_support;
use h3_support::*;

async fn whoami(peer: PeerAddr) -> Result<Response> {
    Ok(Response::text(peer.socket_addr().map(|a| a.to_string()).unwrap_or_default()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http3_gets_the_client_address() {
    if !have_certs() {
        return;
    }
    let addr = free_udp();
    let tls = tls();
    let mut router = Router::new();
    router.get("/", whoami);
    let server = tokio::spawn(async move { Http3Server::new(router).listen_tls(addr, &tls).await });

    let mut answer = None;
    for _ in 0..100 {
        if let Ok(mut conn) = Conn::open(addr).await {
            if let Ok(got) = conn.get("/").await {
                answer = Some((got, conn._endpoint.local_addr().unwrap()));
                conn.close();
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ((status, body), local) = answer.expect("the HTTP/3 listener never answered");
    assert_eq!(status, 200);
    assert_eq!(body, local.to_string());
    server.abort();
}
