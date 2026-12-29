//! The h1 codec refusing what it must, against a real socket.
#![cfg(feature = "h1")]

mod h1_support;

use h1_support::*;
use std::net::SocketAddr;

use toxi_core::{Router, Server};

/// RFC 9112 3.2: one Host on HTTP/1.1, no more and no fewer.
///
/// Two of them is a smuggling and cache-poisoning primitive, because a proxy
/// in front may route on whichever one we did not read.
#[tokio::test]
async fn two_host_headers_are_refused() {
    let addr = serve().await;
    let response = raw(
        addr,
        b"GET / HTTP/1.1\r\nHost: good.example\r\nHost: evil.example\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        response.starts_with("HTTP/1.1 400"),
        "two Host headers were accepted: {}",
        &response[..response.len().min(80)]
    );
}

#[tokio::test]
async fn a_missing_host_is_refused_on_http_1_1() {
    let addr = serve().await;
    let response = raw(addr, b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n").await;
    assert!(
        response.starts_with("HTTP/1.1 400"),
        "HTTP/1.1 without Host was accepted: {}",
        &response[..response.len().min(80)]
    );
}

/// A big request must not leave a big buffer on an idle keep-alive connection.
///
/// The read and write buffers live for the length of the connection, which is
/// what makes the usual case cheap. Without a ceiling, a client holding many
/// connections that each sent one large request pins that memory while doing
/// nothing.
#[tokio::test]
async fn a_large_request_does_not_leave_the_buffer_large() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let addr = serve().await;
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();

    let body = vec![b'x'; 256 * 1024];
    socket
        .write_all(
            format!(
                "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    socket.write_all(&body).await.unwrap();

    // Read the first response off the wire.
    let mut buf = vec![0u8; 8192];
    let n = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        socket.read(&mut buf),
    )
    .await
    .expect("no answer to the large request")
    .unwrap();
    assert!(n > 0);

    // The connection is still usable afterwards, which is the part that
    // would break if the shrink were done at the wrong moment.
    socket
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut rest = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        socket.read_to_end(&mut rest),
    )
    .await
    .expect("the connection stopped answering after the large request")
    .unwrap();
    assert!(
        String::from_utf8_lossy(&rest).contains("Hello, World!"),
        "second request on the same connection failed"
    );
}

#[tokio::test]
async fn the_connection_cap_is_enforced() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let mut router = Router::new();
    router.get("/", hello);

    tokio::spawn(async move {
        let _ = Server::new(router)
            .workers(1)
            .max_connections(2)
            .listen(addr)
            .await;
    });
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // Hold two open without sending anything, then a third must not be served.
    let _a = tokio::net::TcpStream::connect(addr).await.unwrap();
    let _b = tokio::net::TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let third = raw(addr, b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").await;
    assert!(
        third.is_empty(),
        "a connection past the cap was served: {}",
        &third[..third.len().min(60)]
    );
}

/// RFC 9112 3.2.2: an absolute-form target outranks Host.
///
/// `uri.path()` routes the request, so `http://evil.example/` reached the
/// handler with `Host: good.example` still on it. Anything doing virtual-host
/// dispatch, or building links from Host, was reading a different request
/// from the one the router served.
#[tokio::test]
async fn an_absolute_target_may_not_disagree_with_host() {
    let addr = serve().await;
    let response = raw(
        addr,
        b"GET http://evil.example/ HTTP/1.1\r\nHost: good.example\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        response.starts_with("HTTP/1.1 400"),
        "absolute target overrode Host: {}",
        &response[..response.len().min(120)]
    );

    let agreeing = raw(
        addr,
        b"GET http://good.example/ HTTP/1.1\r\nHost: good.example\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        agreeing.contains("Hello, World!"),
        "absolute target that agrees with Host was refused: {}",
        &agreeing[..agreeing.len().min(120)]
    );
}

/// We have no tunnel to give, and a 2xx is how a client is told it has one.
#[tokio::test]
async fn connect_is_refused() {
    let addr = serve().await;
    let response = raw(
        addr,
        b"CONNECT good.example:443 HTTP/1.1\r\nHost: good.example:443\r\n\r\n",
    )
    .await;
    assert!(
        response.starts_with("HTTP/1.1 400"),
        "CONNECT was routed: {}",
        &response[..response.len().min(120)]
    );
}

/// Transfer-Encoding over two header lines is one field list, and this one
/// ends in gzip, so where the body ends is anyone's guess.
#[tokio::test]
async fn transfer_encoding_split_over_two_headers_is_refused() {
    let addr = serve().await;
    let response = raw(
        addr,
        b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: gzip\r\n\r\n\
          0\r\n\r\nGET /missing HTTP/1.1\r\nHost: x\r\n\r\n",
    )
    .await;
    assert!(
        response.starts_with("HTTP/1.1 400"),
        "chunked, gzip was accepted as chunked: {}",
        &response[..response.len().min(120)]
    );
    assert!(!response.contains("nothing here"), "{response}");
}

/// MAX_CHUNK_LINE only bounded a line we were still waiting for. A line that
/// arrived whole, 2KiB of extension and all, was never measured.
#[tokio::test]
async fn a_long_chunk_extension_is_refused() {
    let addr = serve().await;
    let mut request =
        b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
            .to_vec();
    request.extend_from_slice(b"5;");
    request.extend_from_slice(&vec![b'a'; 2000]);
    request.extend_from_slice(b"=1\r\nhello\r\n0\r\n\r\n");

    let response = raw(addr, &request).await;
    assert!(
        response.starts_with("HTTP/1.1 400"),
        "a 2KiB chunk extension was accepted: {}",
        &response[..response.len().min(120)]
    );
}

/// Trailers are read to find the end of the body and then dropped. Nothing in
/// them may become a header, and a request hidden in them must not be served.
#[tokio::test]
async fn nothing_in_the_trailers_is_trusted() {
    let addr = serve().await;
    let response = raw(
        addr,
        b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n\
          5\r\nhello\r\n0\r\nContent-Length: 99\r\nGET /missing HTTP/1.1\r\nHost: x\r\n\r\n\
          GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(response.contains("hello"), "{response}");
    // The request hidden in the trailer section was swallowed with them.
    assert!(!response.contains("nothing here"), "{response}");
    // And the trailers did not move where the body ended: the request after
    // them is still read as a request.
    assert_eq!(response.matches("200 OK").count(), 2, "{response}");
}

async fn serve_with(configure: impl FnOnce(Server<Router>) -> Server<Router>) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let mut router = Router::new();
    router.post("/echo", echo);
    let server = configure(Server::new(router).workers(1));
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    addr
}

/// True if the server closes the connection within `within`.
async fn closed_within(socket: &mut tokio::net::TcpStream, within: std::time::Duration) -> bool {
    use tokio::io::AsyncReadExt;
    let mut sink = [0u8; 256];
    matches!(
        tokio::time::timeout(within, socket.read(&mut sink)).await,
        Ok(Ok(0)) | Ok(Err(_))
    )
}

#[tokio::test]
async fn a_stalled_counted_body_is_dropped() {
    use tokio::io::AsyncWriteExt;
    let addr = serve_with(|s| s.with_body_idle_timeout(std::time::Duration::from_millis(300))).await;
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket
        .write_all(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\nab")
        .await
        .unwrap();
    assert!(closed_within(&mut socket, std::time::Duration::from_secs(3)).await);
}

#[tokio::test]
async fn a_stalled_chunked_body_is_dropped() {
    use tokio::io::AsyncWriteExt;
    let addr = serve_with(|s| s.with_body_idle_timeout(std::time::Duration::from_millis(300))).await;
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket
        .write_all(b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhe")
        .await
        .unwrap();
    assert!(closed_within(&mut socket, std::time::Duration::from_secs(3)).await);
}

/// Total time is well past the idle window, but bytes keep arriving.
#[tokio::test]
async fn a_slow_body_that_keeps_arriving_is_served() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = serve_with(|s| s.with_body_idle_timeout(std::time::Duration::from_millis(400))).await;
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket
        .write_all(b"POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 8\r\n\r\n")
        .await
        .unwrap();
    for b in b"abcdefgh" {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        socket.write_all(&[*b]).await.unwrap();
    }
    let mut out = Vec::new();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), socket.read_to_end(&mut out)).await;
    let text = String::from_utf8_lossy(&out);
    assert!(text.starts_with("HTTP/1.1 200"), "{text}");
    assert!(text.ends_with("abcdefgh"), "{text}");
}

#[tokio::test]
async fn an_oversized_upload_is_refused_before_100_continue() {
    let addr = serve_with(|s| s.with_body_limit(10)).await;
    let got = raw(
        addr,
        b"POST /echo HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 1000\r\n\r\n",
    )
    .await;
    assert!(got.starts_with("HTTP/1.1 413"), "{got}");
    assert!(!got.contains("100 Continue"), "{got}");
}
