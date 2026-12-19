//! Partial writes. `write_all` copes with short writes; a hand-rolled write
//! loop may not. A reader with a tiny window forces the short writes.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};

use super::common::{pattern, serve};

/// A connection with a deliberately small receive window.
async fn narrow(addr: SocketAddr, recv: u32) -> TcpStream {
    let socket = TcpSocket::new_v4().unwrap();
    // Not every kernel honours the exact value, and that is fine: any small
    // window produces the short writes this is after.
    let _ = socket.set_recv_buffer_size(recv);
    let stream = socket.connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    stream
}

/// Read `want` bytes of body after the head, a sip at a time.
async fn sip(stream: &mut TcpStream, want: usize, sip_size: usize, pause: Duration) -> Vec<u8> {
    let mut all = Vec::with_capacity(want + 512);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(end) = super::common::find(&all, b"\r\n\r\n") {
            if all.len() >= end + 4 + want {
                return all[end + 4..end + 4 + want].to_vec();
            }
        }
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!left.is_zero(), "slow reader never got the whole body");
        let mut chunk = vec![0u8; sip_size];
        match tokio::time::timeout(left, stream.read(&mut chunk)).await {
            Err(_) => panic!("slow reader timed out with {} bytes", all.len()),
            Ok(Ok(0)) => panic!("server closed with {} bytes delivered", all.len()),
            Ok(Ok(n)) => all.extend_from_slice(&chunk[..n]),
            Ok(Err(e)) => panic!("slow reader io error: {e}"),
        }
        if !pause.is_zero() {
            tokio::time::sleep(pause).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_reader_still_gets_every_byte() {
    let addr = serve().await;
    let mut stream = narrow(addr, 2048).await;
    stream
        .write_all(b"GET /blob?id=5&size=1048576 HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    let body = sip(&mut stream, 1024 * 1024, 4096, Duration::from_millis(1)).await;
    assert_eq!(body.len(), 1024 * 1024);
    assert_eq!(
        String::from_utf8_lossy(&body),
        pattern(5, 1024 * 1024),
        "the body was corrupted on the way through a narrow window"
    );
}

/// One byte at a time for the first stretch, which is the harshest short
/// write pattern a kernel will hand a writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_byte_at_a_time_reader_still_gets_every_byte() {
    let addr = serve().await;
    let mut stream = narrow(addr, 1024).await;
    stream
        .write_all(b"GET /blob?id=6&size=131072 HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();

    // Crawl through the first 4 KiB, then take the rest normally.
    let mut all = Vec::new();
    while all.len() < 4096 {
        let mut one = [0u8; 1];
        match tokio::time::timeout(Duration::from_secs(10), stream.read(&mut one)).await {
            Ok(Ok(1)) => all.push(one[0]),
            Ok(Ok(_)) => panic!("server closed early"),
            Ok(Err(e)) => panic!("io: {e}"),
            Err(_) => panic!("stalled after {} bytes", all.len()),
        }
    }
    // The head is already in `all`, so the rest of the body is read
    // straight off the socket. Handing this to sip() would have it hunt for
    // a head terminator that has been consumed and block until its deadline.
    let end = super::common::find(&all, b"\r\n\r\n").expect("head");
    let mut body = all[end + 4..].to_vec();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while body.len() < 131_072 {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!left.is_zero(), "stalled with {} body bytes", body.len());
        let mut chunk = vec![0u8; 8192];
        match tokio::time::timeout(left, stream.read(&mut chunk)).await {
            Ok(Ok(0)) => panic!("server closed with {} body bytes", body.len()),
            Ok(Ok(n)) => body.extend_from_slice(&chunk[..n]),
            Ok(Err(e)) => panic!("io: {e}"),
            Err(_) => panic!("stalled with {} body bytes", body.len()),
        }
    }
    assert_eq!(body.len(), 131_072);
    assert_eq!(String::from_utf8_lossy(&body), pattern(6, 131_072));
}

/// Pipelined large responses into a narrow window. Ordering and framing
/// have to survive every short write boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipelined_responses_survive_a_narrow_window() {
    let addr = serve().await;
    let mut stream = narrow(addr, 2048).await;
    let mut request = String::new();
    for id in 0..6u32 {
        request.push_str(&format!(
            "GET /blob?id={id}&size=262144 HTTP/1.1\r\nHost: x\r\n\r\n"
        ));
    }
    stream.write_all(request.as_bytes()).await.unwrap();

    let want: usize = 6 * (262_144);
    let mut all = Vec::with_capacity(want + 4096);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while count_responses(&all) < 6 {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!left.is_zero(), "only got {} bytes", all.len());
        let mut chunk = vec![0u8; 3000];
        match tokio::time::timeout(left, stream.read(&mut chunk)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => all.extend_from_slice(&chunk[..n]),
            Ok(Err(e)) => panic!("io: {e}"),
            Err(_) => panic!("stalled with {} bytes", all.len()),
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    // Walk the stream response by response and check each body.
    let mut cursor = 0usize;
    for id in 0..6u32 {
        let end = super::common::find(&all[cursor..], b"\r\n\r\n").expect("head") + cursor;
        let body_start = end + 4;
        let body = &all[body_start..body_start + 262_144];
        assert_eq!(
            String::from_utf8_lossy(body),
            pattern(id, 262_144),
            "response {id} corrupted or out of order under a narrow window"
        );
        cursor = body_start + 262_144;
    }
    assert_eq!(cursor, all.len(), "extra bytes after the last response");
}

fn count_responses(buf: &[u8]) -> usize {
    let mut cursor = 0usize;
    let mut found = 0usize;
    while let Some(rel) = super::common::find(&buf[cursor..], b"\r\n\r\n") {
        let head = String::from_utf8_lossy(&buf[cursor..cursor + rel]).to_string();
        let length: usize = head
            .split("\r\n")
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().ok())
                    .flatten()
            })
            .unwrap_or(0);
        let next = cursor + rel + 4 + length;
        if next > buf.len() {
            break;
        }
        cursor = next;
        found += 1;
    }
    found
}

/// A reader that stops entirely part way through, then resumes. The server
/// must park on the write and pick up where it left off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_that_stalls_and_resumes_gets_a_whole_body() {
    let addr = serve().await;
    let mut stream = narrow(addr, 2048).await;
    stream
        .write_all(b"GET /blob?id=7&size=2097152 HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();

    let mut all = Vec::new();
    let mut chunk = vec![0u8; 8192];
    while all.len() < 64 * 1024 {
        let n = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut chunk))
            .await
            .expect("stalled")
            .expect("io");
        assert!(n > 0, "server closed early");
        all.extend_from_slice(&chunk[..n]);
    }
    // Go quiet for a while, well past any sensible flush interval.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let end = super::common::find(&all, b"\r\n\r\n").expect("head");
    while all.len() < end + 4 + 2 * 1024 * 1024 {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!left.is_zero(), "resumed reader never finished");
        let n = tokio::time::timeout(left, stream.read(&mut chunk))
            .await
            .expect("stalled after resuming")
            .expect("io");
        assert!(n > 0, "server closed early after the stall");
        all.extend_from_slice(&chunk[..n]);
    }
    let body = &all[end + 4..end + 4 + 2 * 1024 * 1024];
    assert_eq!(String::from_utf8_lossy(body), pattern(7, 2 * 1024 * 1024));
}
