//! Tests for the response writer.

use super::*;
use bytes::Bytes;
use futures_util::StreamExt as _;

fn streaming_body(frames: Vec<&'static str>) -> crate::types::Body {
    let items = frames
        .into_iter()
        .map(|f| Ok::<_, hyper::Error>(http_body::Frame::data(Bytes::from_static(f.as_bytes()))))
        .collect::<Vec<_>>();
    crate::types::Body::new(http_body_util::StreamBody::new(
        futures_util::stream::iter(items),
    ))
}


#[tokio::test]
async fn a_streaming_body_is_chunked_not_measured() {
    let mut sink: Vec<u8> = Vec::new();
    let mut out = BytesMut::new();
    let reusable = write_streaming_response(
        &mut sink,
        &mut out,
        StatusCode::OK,
        &HeaderMap::new(),
        streaming_body(vec!["one", "two"]),
        Wire { keep_alive: true, head_only: false, chunked: true, idle: None },
    )
    .await
    .unwrap();

    let text = String::from_utf8(sink).unwrap();
    assert!(reusable, "chunked framing leaves the connection usable");
    assert!(text.contains("transfer-encoding: chunked"), "{text}");
    assert!(!text.contains("content-length"), "{text}");
    assert!(text.contains("3\r\none\r\n"), "{text}");
    assert!(text.contains("3\r\ntwo\r\n"), "{text}");
    assert!(text.ends_with("0\r\n\r\n"), "{text}");
}


/// A sink that reports what reached it so far, so the test can see
/// whether the head went out before the body finished.
#[derive(Clone, Default)]
struct Spy(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl tokio::io::AsyncWrite for Spy {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.0.lock().unwrap().extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}


#[tokio::test]
async fn the_head_goes_out_before_the_body_ends() {
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    // One frame, then a wait that only the test can end.
    let stream = futures_util::stream::once(async move {
        Ok::<_, hyper::Error>(http_body::Frame::data(Bytes::from_static(b"first")))
    })
    .chain(futures_util::stream::once(async move {
        let _ = release_rx.await;
        Ok::<_, hyper::Error>(http_body::Frame::data(Bytes::from_static(b"last")))
    }));
    let body = crate::types::Body::new(http_body_util::StreamBody::new(stream));

    let spy = Spy::default();
    let seen = spy.0.clone();
    let mut writer = spy;
    let task = tokio::spawn(async move {
        let mut out = BytesMut::new();
        write_streaming_response(
            &mut writer,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            body,
            Wire { keep_alive: true, head_only: false, chunked: true, idle: None },
        )
        .await
    });

    // The handler is still waiting. The client should already have the
    // head and the first frame.
    for _ in 0..200 {
        if seen.lock().unwrap().windows(5).any(|w| w == b"first") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let early = String::from_utf8_lossy(&seen.lock().unwrap().clone()).to_string();
    assert!(
        early.starts_with("HTTP/1.1 200 OK"),
        "no head before the body finished: {early:?}"
    );
    assert!(early.contains("first"), "no first frame yet: {early:?}");
    assert!(!early.contains("last"), "the body is not finished: {early:?}");

    release_tx.send(()).unwrap();
    task.await.unwrap().unwrap();
    let full = String::from_utf8_lossy(&seen.lock().unwrap().clone()).to_string();
    assert!(full.ends_with("0\r\n\r\n"), "{full}");
}


#[tokio::test]
async fn a_stream_that_breaks_does_not_look_finished() {
    let (tx, body) = crate::types::Body::channel();
    tokio::spawn(async move {
        tx.send(Bytes::from_static(b"half")).await.unwrap();
        tx.abort(crate::types::BodyError::new("the export cursor died"))
            .await;
    });
    let mut sink: Vec<u8> = Vec::new();
    let mut out = BytesMut::new();
    let reusable = write_streaming_response(
        &mut sink,
        &mut out,
        StatusCode::OK,
        &HeaderMap::new(),
        body,
        Wire { keep_alive: true, head_only: false, chunked: true, idle: None },
    )
    .await
    .unwrap();
    let text = String::from_utf8(sink).unwrap();
    assert!(text.contains("4\r\nhalf\r\n"), "{text}");
    // The terminator is what says "complete". Withholding it, and the
    // connection, is the only way HTTP/1.1 has of saying "short".
    assert!(!text.contains("0\r\n\r\n"), "terminator was sent: {text}");
    assert!(!reusable, "connection offered for reuse after a failed body");
}


#[tokio::test]
async fn a_stream_that_ends_cleanly_gets_its_terminator() {
    let (tx, body) = crate::types::Body::channel();
    tokio::spawn(async move {
        tx.send(Bytes::from_static(b"half")).await.unwrap();
    });
    let mut sink: Vec<u8> = Vec::new();
    let mut out = BytesMut::new();
    let reusable = write_streaming_response(
        &mut sink,
        &mut out,
        StatusCode::OK,
        &HeaderMap::new(),
        body,
        Wire { keep_alive: true, head_only: false, chunked: true, idle: None },
    )
    .await
    .unwrap();
    let text = String::from_utf8(sink).unwrap();
    assert!(text.ends_with("0\r\n\r\n"), "no terminator: {text}");
    assert!(reusable);
}


/// A socket that accepts the head and then never takes another byte,
/// which is what a client that stopped reading looks like once its
/// window closes.
struct Deaf {
    taken: usize,
}


impl tokio::io::AsyncWrite for Deaf {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.taken == 0 {
            self.taken += buf.len();
            return std::task::Poll::Ready(Ok(buf.len()));
        }
        std::task::Poll::Pending
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}


#[tokio::test(start_paused = true)]
async fn a_client_that_stops_reading_is_let_go() {
    let (tx, body) = crate::types::Body::channel();
    tokio::spawn(async move {
        for _ in 0..8 {
            if tx.send(Bytes::from_static(b"chunk")).await.is_err() {
                return;
            }
        }
    });
    let mut deaf = Deaf { taken: 0 };
    let mut out = BytesMut::new();
    let outcome = write_streaming_response(
        &mut deaf,
        &mut out,
        StatusCode::OK,
        &HeaderMap::new(),
        body,
        Wire {
            keep_alive: true,
            head_only: false,
            chunked: true,
            idle: Some(Duration::from_secs(5)),
        },
    )
    .await;
    let err = outcome.expect_err("a write that never completes should not return Ok");
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
}


#[tokio::test(start_paused = true)]
async fn without_the_timeout_a_deaf_client_is_held_forever() {
    let (tx, body) = crate::types::Body::channel();
    tokio::spawn(async move {
        for _ in 0..8 {
            if tx.send(Bytes::from_static(b"chunk")).await.is_err() {
                return;
            }
        }
    });
    let mut deaf = Deaf { taken: 0 };
    let mut out = BytesMut::new();
    let held = tokio::time::timeout(
        Duration::from_secs(3600),
        write_streaming_response(
            &mut deaf,
            &mut out,
            StatusCode::OK,
            &HeaderMap::new(),
            body,
            Wire {
                keep_alive: true,
                head_only: false,
                chunked: true,
                idle: None,
            },
        ),
    )
    .await;
    assert!(held.is_err(), "unset means never, and it returned instead");
}


#[tokio::test]
async fn an_http_1_0_peer_gets_the_bytes_raw_and_a_close() {
    let mut sink: Vec<u8> = Vec::new();
    let mut out = BytesMut::new();
    let reusable = write_streaming_response(
        &mut sink,
        &mut out,
        StatusCode::OK,
        &HeaderMap::new(),
        streaming_body(vec!["one", "two"]),
        Wire { keep_alive: true, head_only: false, chunked: false, idle: None },
    )
    .await
    .unwrap();
    let text = String::from_utf8(sink).unwrap();
    assert!(!reusable, "nothing delimits the body but the close");
    assert!(text.contains("connection: close"), "{text}");
    assert!(!text.contains("transfer-encoding"), "{text}");
    assert!(text.ends_with("onetwo"), "{text}");
}


#[tokio::test]
async fn a_head_request_streams_no_body() {
    let mut sink: Vec<u8> = Vec::new();
    let mut out = BytesMut::new();
    write_streaming_response(
        &mut sink,
        &mut out,
        StatusCode::OK,
        &HeaderMap::new(),
        streaming_body(vec!["one"]),
        Wire { keep_alive: true, head_only: true, chunked: true, idle: None },
    )
    .await
    .unwrap();
    let text = String::from_utf8(sink).unwrap();
    assert!(!text.contains("one"), "{text}");
    assert!(!text.contains("transfer-encoding"), "{text}");
}


#[test]
fn numbers_render_without_allocating() {
    let mut b = itoa_buf();
    assert_eq!(write_usize(&mut b, 0), b"0");
    assert_eq!(write_usize(&mut b, 7), b"7");
    assert_eq!(write_usize(&mut b, 1234567), b"1234567");
}


#[tokio::test]
async fn a_response_without_a_body_does_not_get_one() {
    let mut out = BytesMut::new();
    let mut sink: Vec<u8> = Vec::new();
    write_response(
        &mut sink,
        &mut out,
        StatusCode::NO_CONTENT,
        &HeaderMap::new(),
        b"ignored",
        Wire { keep_alive: true, head_only: false, chunked: false, idle: None },
    )
    .await
    .unwrap();
    let text = String::from_utf8(sink).unwrap();
    assert!(text.starts_with("HTTP/1.1 204 No Content\r\n"), "{text}");
    assert!(!text.contains("ignored"));
    assert!(!text.contains("content-length"));
}


#[tokio::test]
async fn a_head_request_gets_the_length_but_no_body() {
    let mut out = BytesMut::new();
    let mut sink: Vec<u8> = Vec::new();
    write_response(
        &mut sink,
        &mut out,
        StatusCode::OK,
        &HeaderMap::new(),
        b"hello",
        Wire { keep_alive: true, head_only: true, chunked: false, idle: None },
    )
    .await
    .unwrap();
    let text = String::from_utf8(sink).unwrap();
    assert!(text.contains("content-length: 5"), "{text}");
    assert!(!text.ends_with("hello"), "{text}");
}


#[tokio::test]
async fn a_handlers_framing_headers_are_not_trusted() {
    let mut headers = HeaderMap::new();
    headers.insert(http::header::TRANSFER_ENCODING, "chunked".parse().unwrap());
    headers.insert(http::header::CONNECTION, "keep-alive".parse().unwrap());
    let mut out = BytesMut::new();
    let mut sink: Vec<u8> = Vec::new();
    write_response(&mut sink, &mut out, StatusCode::OK, &headers, b"hi", Wire { keep_alive: false, head_only: false, chunked: false, idle: None })
        .await
        .unwrap();
    let text = String::from_utf8(sink).unwrap().to_lowercase();
    assert!(!text.contains("transfer-encoding"), "{text}");
    assert_eq!(text.matches("connection:").count(), 1, "{text}");
    assert!(text.contains("connection: close"), "{text}");
}


/// A handler that states a length its body does not match would leave the
/// next response on the connection starting mid-body.
#[tokio::test]
async fn a_handlers_content_length_does_not_frame_the_response() {
    let mut headers = HeaderMap::new();
    headers.insert(http::header::CONTENT_LENGTH, "100".parse().unwrap());
    let mut out = BytesMut::new();
    let mut sink: Vec<u8> = Vec::new();
    write_response(&mut sink, &mut out, StatusCode::OK, &headers, b"hi", Wire { keep_alive: true, head_only: false, chunked: false, idle: None })
        .await
        .unwrap();
    let text = String::from_utf8(sink).unwrap().to_lowercase();
    assert_eq!(text.matches("content-length:").count(), 1, "{text}");
    assert!(text.contains("content-length: 2"), "{text}");
}
