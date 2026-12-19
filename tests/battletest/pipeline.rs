//! Pipelining: exactly N responses, in order, each framed by its own
//! content-length, with no bytes left over. Batching turns every one of
//! these into a question.

use std::time::Duration;

use super::common::{pattern, serve, Conn};

const WAIT: Duration = Duration::from_secs(15);

fn get(id: u32, size: usize) -> String {
    format!("GET /blob?id={id}&size={size} HTTP/1.1\r\nHost: x\r\n\r\n")
}

async fn pipeline(count: u32, size: usize) {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let mut request = String::new();
    for id in 0..count {
        request.push_str(&get(id, size));
    }
    conn.send(request.as_bytes()).await;

    for id in 0..count {
        let got = conn
            .read_one(WAIT)
            .await
            .unwrap_or_else(|e| panic!("response {id} of {count} (size {size}) never arrived: {e}"));
        assert_eq!(got.status, 200, "response {id}");
        assert_eq!(
            got.content_length(),
            Some(size),
            "response {id} framed wrong: {:?}",
            got.head
        );
        assert_eq!(got.body.len(), size, "response {id} body length");
        assert_eq!(
            got.body_text(),
            pattern(id, size),
            "response {id} is out of order or corrupted"
        );
    }
    assert!(
        conn.buf.is_empty(),
        "{} bytes left on the wire after {count} responses: {:?}",
        conn.buf.len(),
        String::from_utf8_lossy(&conn.buf[..conn.buf.len().min(200)])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_small_pipelined_requests() {
    pipeline(2, 24).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eight_small_pipelined_requests() {
    pipeline(8, 24).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sixty_four_small_pipelined_requests() {
    pipeline(64, 24).await;
}

/// Bodies just under, around and well over an 8 KiB connection buffer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipelined_requests_around_the_buffer_size() {
    pipeline(6, 4 * 1024).await;
    pipeline(6, 8 * 1024).await;
    pipeline(6, 9 * 1024).await;
}

/// Past any plausible flush cap, several times over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipelined_requests_above_any_flush_cap() {
    pipeline(8, 128 * 1024).await;
}

/// Sizes that change from one response to the next, which is where an
/// off-by-one in a shared buffer shows up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipelined_requests_of_mixed_sizes() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let sizes = [1usize, 0, 7, 70_000, 3, 16_384, 2, 1, 65_535, 5];
    let mut request = String::new();
    for (id, size) in sizes.iter().enumerate() {
        request.push_str(&get(id as u32, *size));
    }
    conn.send(request.as_bytes()).await;

    for (id, size) in sizes.iter().enumerate() {
        let got = conn
            .read_one(WAIT)
            .await
            .unwrap_or_else(|e| panic!("response {id} (size {size}) never arrived: {e}"));
        assert_eq!(got.content_length(), Some(*size), "response {id}");
        assert_eq!(got.body_text(), pattern(id as u32, *size), "response {id}");
    }
    assert!(conn.buf.is_empty(), "trailing bytes after the pipeline");
}

/// HEAD has a content-length that does not describe bytes on the wire. If a
/// batched writer gets this wrong, everything after it is read as body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_head_in_the_middle_of_a_pipeline_does_not_shift_the_framing() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let request = format!(
        "{}HEAD /blob?id=1&size=500 HTTP/1.1\r\nHost: x\r\n\r\n{}",
        get(0, 30),
        get(2, 30)
    );
    conn.send(request.as_bytes()).await;

    let first = conn.read_one(WAIT).await.expect("first response");
    assert_eq!(first.body_text(), pattern(0, 30));

    let head = conn.read_response(WAIT, true).await.expect("HEAD response");
    assert_eq!(head.status, 200);
    assert_eq!(head.content_length(), Some(500));
    assert!(head.body.is_empty());

    let third = conn.read_one(WAIT).await.expect("third response");
    assert_eq!(
        third.body_text(),
        pattern(2, 30),
        "the HEAD response leaked a body into the next one"
    );
    assert!(conn.buf.is_empty(), "trailing bytes after the pipeline");
}

/// 204 carries no content-length at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_204_in_the_middle_of_a_pipeline_does_not_shift_the_framing() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let request = format!(
        "{}GET /nocontent HTTP/1.1\r\nHost: x\r\n\r\n{}",
        get(0, 30),
        get(2, 30)
    );
    conn.send(request.as_bytes()).await;

    assert_eq!(conn.read_one(WAIT).await.expect("first").body_text(), pattern(0, 30));
    let empty = conn.read_one(WAIT).await.expect("204");
    assert_eq!(empty.status, 204);
    assert_eq!(empty.header("content-length"), None);
    assert_eq!(conn.read_one(WAIT).await.expect("third").body_text(), pattern(2, 30));
    assert!(conn.buf.is_empty());
}

/// Bodies going both ways at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipelined_posts_keep_their_bodies_apart() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let mut request = String::new();
    let mut bodies = Vec::new();
    for id in 0..12u32 {
        let body = pattern(id, 100 + id as usize * 37);
        request.push_str(&format!(
            "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        ));
        bodies.push(body);
    }
    conn.send(request.as_bytes()).await;

    for (id, body) in bodies.iter().enumerate() {
        let got = conn
            .read_one(WAIT)
            .await
            .unwrap_or_else(|e| panic!("echo {id} never arrived: {e}"));
        assert_eq!(&got.body_text(), body, "echo {id}");
    }
    assert!(conn.buf.is_empty());
}

/// Chunked uploads pipelined behind each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipelined_chunked_posts_keep_their_bodies_apart() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let mut request = String::new();
    let mut bodies = Vec::new();
    for id in 0..6u32 {
        let body = pattern(id, 60 + id as usize);
        request.push_str("POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n");
        request.push_str(&format!("{:x}\r\n{}\r\n0\r\n\r\n", body.len(), body));
        bodies.push(body);
    }
    conn.send(request.as_bytes()).await;
    for (id, body) in bodies.iter().enumerate() {
        let got = conn
            .read_one(WAIT)
            .await
            .unwrap_or_else(|e| panic!("chunked echo {id} never arrived: {e}"));
        assert_eq!(&got.body_text(), body, "chunked echo {id}");
    }
    assert!(conn.buf.is_empty());
}

/// Good requests, then a malformed one. The good responses must already be
/// on the wire: a batching writer that clears its buffer to write the 400
/// would swallow them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_at_the_end_of_a_pipeline_does_not_eat_the_earlier_responses() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let request = format!(
        "{}{}{}GET /x HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
        get(0, 40),
        get(1, 40),
        get(2, 40)
    );
    conn.send(request.as_bytes()).await;

    for id in 0..3u32 {
        let got = conn
            .read_one(WAIT)
            .await
            .unwrap_or_else(|e| panic!("response {id} was lost when the 400 was written: {e}"));
        assert_eq!(got.body_text(), pattern(id, 40), "response {id}");
    }
    let refused = conn.read_one(WAIT).await.expect("the 400 itself");
    assert_eq!(refused.status, 400);
    assert!(conn.closed_within(WAIT).await, "a refusal must close the connection");
}

/// Same shape with a 404 in the middle, which keeps the connection alive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_error_in_the_middle_of_a_pipeline_keeps_the_order() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let request = format!(
        "{}GET /missing HTTP/1.1\r\nHost: x\r\n\r\n{}",
        get(0, 40),
        get(2, 40)
    );
    conn.send(request.as_bytes()).await;
    assert_eq!(conn.read_one(WAIT).await.expect("first").body_text(), pattern(0, 40));
    assert_eq!(conn.read_one(WAIT).await.expect("404").status, 404);
    assert_eq!(conn.read_one(WAIT).await.expect("third").body_text(), pattern(2, 40));
    assert!(conn.buf.is_empty());
}

/// A `Connection: close` in the middle ends the connection there. What came
/// before it must still arrive, and nothing after it may.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_in_the_middle_of_a_pipeline_delivers_what_came_before() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    let request = format!(
        "{}GET /blob?id=1&size=40 HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n{}",
        get(0, 40),
        get(2, 40)
    );
    conn.send(request.as_bytes()).await;

    let first = conn.read_one(WAIT).await.expect("first response");
    assert_eq!(first.body_text(), pattern(0, 40));
    let second = conn.read_one(WAIT).await.expect("the closing response");
    assert_eq!(second.body_text(), pattern(1, 40));
    assert_eq!(second.header("connection"), Some("close"));

    let rest = conn.drain(Duration::from_secs(2)).await;
    assert!(
        rest.is_empty(),
        "answered a request after Connection: close: {:?}",
        String::from_utf8_lossy(&rest)
    );
}

/// Two full pipelines back to back on one connection, with a pause between.
/// The second batch must not wait on anything left over from the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_pipelines_in_a_row_on_one_connection() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    for round in 0..2u32 {
        let mut request = String::new();
        for id in 0..5u32 {
            request.push_str(&get(round * 100 + id, 1000));
        }
        conn.send(request.as_bytes()).await;
        for id in 0..5u32 {
            let want = round * 100 + id;
            let got = conn
                .read_one(WAIT)
                .await
                .unwrap_or_else(|e| panic!("round {round} response {id} never arrived: {e}"));
            assert_eq!(got.body_text(), pattern(want, 1000));
        }
        assert!(conn.buf.is_empty(), "round {round} left bytes behind");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A handler that sets its own Content-Length must not be believed. The
/// writer frames the body it is actually sending, otherwise the next
/// response in the pipeline starts at the wrong byte and the client reads
/// the tail of one response as the head of the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_that_lies_about_content_length_cannot_shift_the_framing() {
    let addr = serve().await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /liar HTTP/1.1\r\nHost: x\r\n\r\nGET /blob?id=7&size=32 HTTP/1.1\r\nHost: x\r\n\r\n")
        .await;

    let first = conn
        .read_one(WAIT)
        .await
        .expect("the lying response never arrived");
    assert_eq!(first.content_length(), Some(20), "head: {:?}", first.head);
    assert_eq!(first.body_text(), "twenty-bytes-exactly");
    assert_eq!(
        first.header_count("content-length"),
        1,
        "two Content-Length headers went out: {:?}",
        first.head
    );

    let second = conn
        .read_one(WAIT)
        .await
        .expect("the second response did not start where the first ended");
    assert_eq!(second.body_text(), pattern(7, 32));
}
