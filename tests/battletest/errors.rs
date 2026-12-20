//! What a failing handler tells the client.
//!
//! Two things are being held down here: a 5xx must not carry the server's
//! own detail, and the same failure must read the same whichever protocol
//! asked for it.

use super::common::{serve_with, Conn, QUICK};
use toxi_core::server::HttpVersion;

/// /boom returns `Error::InternalServerError("exploded")`. The word
/// "exploded" stands in for a connection string or a database host.
#[tokio::test]
async fn a_500_body_carries_no_internal_detail() {
    let addr = serve_with(|s| s).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /boom HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await;
    let res = conn.read_one(QUICK).await.expect("a response");

    assert_eq!(res.status, 500);
    let body = res.body_text();
    assert!(
        !body.contains("exploded"),
        "the handler's message reached the client: {body}"
    );
    assert_eq!(body, r#"{"error":"Internal Server Error"}"#);
}

/// A browser asks for HTML. It still gets the JSON body and not a page
/// with the internals printed on it.
#[tokio::test]
async fn asking_for_html_does_not_unlock_the_detail() {
    let addr = serve_with(|s| s).await;
    let mut conn = Conn::open(addr).await;
    conn.send(
        b"GET /boom HTTP/1.1\r\nHost: x\r\nAccept: text/html,application/xhtml+xml\r\nConnection: close\r\n\r\n",
    )
    .await;
    let res = conn.read_one(QUICK).await.expect("a response");

    assert_eq!(res.status, 500);
    assert!(!res.body_text().contains("exploded"), "{}", res.body_text());
    assert!(
        !res.body_text().contains("<!DOCTYPE html>"),
        "an HTML error page was served: {}",
        res.body_text()
    );
}

/// The same handler, the same request, two transports. A difference here
/// is a bug class, not a detail: it means one of the two paths is the one
/// nobody tested.
#[tokio::test]
async fn both_protocols_answer_the_same_500() {
    let addr = serve_with(|s| s.with_http_version(HttpVersion::Auto)).await;

    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /boom HTTP/1.1\r\nHost: x\r\nAccept: text/html\r\nConnection: close\r\n\r\n")
        .await;
    let one = conn.read_one(QUICK).await.expect("an HTTP/1.1 response");

    let client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .unwrap();
    let two = client
        .get(format!("http://{addr}/boom"))
        .header("accept", "text/html")
        .send()
        .await
        .expect("an HTTP/2 response");

    assert_eq!(one.status, two.status().as_u16());
    let two_type = two
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_string());
    let two_body = two.text().await.unwrap();

    assert_eq!(
        one.body_text(),
        two_body,
        "HTTP/1.1 and HTTP/2 disagree about the body of the same 500"
    );
    assert_eq!(
        one.header("content-type").map(|s| s.to_string()),
        two_type,
        "HTTP/1.1 and HTTP/2 disagree about the type of the same 500"
    );
}

/// A 4xx is the caller's to fix, so it keeps saying what went wrong.
#[tokio::test]
async fn a_404_still_explains_itself() {
    let addr = serve_with(|s| s).await;
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /missing HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await;
    let res = conn.read_one(QUICK).await.expect("a response");
    assert_eq!(res.status, 404);
    assert!(
        res.body_text().contains("nothing here"),
        "a 404 stopped saying why: {}",
        res.body_text()
    );
}
