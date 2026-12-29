//! Request body limits through the router.

use super::*;
use crate::types::BoxBody;

use crate::extract::RawBody;

fn sized_body(bytes: usize) -> BoxBody {
    BoxBody::from(vec![b'x'; bytes])
}

async fn post_with_limit(limit: Option<usize>, declared: Option<usize>, actual: usize) -> Result<ToxiResponse> {
    async fn sink(RawBody(body): RawBody<Vec<u8>>) -> Result<ToxiResponse> {
        Ok(ToxiResponse::text(body.len().to_string()))
    }

    let mut router = Router::new();
    router.post("/upload", sink);

    let mut builder = http::Request::builder().method(Method::POST).uri("/upload");
    if let Some(len) = declared {
        builder = builder.header(http::header::CONTENT_LENGTH, len.to_string());
    }
    let mut req = builder.body(sized_body(actual)).expect("request");
    if let Some(limit) = limit {
        req.extensions_mut().insert(crate::extract::BodyLimit(limit));
    }
    router.handle(req).await
}

#[tokio::test]
async fn a_body_under_the_limit_is_read() {
    let res = post_with_limit(Some(1024), Some(10), 10).await.expect("handled");
    assert_eq!(res.status(), http::StatusCode::OK);
}

#[tokio::test]
async fn a_declared_length_over_the_limit_is_refused() {
    // The point is that it is refused on the header, before the body is read.
    let Err(err) = post_with_limit(Some(100), Some(5000), 5000).await else {
        panic!("expected a 413")
    };
    assert_eq!(err.status_code(), http::StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn a_body_that_declares_nothing_is_still_held_to_the_limit() {
    // A chunked body has no content-length to check, so the only way to catch
    // it is to count while reading.
    let Err(err) = post_with_limit(Some(100), None, 5000).await else {
        panic!("expected a 413")
    };
    assert_eq!(err.status_code(), http::StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn a_lying_content_length_does_not_get_past_the_limit() {
    let Err(err) = post_with_limit(Some(100), Some(10), 5000).await else {
        panic!("expected a 413")
    };
    assert_eq!(err.status_code(), http::StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn no_limit_means_no_limit() {
    let res = post_with_limit(None, None, 50_000).await.expect("handled");
    assert_eq!(res.status(), http::StatusCode::OK);
}
