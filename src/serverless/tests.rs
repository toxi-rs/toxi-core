use super::event::{self, Payload};
use http::header::{HeaderValue, CONTENT_TYPE, SET_COOKIE};
use http::{HeaderMap, StatusCode};
use serde_json::json;

fn v2_event() -> serde_json::Value {
    json!({
        "version": "2.0",
        "rawPath": "/api/hello",
        "rawQueryString": "name=ada&name=bob",
        "headers": {"x-trace": "abc", "content-type": "application/json"},
        "cookies": ["sid=1", "theme=dark"],
        "requestContext": {"http": {"method": "POST", "path": "/api/hello"}},
        "body": "{\"a\":1}",
        "isBase64Encoded": false
    })
}

#[test]
fn detects_each_payload_shape() {
    assert_eq!(event::detect(&v2_event()), Some(Payload::HttpV2));
    assert_eq!(
        event::detect(&json!({"httpMethod": "GET", "path": "/x"})),
        Some(Payload::HttpV1)
    );
    assert_eq!(
        event::detect(&json!({
            "httpMethod": "GET", "path": "/x",
            "requestContext": {"elb": {"targetGroupArn": "arn"}}
        })),
        Some(Payload::Alb)
    );
    // An SQS batch is not an HTTP event and must not be mistaken for one.
    assert_eq!(event::detect(&json!({"Records": []})), None);
}

#[test]
fn v2_event_becomes_a_request() {
    let req = event::to_request(&v2_event(), Payload::HttpV2).unwrap();
    assert_eq!(req.method(), http::Method::POST);
    assert_eq!(req.uri().path(), "/api/hello");
    assert_eq!(req.uri().query(), Some("name=ada&name=bob"));
    assert_eq!(req.headers().get("x-trace").unwrap(), "abc");
    // v2 lifts cookies out of the headers; a router still expects the header.
    assert_eq!(req.headers().get("cookie").unwrap(), "sid=1; theme=dark");
}

#[test]
fn v1_query_map_is_re_encoded() {
    let ev = json!({
        "httpMethod": "GET",
        "path": "/search",
        "queryStringParameters": {"q": "a b&c=d"}
    });
    let req = event::to_request(&ev, Payload::HttpV1).unwrap();
    assert_eq!(req.uri().query(), Some("q=a%20b%26c%3Dd"));
}

#[tokio::test]
async fn base64_request_body_is_decoded() {
    let ev = json!({
        "version": "2.0",
        "rawPath": "/upload",
        "requestContext": {"http": {"method": "POST"}},
        "body": "aGVsbG8=",
        "isBase64Encoded": true
    });
    let req = event::to_request(&ev, Payload::HttpV2).unwrap();
    use http_body_util::BodyExt;
    let bytes = req.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&bytes[..], b"hello");
}

#[test]
fn set_cookie_is_never_folded_on_v2() {
    let mut headers = HeaderMap::new();
    headers.append(SET_COOKIE, HeaderValue::from_static("a=1"));
    headers.append(SET_COOKIE, HeaderValue::from_static("b=2"));
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));

    let out = event::from_response(StatusCode::OK, &headers, b"ok".to_vec(), Payload::HttpV2);
    assert_eq!(
        out["cookies"],
        json!(["a=1", "b=2"]),
        "v2 carries Set-Cookie in its own list"
    );
    assert!(
        out["headers"].get("set-cookie").is_none(),
        "folding two Set-Cookie headers into one drops a cookie"
    );
}

#[test]
fn v1_keeps_repeats_in_multi_value_headers() {
    let mut headers = HeaderMap::new();
    headers.append(SET_COOKIE, HeaderValue::from_static("a=1"));
    headers.append(SET_COOKIE, HeaderValue::from_static("b=2"));
    let out = event::from_response(StatusCode::OK, &headers, Vec::new(), Payload::HttpV1);
    assert_eq!(out["multiValueHeaders"]["set-cookie"], json!(["a=1", "b=2"]));
}

#[test]
fn binary_response_goes_out_base64() {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("image/png"));
    let body = vec![0x89, 0x50, 0x4e, 0x47];
    let out = event::from_response(StatusCode::OK, &headers, body, Payload::HttpV2);
    assert_eq!(out["isBase64Encoded"], json!(true));
    assert_eq!(out["body"], json!("iVBORw=="));
}

#[test]
fn json_response_stays_text() {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let out = event::from_response(
        StatusCode::OK,
        &headers,
        br#"{"ok":true}"#.to_vec(),
        Payload::HttpV2,
    );
    assert_eq!(out["isBase64Encoded"], json!(false));
    assert_eq!(out["body"], json!(r#"{"ok":true}"#));
}

#[test]
fn alb_reply_carries_a_status_description() {
    let out = event::from_response(
        StatusCode::NOT_FOUND,
        &HeaderMap::new(),
        Vec::new(),
        Payload::Alb,
    );
    assert_eq!(out["statusDescription"], json!("404 Not Found"));
}

#[test]
fn in_lambda_follows_the_env() {
    // The whole point of the flag: a local run must not take the Lambda path.
    let had = std::env::var_os(super::RUNTIME_API_ENV);
    std::env::remove_var(super::RUNTIME_API_ENV);
    assert!(!super::in_lambda());
    std::env::set_var(super::RUNTIME_API_ENV, "127.0.0.1:9001");
    assert!(super::in_lambda());
    match had {
        Some(v) => std::env::set_var(super::RUNTIME_API_ENV, v),
        None => std::env::remove_var(super::RUNTIME_API_ENV),
    }
}
