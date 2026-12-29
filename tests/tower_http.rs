//! tower and tower-http layers around a Router, over a real socket.
//!
//! Each layer runs twice: given to `Router::layer`, and in a
//! `ServiceBuilder` around the router. Neither needs an adapter.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use http::{HeaderValue, StatusCode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceBuilder;
use tower_http::compression::CompressionLayer;
use tower_http::cors::CorsLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::set_header::SetResponseHeaderLayer;
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;
use toxi_core::service::HttpService;
use toxi_core::{RawBody, Response, Result, Router, Server};

const BIG: usize = 4096;

async fn big() -> Result<Response> {
    Ok(Response::text("toxi ".repeat(BIG / 5)))
}

async fn echo(RawBody(body): RawBody<String>) -> Result<Response> {
    Ok(Response::text(body))
}

async fn slow() -> Result<Response> {
    tokio::time::sleep(Duration::from_secs(5)).await;
    Ok(Response::text("too late"))
}

fn routes(router: &mut Router) {
    router.get("/big", big);
    router.post("/echo", echo);
    router.get("/slow", slow);
}

/// Routes registered after the layer, the way docs show it.
fn layered<L, M>(layer: L) -> Router
where
    L: toxi_core::router::RouterLayer<M>,
{
    let mut router = Router::new().layer(layer);
    routes(&mut router);
    router
}

fn plain() -> Router {
    let mut router = Router::new();
    routes(&mut router);
    router
}

async fn serve<S: HttpService>(service: S) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let server = Server::new(service).workers(1);
    tokio::spawn(async move {
        let _ = server.listen(addr).await;
    });
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    addr
}

fn client() -> reqwest::Client {
    reqwest::Client::builder().build().unwrap()
}

async fn check_compression(addr: SocketAddr) {
    let res = client()
        .get(format!("http://{addr}/big"))
        .header("accept-encoding", "gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-encoding"], "gzip");
    let body = res.bytes().await.unwrap();
    assert!(body.len() < BIG / 4, "{} bytes", body.len());
    assert_eq!(&body[..2], &[0x1f, 0x8b]);
}

#[tokio::test]
async fn compression_on_router_layer() {
    check_compression(serve(layered(CompressionLayer::new())).await).await;
}

#[tokio::test]
async fn compression_in_service_builder() {
    let app = ServiceBuilder::new().layer(CompressionLayer::new()).service(plain());
    check_compression(serve(app).await).await;
}

async fn check_header(addr: SocketAddr) {
    let res = client().get(format!("http://{addr}/big")).send().await.unwrap();
    assert_eq!(res.headers()["x-layer"], "yes");
    // a miss goes through the layer too
    let res = client().get(format!("http://{addr}/nope")).send().await.unwrap();
    assert_eq!(res.status(), 404);
    assert_eq!(res.headers()["x-layer"], "yes");
}

fn header_layer() -> SetResponseHeaderLayer<HeaderValue> {
    SetResponseHeaderLayer::overriding(
        http::HeaderName::from_static("x-layer"),
        HeaderValue::from_static("yes"),
    )
}

#[tokio::test]
async fn set_header_on_router_layer() {
    check_header(serve(layered(header_layer())).await).await;
}

#[tokio::test]
async fn set_header_in_service_builder() {
    let app = ServiceBuilder::new().layer(header_layer()).service(plain());
    let addr = serve(app).await;
    let res = client().get(format!("http://{addr}/big")).send().await.unwrap();
    assert_eq!(res.headers()["x-layer"], "yes");
}

async fn check_cors(addr: SocketAddr) {
    let res = client()
        .get(format!("http://{addr}/big"))
        .header("origin", "https://example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(res.headers()["access-control-allow-origin"], "*");

    // preflight for a path with no OPTIONS handler of its own
    let res = client()
        .request(reqwest::Method::OPTIONS, format!("http://{addr}/echo"))
        .header("origin", "https://example.com")
        .header("access-control-request-method", "POST")
        .send()
        .await
        .unwrap();
    assert!(res.status().is_success(), "{}", res.status());
    assert_eq!(res.headers()["access-control-allow-origin"], "*");
    assert!(res.headers().contains_key("access-control-allow-methods"));
}

#[tokio::test]
async fn cors_on_router_layer() {
    check_cors(serve(layered(CorsLayer::permissive())).await).await;
}

#[tokio::test]
async fn cors_in_service_builder() {
    let app = ServiceBuilder::new().layer(CorsLayer::permissive()).service(plain());
    check_cors(serve(app).await).await;
}

async fn check_body_limit(addr: SocketAddr) {
    // a declared length over the limit is refused by the layer itself
    let res = client()
        .post(format!("http://{addr}/echo"))
        .body("x".repeat(100))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let res = client()
        .post(format!("http://{addr}/echo"))
        .body("small")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.text().await.unwrap(), "small");

    // a chunked body has no length to check, so it fails while being read
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    let chunk = "x".repeat(100);
    let req = format!(
        "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{chunk}\r\n0\r\n\r\n",
        chunk.len()
    );
    socket.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    socket.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 413"), "{out}");
}

#[tokio::test]
async fn body_limit_on_router_layer() {
    check_body_limit(serve(layered(RequestBodyLimitLayer::new(32))).await).await;
}

#[tokio::test]
async fn body_limit_in_service_builder() {
    let app = ServiceBuilder::new().layer(RequestBodyLimitLayer::new(32)).service(plain());
    check_body_limit(serve(app).await).await;
}

async fn check_timeout(addr: SocketAddr, status: StatusCode) {
    let res = client().get(format!("http://{addr}/slow")).send().await.unwrap();
    assert_eq!(res.status(), status);
    let res = client().get(format!("http://{addr}/big")).send().await.unwrap();
    assert_eq!(res.status(), 200);
}

fn timeout_layer() -> TimeoutLayer {
    TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, Duration::from_millis(200))
}

#[tokio::test]
async fn timeout_on_router_layer() {
    check_timeout(serve(layered(timeout_layer())).await, StatusCode::REQUEST_TIMEOUT).await;
}

#[tokio::test]
async fn timeout_in_service_builder() {
    let app = ServiceBuilder::new().layer(timeout_layer()).service(plain());
    check_timeout(serve(app).await, StatusCode::REQUEST_TIMEOUT).await;
}

// tower's own timeout fails with an error rather than answering; the
// server turns that error into a 408
#[tokio::test]
async fn tower_timeout_error_becomes_408() {
    let layer = tower::timeout::TimeoutLayer::new(Duration::from_millis(200));
    check_timeout(serve(layered(layer)).await, StatusCode::REQUEST_TIMEOUT).await;
    let app = ServiceBuilder::new().timeout(Duration::from_millis(200)).service(plain());
    check_timeout(serve(app).await, StatusCode::REQUEST_TIMEOUT).await;
}

#[tokio::test]
async fn load_shed_error_becomes_503() {
    let app = ServiceBuilder::new()
        .load_shed()
        .concurrency_limit(1)
        .service(plain());
    let addr = serve(app).await;
    let first = tokio::spawn(async move {
        client().get(format!("http://{addr}/slow")).send().await.unwrap().status()
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let res = client().get(format!("http://{addr}/big")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    first.abort();
}

async fn check_concurrency(addr: SocketAddr) {
    let started = std::time::Instant::now();
    let mut calls = Vec::new();
    for _ in 0..3 {
        calls.push(tokio::spawn(async move {
            client().get(format!("http://{addr}/wait")).send().await.unwrap().status()
        }));
    }
    for call in calls {
        assert_eq!(call.await.unwrap(), 200);
    }
    // one at a time: three 300 ms requests take at least 900 ms
    assert!(started.elapsed() >= Duration::from_millis(850), "{:?}", started.elapsed());
}

fn waiting(in_flight: Arc<AtomicUsize>) -> impl Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Response>> + Send>> + Clone + Send + Sync + 'static {
    move || {
        let in_flight = in_flight.clone();
        Box::pin(async move {
            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            assert_eq!(now, 1, "two requests ran at once");
            tokio::time::sleep(Duration::from_millis(300)).await;
            in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(Response::text("done"))
        })
    }
}

#[tokio::test]
async fn concurrency_limit_on_router_layer() {
    let mut router = Router::new().layer(tower::limit::ConcurrencyLimitLayer::new(1));
    router.get("/wait", waiting(Arc::new(AtomicUsize::new(0))));
    check_concurrency(serve(router).await).await;
}

#[tokio::test]
async fn concurrency_limit_in_service_builder() {
    let mut router = Router::new();
    router.get("/wait", waiting(Arc::new(AtomicUsize::new(0))));
    let app = ServiceBuilder::new().concurrency_limit(1).service(router);
    check_concurrency(serve(app).await).await;
}

async fn check_trace(addr: SocketAddr, seen: Arc<AtomicUsize>) {
    for path in ["/big", "/nope"] {
        client().get(format!("http://{addr}{path}")).send().await.unwrap();
    }
    assert!(seen.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn trace_on_router_layer() {
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    let layer = TraceLayer::new_for_http().on_request(move |_: &http::Request<_>, _: &tracing::Span| {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    check_trace(serve(layered(layer)).await, seen).await;
}

#[tokio::test]
async fn trace_in_service_builder() {
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    let layer = TraceLayer::new_for_http().on_request(move |_: &http::Request<_>, _: &tracing::Span| {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    let app = ServiceBuilder::new().layer(layer).service(plain());
    check_trace(serve(app).await, seen).await;
}

// the whole stack at once, as an application would have it
#[tokio::test]
async fn a_full_stack_on_router_layer() {
    let mut router = Router::new()
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
        .layer(timeout_layer())
        .layer(RequestBodyLimitLayer::new(32))
        .layer(CompressionLayer::new());
    routes(&mut router);
    let addr = serve(router).await;
    check_compression(addr).await;
    check_timeout(addr, StatusCode::REQUEST_TIMEOUT).await;
    check_body_limit(addr).await;
}

// routes added before the layer are covered too
#[tokio::test]
async fn layer_covers_routes_registered_before_it() {
    let router = plain().layer(header_layer());
    let addr = serve(router).await;
    let res = client().get(format!("http://{addr}/big")).send().await.unwrap();
    assert_eq!(res.headers()["x-layer"], "yes");
}
