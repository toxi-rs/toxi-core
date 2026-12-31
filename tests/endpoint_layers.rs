//! A layer of toxi's own Endpoint kind on `Router::layer` wraps the whole
//! router, like a tower layer. `Router::route_layer` wraps only the routes
//! registered after it.

use std::future::Future;
use std::pin::Pin;

use http::HeaderValue;
use tower::Layer;
use toxi_core::router::{Endpoint, EndpointService};
use toxi_core::{Body, Request, Response, Result, Router};

/// Stamps `x-seen: yes` on whatever comes back.
struct Stamp(EndpointService);

impl Endpoint for Stamp {
    fn call(&self, req: Request) -> Pin<Box<dyn Future<Output = Result<Response>> + Send>> {
        let fut = self.0.call(req);
        Box::pin(async move {
            let mut res = fut.await?;
            res.headers_mut().insert("x-seen", HeaderValue::from_static("yes"));
            Ok(res)
        })
    }
}

#[derive(Clone)]
struct StampLayer;

impl Layer<EndpointService> for StampLayer {
    type Service = Stamp;
    fn layer(&self, inner: EndpointService) -> Stamp {
        Stamp(inner)
    }
}

async fn hello() -> Result<Response> {
    Ok(Response::text("hi"))
}

async fn seen(router: &Router, path: &str) -> (u16, bool) {
    let req = http::Request::get(path).body(Body::empty()).unwrap();
    match router.handle(req).await {
        Ok(res) => (res.status().as_u16(), res.headers().get("x-seen").is_some()),
        // a router with no whole-router layer hands a miss back as an error
        Err(e) => (e.status_code().as_u16(), false),
    }
}

#[tokio::test]
async fn layer_wraps_routes_added_before_and_after_it_and_the_misses() {
    let mut router = Router::new();
    router.get("/before", hello);
    let mut router = router.layer(StampLayer);
    router.get("/after", hello);

    assert_eq!(seen(&router, "/before").await, (200, true));
    assert_eq!(seen(&router, "/after").await, (200, true));
    assert_eq!(seen(&router, "/missing").await, (404, true));
}

#[tokio::test]
async fn route_layer_wraps_only_the_routes_after_it() {
    let mut router = Router::new();
    router.get("/before", hello);
    let mut router = router.route_layer(StampLayer);
    router.get("/after", hello);

    assert_eq!(seen(&router, "/before").await, (200, false));
    assert_eq!(seen(&router, "/after").await, (200, true));
    assert_eq!(seen(&router, "/missing").await, (404, false));
}

#[tokio::test]
async fn the_first_layer_added_is_the_outermost_whatever_its_kind() {
    use tower_http::set_header::SetResponseHeaderLayer;
    // the endpoint layer stamps after the tower layer has set its header,
    // so the tower layer's value is overwritten only when it sits inside
    let mut router = Router::new()
        .layer(StampLayer)
        .layer(SetResponseHeaderLayer::overriding(
            http::header::HeaderName::from_static("x-seen"),
            HeaderValue::from_static("tower"),
        ));
    router.get("/", hello);
    let req = http::Request::get("/").body(Body::empty()).unwrap();
    let res = router.handle(req).await.unwrap();
    assert_eq!(res.headers()["x-seen"], "yes");
}
