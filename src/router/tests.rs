//! Router behaviour.

use super::*;
use crate::types::BoxBody;

async fn send(router: &Router, method: Method, uri: &str) -> Result<ToxiResponse> {
    let req = http::Request::builder()
        .method(method)
        .uri(uri)
        .body(BoxBody::default())
        .expect("request");
    router.handle(req).await
}

async fn body_of(router: &Router, uri: &str) -> String {
    use http_body_util::BodyExt;
    let res = send(router, Method::GET, uri).await.expect("handled");
    let bytes = res.0.into_body().collect().await.expect("body").to_bytes();
    String::from_utf8(bytes.to_vec()).expect("utf8")
}

/// Echoes one path parameter so a test can see what the router captured.
fn echo(name: &'static str) -> impl Handler<ToxiRequest> {
    move |req: ToxiRequest| async move {
        let captured = req
            .extensions()
            .get::<PathParams>()
            .and_then(|p| p.0.get(name))
            .and_then(|v| v.as_str())
            .unwrap_or("<none>")
            .to_string();
        Ok(ToxiResponse::text(captured))
    }
}

#[tokio::test]
async fn a_literal_segment_beats_a_parameter_whatever_the_order() {
    // Registration order used to decide this, so `/users/me` was unreachable
    // behind `/users/:id`.
    let mut router = Router::new();
    router.get("/users/:id", || async { Ok(ToxiResponse::text("by-id")) });
    router.get("/users/me", || async { Ok(ToxiResponse::text("me")) });

    assert_eq!(body_of(&router, "/users/me").await, "me");
    assert_eq!(body_of(&router, "/users/42").await, "by-id");
}

#[tokio::test]
async fn a_dead_end_under_a_literal_falls_back_to_the_parameter() {
    let mut router = Router::new();
    router.get("/users/me", || async { Ok(ToxiResponse::text("me")) });
    router.get("/users/:id/posts", || async { Ok(ToxiResponse::text("posts")) });

    // `/users/me/posts` starts down the literal branch, which has nothing at
    // that depth, and has to come back for the parameter.
    assert_eq!(body_of(&router, "/users/me/posts").await, "posts");
}

#[tokio::test]
async fn a_numeric_segment_survives_as_text() {
    // The old router parsed captures into JSON numbers, so `as_str()` on
    // `/docs/3.2` returned None and the version arrived empty.
    let mut router = Router::new();
    router.get("/docs/:version", echo("version"));

    assert_eq!(body_of(&router, "/docs/3.2").await, "3.2");
    assert_eq!(body_of(&router, "/docs/3").await, "3");
    assert_eq!(body_of(&router, "/docs/007").await, "007");
    assert_eq!(body_of(&router, "/docs/v3.2").await, "v3.2");
}

#[tokio::test]
async fn parameters_keep_the_name_their_own_pattern_gave_them() {
    let mut router = Router::new();
    router.get("/users/:id", echo("id"));
    router.get("/users/:user_id/posts", echo("user_id"));

    assert_eq!(body_of(&router, "/users/7").await, "7");
    assert_eq!(body_of(&router, "/users/7/posts").await, "7");
}

#[tokio::test]
async fn a_catch_all_takes_the_whole_remainder() {
    let mut router = Router::new();
    router.get("/assets/*", echo("*"));

    assert_eq!(body_of(&router, "/assets/css/app.css").await, "css/app.css");
    assert_eq!(body_of(&router, "/assets/").await, "");
}

#[tokio::test]
async fn a_named_catch_all_is_addressable() {
    let mut router = Router::new();
    router.get("/files/*rest", echo("rest"));
    assert_eq!(body_of(&router, "/files/a/b/c.txt").await, "a/b/c.txt");
}

#[tokio::test]
async fn a_literal_route_wins_over_a_catch_all() {
    let mut router = Router::new();
    router.get("/*", || async { Ok(ToxiResponse::text("catch-all")) });
    router.get("/health", || async { Ok(ToxiResponse::text("health")) });

    assert_eq!(body_of(&router, "/health").await, "health");
    assert_eq!(body_of(&router, "/anything/else").await, "catch-all");
}

#[tokio::test]
async fn a_parameter_does_not_swallow_a_slash() {
    let mut router = Router::new();
    router.get("/users/:id", || async { Ok(ToxiResponse::text("one")) });

    assert!(matches!(
        send(&router, Method::GET, "/users/1/2").await,
        Err(Error::NotFound(_))
    ));
}

#[tokio::test]
async fn a_parameter_does_not_match_an_empty_segment() {
    let mut router = Router::new();
    router.get("/users/:id", || async { Ok(ToxiResponse::text("one")) });

    assert!(matches!(
        send(&router, Method::GET, "/users/").await,
        Err(Error::NotFound(_))
    ));
}

#[tokio::test]
async fn a_trailing_slash_is_a_different_path() {
    let mut router = Router::new();
    router.get("/users", || async { Ok(ToxiResponse::text("list")) });

    assert_eq!(body_of(&router, "/users").await, "list");
    assert!(matches!(
        send(&router, Method::GET, "/users/").await,
        Err(Error::NotFound(_))
    ));
}

#[tokio::test]
async fn head_is_served_by_the_get_handler() {
    let mut router = Router::new();
    router.get("/ping", || async { Ok(ToxiResponse::text("pong")) });

    let res = send(&router, Method::HEAD, "/ping").await.expect("handled");
    assert_eq!(res.status(), http::StatusCode::OK);
}

#[tokio::test]
async fn the_allowed_methods_are_reported_on_a_405() {
    let mut router = Router::new();
    router.get("/users", || async { Ok(ToxiResponse::text("list")) });
    router.delete("/users", || async { Ok(ToxiResponse::text("gone")) });

    let Err(Error::MethodNotAllowed(message)) = send(&router, Method::POST, "/users").await
    else {
        panic!("expected a 405");
    };
    assert!(message.contains("GET"), "{message}");
    assert!(message.contains("DELETE"), "{message}");
}

#[tokio::test]
async fn a_405_is_not_raised_when_another_pattern_serves_the_method() {
    let mut router = Router::new();
    router.post("/users/me", || async { Ok(ToxiResponse::text("me")) });
    router.get("/users/:id", || async { Ok(ToxiResponse::text("by-id")) });

    // The literal branch has no GET, so the request belongs to the parameter
    // route rather than being rejected.
    assert_eq!(body_of(&router, "/users/me").await, "by-id");
}

#[tokio::test]
async fn an_unhandled_options_request_is_a_preflight() {
    let mut router = Router::new();
    router.get("/users", || async { Ok(ToxiResponse::text("list")) });

    let res = send(&router, Method::OPTIONS, "/users").await.expect("handled");
    assert_eq!(res.status(), http::StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn re_registering_a_route_replaces_it() {
    let mut router = Router::new();
    router.get("/x", || async { Ok(ToxiResponse::text("first")) });
    router.get("/x", || async { Ok(ToxiResponse::text("second")) });
    assert_eq!(body_of(&router, "/x").await, "second");
}

#[tokio::test]
async fn the_root_path_routes() {
    let mut router = Router::new();
    router.get("/", || async { Ok(ToxiResponse::text("root")) });
    assert_eq!(body_of(&router, "/").await, "root");
}

#[tokio::test]
async fn several_parameters_are_captured_in_order() {
    let mut router = Router::new();
    router.get("/docs/:version/:section/:slug", |req: ToxiRequest| async move {
        let p = req.extensions().get::<PathParams>().expect("params");
        let joined = format!(
            "{}|{}|{}",
            p.0.get("version").unwrap(),
            p.0.get("section").unwrap(),
            p.0.get("slug").unwrap()
        );
        Ok(ToxiResponse::text(joined))
    });

    assert_eq!(
        body_of(&router, "/docs/3.2/guides/tutorial").await,
        "3.2|guides|tutorial"
    );
}

#[tokio::test]
async fn dispatch_does_not_depend_on_how_many_routes_exist() {
    // Only a correctness check here - that a late route is still reachable
    // among many - but it is the property that used to cost a regex per route.
    let mut router = Router::new();
    for i in 0..500 {
        let path: &'static str = Box::leak(format!("/route-{i}").into_boxed_str());
        router.get(path, || async { Ok(ToxiResponse::text("ok")) });
    }
    router.get("/last", || async { Ok(ToxiResponse::text("last")) });
    assert_eq!(body_of(&router, "/last").await, "last");
    assert_eq!(body_of(&router, "/route-499").await, "ok");
}

#[tokio::test]
async fn test_handler_with_12_extractors() {
    use crate::extract::State;

    #[derive(Clone)]
    struct AppState;

    #[allow(clippy::too_many_arguments)] // the point of the test is the arity
    async fn h12(
        _s1: State<AppState>,
        _s2: State<AppState>,
        _s3: State<AppState>,
        _s4: State<AppState>,
        _s5: State<AppState>,
        _s6: State<AppState>,
        _s7: State<AppState>,
        _s8: State<AppState>,
        _s9: State<AppState>,
        _s10: State<AppState>,
        _s11: State<AppState>,
        _s12: State<AppState>,
    ) -> Result<ToxiResponse> {
        Ok(ToxiResponse::text("ok"))
    }

    let mut router = Router::new();
    router.with_state(AppState);
    router.get("/", h12);

    let req = http::Request::builder()
        .method(Method::GET)
        .uri("/")
        .body(BoxBody::default())
        .expect("request");

    let result = router.handle(req).await.expect("handle");
    assert_eq!(result.status(), http::StatusCode::OK);
}

#[tokio::test]
async fn test_method_not_allowed_when_path_exists() {
    let mut router = Router::new();
    router.get("/users", || async { Ok(crate::ToxiResponse::text("ok")) });
    let req = http::Request::builder()
        .method(Method::POST)
        .uri("/users")
        .body(BoxBody::default())
        .expect("request");

    let result = router.handle(req).await;
    assert!(matches!(result, Err(Error::MethodNotAllowed(_))));
}

#[tokio::test]
async fn test_not_found_when_path_missing() {
    let router = Router::new();
    let req = http::Request::builder()
        .method(Method::GET)
        .uri("/missing")
        .body(BoxBody::default())
        .expect("request");

    let result = router.handle(req).await;
    assert!(matches!(result, Err(Error::NotFound(_))));
}

#[tokio::test]
async fn test_handler_with_8_extractors() {
    use crate::extract::State;

    #[derive(Clone)]
    struct AppState;

    #[allow(clippy::too_many_arguments)] // the point of the test is the arity
    async fn h8(
        _s1: State<AppState>,
        _s2: State<AppState>,
        _s3: State<AppState>,
        _s4: State<AppState>,
        _s5: State<AppState>,
        _s6: State<AppState>,
        _s7: State<AppState>,
        _s8: State<AppState>,
    ) -> Result<ToxiResponse> {
        Ok(ToxiResponse::text("ok"))
    }

    let mut router = Router::new();
    router.with_state(AppState);
    router.get("/", h8);

    let req = http::Request::builder()
        .method(Method::GET)
        .uri("/")
        .body(BoxBody::default())
        .expect("request");

    let result = router.handle(req).await.expect("handle");
    assert_eq!(result.status(), http::StatusCode::OK);
}

#[tokio::test]
async fn test_router_layer() {
    use tower::Layer;

    struct MyMiddleware<S>(S);
    impl<S: Endpoint> Endpoint for MyMiddleware<S> {
        fn call(&self, mut req: ToxiRequest) -> Pin<Box<dyn Future<Output = Result<ToxiResponse>> + Send>> {
            req.extensions_mut().insert("middleware_called".to_string());
            self.0.call(req)
        }
    }

    struct MyLayer;
    impl<S> Layer<S> for MyLayer {
        type Service = MyMiddleware<S>;
        fn layer(&self, inner: S) -> Self::Service {
            MyMiddleware(inner)
        }
    }

    // We need to check if extensions were modified.
    // But the handler in this test doesn't check it.
    // Let's modify the handler to check.

    let mut router = Router::new()
        .layer(MyLayer);
    router.get("/", |req: ToxiRequest| async move {
        if req.extensions().get::<String>().map(|s| s == "middleware_called").unwrap_or(false) {
            Ok(ToxiResponse::text("middleware_ok"))
        } else {
            Ok(ToxiResponse::text("middleware_fail"))
        }
    });

    let req = http::Request::builder()
        .method(Method::GET)
        .uri("/")
        .body(BoxBody::default())
        .expect("request");

    let res = router.handle(req).await.expect("handle");
    let hyper_res: hyper::Response<crate::types::BoxBody> = res.into();
    let body = hyper_res.into_body();
    use http_body_util::BodyExt;
    let bytes = body.collect().await.unwrap().to_bytes();
    assert_eq!(bytes, "middleware_ok");
}

#[tokio::test]
async fn test_cors_config_default() {
    let config = CorsConfig::default();
    assert_eq!(config.allowed_origins, vec!["*"]);
    assert!(!config.allowed_methods.is_empty());
    assert_eq!(config.allowed_headers, vec!["*"]);
    assert!(!config.allow_credentials);
    assert_eq!(config.max_age, 3600);
}

#[tokio::test]
async fn test_cors_config_permissive() {
    let config = CorsConfig::permissive();
    assert_eq!(config.allowed_origins, vec!["*"]);
    assert_eq!(config.allowed_headers, vec!["*"]);
}

#[tokio::test]
async fn test_cors_config_restrictive() {
    let config = CorsConfig::restrictive();
    assert!(config.allowed_origins.is_empty());
    assert_eq!(config.allowed_methods, vec!["GET", "POST"]);
    assert_eq!(config.allowed_headers, vec!["Content-Type"]);
}

#[tokio::test]
async fn test_cors_preflight_response() {
    let mut router = Router::new()
        .with_cors(CorsConfig {
            allowed_origins: vec!["http://localhost:3000".to_string()],
            allowed_methods: vec!["GET".to_string(), "POST".to_string()],
            allowed_headers: vec!["Content-Type".to_string()],
            allow_credentials: true,
            max_age: 7200,
        });
    router.get("/test", || async { Ok(ToxiResponse::text("ok")) });

    let req = http::Request::builder()
        .method(Method::OPTIONS)
        .uri("/test")
        .body(BoxBody::default())
        .expect("request");

    let res = router.handle(req).await.expect("handle");
    let hyper_res: hyper::Response<crate::types::BoxBody> = res.into();

    // Router-level: OPTIONS with no explicit handler returns 204 No Content.
    // CORS response headers are appended by BodyAdapter at the server layer,
    // covered by the integration test in tests/cors.rs.
    assert_eq!(hyper_res.status(), http::StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn test_cors_config_applied_at_server_layer() {
    // CORS headers are attached by BodyAdapter (server layer), not by Router::handle.
    // Verify the router still dispatches normally when CORS is configured.
    let mut router = Router::new()
        .with_cors(CorsConfig::permissive());
    router.get("/test", || async { Ok(ToxiResponse::text("ok")) });

    let req = http::Request::builder()
        .method(Method::GET)
        .uri("/test")
        .body(BoxBody::default())
        .expect("request");

    let res = router.handle(req).await.expect("handle");
    let hyper_res: hyper::Response<crate::types::BoxBody> = res.into();

    assert_eq!(hyper_res.status(), http::StatusCode::OK);
    // CORS headers must NOT be present at the router level (avoid doubling).
    assert!(hyper_res.headers().get("Access-Control-Allow-Origin").is_none());
}

#[tokio::test]
async fn test_no_cors_when_not_configured() {
    let mut router = Router::new();
    router.get("/test", || async { Ok(ToxiResponse::text("ok")) });

    let req = http::Request::builder()
        .method(Method::GET)
        .uri("/test")
        .body(BoxBody::default())
        .expect("request");

    let res = router.handle(req).await.expect("handle");
    let hyper_res: hyper::Response<crate::types::BoxBody> = res.into();
    
    // Should NOT have CORS headers
    let headers = hyper_res.headers();
    assert!(headers.get("Access-Control-Allow-Origin").is_none());
    assert!(headers.get("Access-Control-Allow-Methods").is_none());
}

// --- request body limits -------------------------------------------------

use crate::extract::Body;

fn sized_body(bytes: usize) -> BoxBody {
    use http_body_util::{BodyExt, Full};
    Full::new(bytes::Bytes::from(vec![b'x'; bytes]))
        .map_err(|e: std::convert::Infallible| match e {})
        .boxed()
}

async fn post_with_limit(limit: Option<usize>, declared: Option<usize>, actual: usize) -> Result<ToxiResponse> {
    async fn sink(Body(body): Body<Vec<u8>>) -> Result<ToxiResponse> {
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
