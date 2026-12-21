//! Two gRPC hops on real sockets: does a deadline set at the edge reach the
//! service behind the service, and does the health check answer.
#![cfg(feature = "grpc")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::HeaderMap;
use toxi_core::error::{Error, Result};
use toxi_core::grpc::{self, health, GrpcClient, GrpcContext};
use toxi_core::server::HttpVersion;
use toxi_core::{Router, Server};

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(string, tag = "1")]
    sku: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    #[prost(string, tag = "1")]
    sku: String,
    #[prost(string, tag = "2")]
    seen_request_id: String,
    #[prost(string, tag = "3")]
    seen_timeout: String,
}

const GET_ITEM: &str = "/shop.Catalog/GetItem";
const GET_ORDER: &str = "/shop.Orders/GetOrder";

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn spawn(router: Router, port: u16) {
    tokio::spawn(async move {
        let _ = Server::new(router)
            .with_http_version(HttpVersion::Auto)
            .workers(1)
            .listen(format!("127.0.0.1:{port}").as_str())
            .await;
    });
}

async fn wait_for(port: u16) {
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing listening on {port}");
}

/// catalog: slow on purpose, and records whether it ran to completion.
fn catalog(port: u16, finished: Arc<AtomicBool>, work: Duration) -> HealthHandles {
    let registry = health::HealthRegistry::new();
    registry.set_serving("shop.Catalog");

    let mut router = Router::new();
    router.post(health::CHECK, registry.handler());
    router.post(
        GET_ITEM,
        grpc::unary_ctx(move |ctx: GrpcContext, req: Ask| {
            let finished = finished.clone();
            async move {
                tokio::time::sleep(work).await;
                finished.store(true, Ordering::SeqCst);
                Result::Ok(Reply {
                    sku: req.sku,
                    seen_request_id: ctx.get("x-request-id").unwrap_or_default().to_string(),
                    seen_timeout: ctx.get("grpc-timeout").unwrap_or_default().to_string(),
                })
            }
        }),
    );
    spawn(router, port);
    HealthHandles { registry }
}

struct HealthHandles {
    registry: health::HealthRegistry,
}

/// orders: one hop in front of catalog, forwarding whatever it was given.
fn orders(port: u16, catalog_port: u16) {
    let catalog = GrpcClient::new(format!("127.0.0.1:{catalog_port}"))
        .unwrap()
        .timeout(Duration::from_secs(30));

    let mut router = Router::new();
    router.post(
        GET_ORDER,
        grpc::unary_ctx(move |ctx: GrpcContext, req: Ask| {
            let catalog = catalog.clone();
            async move {
                let item: Reply = catalog.unary_with(GET_ITEM, &req, &ctx.outgoing()).await?;
                Result::Ok(item)
            }
        }),
    );
    spawn(router, port);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_deadline_reaches_the_service_two_hops_in_and_is_smaller_there() {
    let catalog_port = free_port();
    let orders_port = free_port();
    let finished = Arc::new(AtomicBool::new(false));

    catalog(catalog_port, finished.clone(), Duration::from_millis(20));
    orders(orders_port, catalog_port);
    wait_for(catalog_port).await;
    wait_for(orders_port).await;

    let edge = GrpcClient::new(format!("127.0.0.1:{orders_port}"))
        .unwrap()
        .timeout(Duration::from_millis(2000));

    let reply: Reply = edge
        .unary(
            GET_ORDER,
            &Ask {
                sku: "widget-1".into(),
            },
        )
        .await
        .unwrap();

    // catalog is two hops from the caller and still knows when the caller
    // stops waiting.
    let seen = grpc::parse_timeout(&reply.seen_timeout)
        .unwrap_or_else(|| panic!("catalog saw grpc-timeout {:?}", reply.seen_timeout));
    assert!(
        seen <= Duration::from_millis(2000),
        "the deadline grew on the way: {seen:?}"
    );
    assert!(
        seen > Duration::from_millis(500),
        "the deadline shrank far more than the hop cost: {seen:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_that_gives_up_does_not_leave_work_running_behind_it() {
    let catalog_port = free_port();
    let orders_port = free_port();
    let finished = Arc::new(AtomicBool::new(false));

    // catalog takes 1.5s; the caller gives the whole chain 300ms.
    catalog(catalog_port, finished.clone(), Duration::from_millis(1500));
    orders(orders_port, catalog_port);
    wait_for(catalog_port).await;
    wait_for(orders_port).await;

    let edge = GrpcClient::new(format!("127.0.0.1:{orders_port}"))
        .unwrap()
        .timeout(Duration::from_millis(300));

    let started = Instant::now();
    let mut metadata = HeaderMap::new();
    metadata.insert("x-request-id", "deadline-test".parse().unwrap());
    let err = edge
        .unary_with::<Ask, Reply>(
            GET_ORDER,
            &Ask {
                sku: "widget-1".into(),
            },
            &metadata,
        )
        .await
        .unwrap_err();

    assert!(
        started.elapsed() < Duration::from_millis(900),
        "the edge waited {:?}",
        started.elapsed()
    );
    assert!(matches!(err, Error::ServiceUnavailable(_)), "{err:?}");

    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(
        !finished.load(Ordering::SeqCst),
        "catalog ran to completion after the caller gave up"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metadata_and_a_comfortable_deadline_both_make_it_across_two_hops() {
    let catalog_port = free_port();
    let orders_port = free_port();
    let finished = Arc::new(AtomicBool::new(false));

    catalog(catalog_port, finished.clone(), Duration::from_millis(10));
    orders(orders_port, catalog_port);
    wait_for(catalog_port).await;
    wait_for(orders_port).await;

    let edge = GrpcClient::new(format!("127.0.0.1:{orders_port}"))
        .unwrap()
        .timeout(Duration::from_secs(5));

    let mut metadata = HeaderMap::new();
    metadata.insert("x-request-id", "rid-42".parse().unwrap());
    let reply: Reply = edge
        .unary_with(
            GET_ORDER,
            &Ask {
                sku: "widget-1".into(),
            },
            &metadata,
        )
        .await
        .unwrap();

    assert_eq!(reply.sku, "widget-1");
    assert_eq!(reply.seen_request_id, "rid-42");
    assert!(finished.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_health_check_answers_and_follows_a_drain() {
    let catalog_port = free_port();
    let finished = Arc::new(AtomicBool::new(false));
    let handles = catalog(catalog_port, finished, Duration::from_millis(1));
    wait_for(catalog_port).await;

    let client = GrpcClient::new(format!("127.0.0.1:{catalog_port}"))
        .unwrap()
        .timeout(Duration::from_secs(5));

    assert!(client.health_check("shop.Catalog").await.unwrap().is_serving());
    assert!(client.health_check("").await.unwrap().is_serving());

    handles.registry.set_all_not_serving();
    assert_eq!(
        client.health_check("shop.Catalog").await.unwrap(),
        health::ServingStatus::NotServing
    );

    // An unregistered name is an error, not a healthy answer.
    assert!(client.health_check("shop.Nope").await.is_err());
}
