//! The gRPC client against a real server over a real socket: TLS, the
//! three streaming shapes, server reflection, and the trace id that goes
//! with them.
//!
//! The TLS half needs `battletest/make-certs.sh` to have been run; it skips
//! itself when the certificate is not there.
#![cfg(feature = "grpc")]

use std::time::Duration;

use futures_util::StreamExt;
use http::HeaderMap;
use toxi_core::error::Result;
use toxi_core::grpc::reflection::{MessageRequest, MessageResponse, ServerReflectionRequest};
use toxi_core::grpc::{self, reflection, GrpcClient, GrpcContext, GrpcStream, ServerReflection};
use toxi_core::server::HttpVersion;
use toxi_core::tls::{ClientTls, SecureServer, TlsConfig};
use toxi_core::{Router, Server};

const DESCRIPTOR_SET: &[u8] = include_bytes!("grpc_wire/shop.pb");

const GET_ITEM: &str = "/shop.Catalog/GetItem";
const WATCH: &str = "/shop.Catalog/Watch";
const BULK: &str = "/shop.Catalog/Bulk";
const CHAT: &str = "/shop.Catalog/Chat";

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(string, tag = "1")]
    sku: String,
    #[prost(int32, tag = "2")]
    count: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Item {
    #[prost(string, tag = "1")]
    sku: String,
    #[prost(int32, tag = "2")]
    n: i32,
    #[prost(string, tag = "3")]
    traceparent: String,
}

fn catalog() -> Router {
    let mut router = Router::new();

    router.post(
        GET_ITEM,
        grpc::unary_ctx(|ctx: GrpcContext, req: Ask| async move {
            Result::Ok(Item {
                sku: req.sku,
                n: req.count,
                traceparent: ctx.get("traceparent").unwrap_or_default().to_string(),
            })
        }),
    );

    router.post(
        WATCH,
        grpc::server_stream(|ctx: GrpcContext, req: Ask| {
            let seen = ctx.get("traceparent").unwrap_or_default().to_string();
            futures_util::stream::iter((0..req.count).map(move |n| {
                Result::Ok(Item {
                    sku: req.sku.clone(),
                    n,
                    traceparent: seen.clone(),
                })
            }))
        }),
    );

    router.post(
        BULK,
        grpc::client_stream(|_ctx: GrpcContext, mut asks: GrpcStream<Ask>| async move {
            let mut total = 0;
            let mut last = String::new();
            while let Some(ask) = asks.next().await {
                let ask = ask?;
                total += ask.count;
                last = ask.sku;
            }
            Result::Ok(Item {
                sku: last,
                n: total,
                traceparent: String::new(),
            })
        }),
    );

    router.post(
        CHAT,
        grpc::bidi_stream(|_ctx: GrpcContext, asks: GrpcStream<Ask>| {
            asks.map(|ask| {
                ask.map(|ask| Item {
                    sku: ask.sku,
                    n: ask.count * 2,
                    traceparent: String::new(),
                })
            })
        }),
    );

    let reflection = ServerReflection::from_descriptor_set(DESCRIPTOR_SET).unwrap();
    router.post(reflection::INFO, reflection.handler());
    router.post(reflection::INFO_V1ALPHA, reflection.handler());

    router
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

async fn wait_for(port: u16) {
    for _ in 0..300 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing listening on {port}");
}

async fn serve_cleartext() -> u16 {
    let port = free_port();
    tokio::spawn(async move {
        let _ = Server::new(catalog())
            .with_http_version(HttpVersion::Auto)
            .workers(1)
            .listen(format!("127.0.0.1:{port}").as_str())
            .await;
    });
    wait_for(port).await;
    port
}

fn certs_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("battletest/certs")
}

fn have_certs() -> bool {
    certs_dir().join("cert.pem").exists() && certs_dir().join("ca.pem").exists()
}

async fn serve_tls() -> u16 {
    let port = free_port();
    let dir = certs_dir();
    let tls = TlsConfig::new(
        dir.join("cert.pem").display().to_string(),
        dir.join("key.pem").display().to_string(),
    );
    let server: SecureServer<Router> = SecureServer::new(catalog())
        .with_tls(tls)
        .with_http_version(HttpVersion::Auto)
        .with_workers(1);
    tokio::spawn(async move {
        let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let _ = server.listen(addr).await;
    });
    wait_for(port).await;
    port
}

fn tls_client(port: u16) -> GrpcClient {
    let ca = certs_dir().join("ca.pem");
    GrpcClient::new(format!("https://127.0.0.1:{port}"))
        .unwrap()
        .with_tls(
            ClientTls::new()
                .private_roots_only()
                .root_ca_pem(ca)
                .unwrap(),
        )
        .unwrap()
        // the certificate names localhost, the socket is an address
        .server_name("localhost")
        .unwrap()
        .timeout(Duration::from_secs(10))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unary_call_goes_over_tls() {
    if !have_certs() {
        eprintln!("skipped: run battletest/make-certs.sh");
        return;
    }
    let port = serve_tls().await;
    let client = tls_client(port);
    assert!(client.is_tls());

    let item: Item = client
        .unary(
            GET_ITEM,
            &Ask {
                sku: "widget".into(),
                count: 7,
            },
        )
        .await
        .unwrap();
    assert_eq!(item.sku, "widget");
    assert_eq!(item.n, 7);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cleartext_is_refused_when_the_client_speaks_tls() {
    let port = serve_cleartext().await;
    let ca = certs_dir().join("ca.pem");
    if !have_certs() {
        eprintln!("skipped: run battletest/make-certs.sh");
        return;
    }
    let client = GrpcClient::new(format!("https://127.0.0.1:{port}"))
        .unwrap()
        .with_tls(ClientTls::new().private_roots_only().root_ca_pem(ca).unwrap())
        .unwrap()
        .server_name("localhost")
        .unwrap()
        .timeout(Duration::from_secs(5));

    let err = client
        .unary::<Ask, Item>(
            GET_ITEM,
            &Ask {
                sku: "widget".into(),
                count: 1,
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().to_lowercase().contains("tls"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_stream_arrives_message_by_message() {
    let port = serve_cleartext().await;
    let client = GrpcClient::new(format!("127.0.0.1:{port}")).unwrap();

    let stream: GrpcStream<Item> = client
        .server_stream(
            WATCH,
            &Ask {
                sku: "widget".into(),
                count: 2000,
            },
        )
        .await
        .unwrap();

    let items = stream.collect_all().await.unwrap();
    assert_eq!(items.len(), 2000);
    assert_eq!(items[0].n, 0);
    assert_eq!(items[1999].n, 1999);
    assert!(items.iter().all(|i| i.sku == "widget"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_stream_is_read_to_the_end_before_the_one_reply() {
    let port = serve_cleartext().await;
    let client = GrpcClient::new(format!("127.0.0.1:{port}")).unwrap();

    let (sink, mut replies) = client.bidi::<Ask, Item>(BULK).await.unwrap();
    for n in 1..=500 {
        sink.send(&Ask {
            sku: format!("sku-{n}"),
            count: n,
        })
        .await
        .unwrap();
    }
    sink.finish();

    let reply = replies.next().await.unwrap().unwrap();
    assert_eq!(reply.n, (1..=500).sum::<i32>());
    assert_eq!(reply.sku, "sku-500");
    assert!(replies.next().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bidi_call_answers_each_message_without_waiting_for_the_last() {
    let port = serve_cleartext().await;
    let client = GrpcClient::new(format!("127.0.0.1:{port}")).unwrap();

    let (sink, mut replies) = client.bidi::<Ask, Item>(CHAT).await.unwrap();
    for n in 1..=5 {
        sink.send(&Ask {
            sku: format!("sku-{n}"),
            count: n,
        })
        .await
        .unwrap();
        // the reply comes back while the request stream is still open
        let reply = tokio::time::timeout(Duration::from_secs(5), replies.next())
            .await
            .unwrap_or_else(|_| panic!("no reply to message {n} while still sending"))
            .unwrap()
            .unwrap();
        assert_eq!(reply.n, n * 2);
    }
    sink.finish();
    assert!(replies.next().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streaming_works_over_tls_too() {
    if !have_certs() {
        eprintln!("skipped: run battletest/make-certs.sh");
        return;
    }
    let port = serve_tls().await;
    let client = tls_client(port);

    let stream: GrpcStream<Item> = client
        .server_stream(
            WATCH,
            &Ask {
                sku: "widget".into(),
                count: 100,
            },
        )
        .await
        .unwrap();
    assert_eq!(stream.collect_all().await.unwrap().len(), 100);

    let (sink, mut replies) = client.bidi::<Ask, Item>(CHAT).await.unwrap();
    sink.send(&Ask {
        sku: "a".into(),
        count: 21,
    })
    .await
    .unwrap();
    assert_eq!(replies.next().await.unwrap().unwrap().n, 42);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reflection_lists_the_services_and_hands_over_the_descriptors() {
    let port = serve_cleartext().await;
    let client = GrpcClient::new(format!("127.0.0.1:{port}")).unwrap();

    let (sink, mut replies) = client
        .bidi::<ServerReflectionRequest, toxi_core::grpc::reflection::ServerReflectionResponse>(
            reflection::INFO,
        )
        .await
        .unwrap();

    sink.send(&ServerReflectionRequest {
        host: String::new(),
        message_request: Some(MessageRequest::ListServices(String::new())),
    })
    .await
    .unwrap();

    let listed = replies.next().await.unwrap().unwrap();
    match listed.message_response.unwrap() {
        MessageResponse::ListServicesResponse(list) => {
            let names: Vec<_> = list.service.into_iter().map(|s| s.name).collect();
            assert_eq!(names, vec!["shop.Catalog".to_string()]);
        }
        other => panic!("{other:?} is not a service list"),
    }

    // the same connection, a second request on the same stream
    sink.send(&ServerReflectionRequest {
        host: String::new(),
        message_request: Some(MessageRequest::FileContainingSymbol(
            "shop.Catalog.GetItem".into(),
        )),
    })
    .await
    .unwrap();

    let found = replies.next().await.unwrap().unwrap();
    match found.message_response.unwrap() {
        MessageResponse::FileDescriptorResponse(files) => {
            assert_eq!(files.file_descriptor_proto.len(), 1);
            // byte for byte what protoc wrote
            assert!(DESCRIPTOR_SET
                .windows(files.file_descriptor_proto[0].len())
                .any(|w| w == files.file_descriptor_proto[0]));
        }
        other => panic!("{other:?} is not a descriptor"),
    }

    sink.send(&ServerReflectionRequest {
        host: String::new(),
        message_request: Some(MessageRequest::FileContainingSymbol("shop.Nope".into())),
    })
    .await
    .unwrap();
    let missing = replies.next().await.unwrap().unwrap();
    assert!(matches!(
        missing.message_response.unwrap(),
        MessageResponse::ErrorResponse(_)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_older_reflection_package_answers_the_same_way() {
    let port = serve_cleartext().await;
    let client = GrpcClient::new(format!("127.0.0.1:{port}")).unwrap();

    let (sink, mut replies) = client
        .bidi::<ServerReflectionRequest, toxi_core::grpc::reflection::ServerReflectionResponse>(
            reflection::INFO_V1ALPHA,
        )
        .await
        .unwrap();
    sink.send(&ServerReflectionRequest {
        host: String::new(),
        message_request: Some(MessageRequest::ListServices(String::new())),
    })
    .await
    .unwrap();

    match replies.next().await.unwrap().unwrap().message_response.unwrap() {
        MessageResponse::ListServicesResponse(list) => {
            assert_eq!(list.service.len(), 1);
            assert_eq!(list.service[0].name, "shop.Catalog");
        }
        other => panic!("{other:?} is not a service list"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_with_no_inbound_trace_still_reaches_the_server_with_one() {
    let port = serve_cleartext().await;
    let client = GrpcClient::new(format!("127.0.0.1:{port}")).unwrap();

    // nothing in front of this call, so the hop mints its own
    let item: Item = client
        .unary(
            GET_ITEM,
            &Ask {
                sku: "widget".into(),
                count: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(item.traceparent.len(), 55, "{:?}", item.traceparent);

    // and a caller that already has a trace keeps its trace id
    let ctx = GrpcContext::from_headers(&{
        let mut h = HeaderMap::new();
        h.insert(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                .parse()
                .unwrap(),
        );
        h
    });
    let item: Item = client
        .unary_with(
            GET_ITEM,
            &Ask {
                sku: "widget".into(),
                count: 1,
            },
            &ctx.outgoing(),
        )
        .await
        .unwrap();
    assert!(
        item.traceparent
            .starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-"),
        "{:?}",
        item.traceparent
    );
    assert!(!item.traceparent.contains("00f067aa0ba902b7"));
}
