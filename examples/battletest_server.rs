//! Server under test for the shell-driven parts of the harness: h2spec,
//! EMFILE, slowloris. Configured entirely from the environment.
//!
//!   BT_ADDR       127.0.0.1:9300
//!   BT_VERSION    h1 | h2 | auto
//!   BT_WORKERS    1
//!   BT_BODY_LIMIT bytes, 0 for unlimited
//!   BT_MAX_CONNS  0 for unlimited
//!   BT_TLS        path to a directory holding cert.pem and key.pem

use serde::Deserialize;
use toxi_core::extract::Query;
use toxi_core::{HttpVersion, Response, Result, Router, Server};

#[derive(Deserialize)]
struct Spec {
    id: Option<u32>,
    size: Option<usize>,
}

async fn hello() -> Result<Response> {
    Ok(Response::text("Hello, World!"))
}

/// Reads the request body before answering. h2spec's 8.1 cases send a
/// follow-up HEADERS frame on a stream it expects to still be open; a
/// handler that answers without reading the body makes hyper reset the
/// stream first, and h2 then ignores the follow-up by design, so the case
/// fails for a reason that has nothing to do with the check being tested.
async fn drain_then_hello(body: toxi_core::extract::RawBody<Vec<u8>>) -> Result<Response> {
    let _ = body.0.len();
    Ok(Response::text("Hello, World!"))
}

async fn blob(Query(spec): Query<Spec>) -> Result<Response> {
    let id = spec.id.unwrap_or(0);
    let size = spec.size.unwrap_or(16);
    let tag = format!("[{id}]");
    let mut out = String::with_capacity(size + tag.len());
    while out.len() + tag.len() <= size {
        out.push_str(&tag);
    }
    while out.len() < size {
        out.push('.');
    }
    Ok(Response::text(out))
}

async fn echo(body: toxi_core::extract::RawBody<Vec<u8>>) -> Result<Response> {
    Ok(Response::text(String::from_utf8_lossy(&body.0).to_string()))
}

fn routes() -> Router {
    let mut router = Router::new();
    router.get("/", hello);
    router.get("/hello", hello);
    router.get("/drain", drain_then_hello);
    router.post("/drain", drain_then_hello);
    router.get("/blob", blob);
    router.post("/echo", echo);
    router
}

fn env_usize(name: &str, fallback: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(fallback)
}

#[tokio::main]
async fn main() {
    let _ = env_logger::try_init();
    let addr = std::env::var("BT_ADDR").unwrap_or_else(|_| "127.0.0.1:9300".into());
    let version = match std::env::var("BT_VERSION").unwrap_or_else(|_| "h1".into()).as_str() {
        "h2" => HttpVersion::Http2,
        "auto" => HttpVersion::Auto,
        _ => HttpVersion::Http1,
    };

    let mut server = Server::new(routes())
        .workers(env_usize("BT_WORKERS", 1))
        .with_http_version(version)
        .with_body_limit(env_usize("BT_BODY_LIMIT", 10 * 1024 * 1024));
    let conns = env_usize("BT_MAX_CONNS", 0);
    if conns > 0 {
        server = server.max_connections(conns);
    }

    let addr: std::net::SocketAddr = addr.parse().expect("BT_ADDR");

    if let Ok(dir) = std::env::var("BT_TLS") {
        use toxi_core::tls::{SecureServer, TlsConfig};
        let dir = std::path::PathBuf::from(dir);
        let tls = TlsConfig::new(
            dir.join("cert.pem").display().to_string(),
            dir.join("key.pem").display().to_string(),
        );
        let secure = SecureServer::new(routes())
            .with_tls(tls)
            .with_http_version(version)
            .with_workers(env_usize("BT_WORKERS", 1));
        eprintln!("battletest server on {addr} (TLS, {version:?})");
        if let Err(e) = secure.listen(addr).await {
            eprintln!("server stopped: {e}");
            std::process::exit(1);
        }
        return;
    }

    eprintln!("battletest server on {addr} ({version:?})");
    if let Err(e) = server.listen(addr).await {
        eprintln!("server stopped: {e}");
        std::process::exit(1);
    }
}
