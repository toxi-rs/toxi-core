//! Automatic HTTPS, end to end.
//!
//! The first test needs nothing but tests/certs. The Pebble ones issue
//! real certificates and run when these are set:
//!
//! - `TOXI_PEBBLE_DIRECTORY`, e.g. `https://localhost:14000/dir`
//! - `TOXI_PEBBLE_CA`, the CA behind Pebble's own HTTPS (pebble.minica.pem)
//! - `TOXI_PEBBLE_ROOTS`, the management roots URL, e.g.
//!   `https://localhost:15000/roots/0`
//!
//! Pebble must resolve every name to 127.0.0.1 (pebble-challtestsrv with
//! `-defaultIPv4 127.0.0.1`) and validate TLS-ALPN-01 on 5001 and
//! HTTP-01 on 5002, its defaults.

#![cfg(feature = "acme")]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use toxi_core::tls::{AutoTls, SecureServer};

async fn hello() -> toxi_core::Result<toxi_core::Response> {
    Ok(toxi_core::Response::text("hi"))
}

fn router() -> toxi_core::Router {
    let mut router = toxi_core::Router::new();
    router.get("/", hello);
    router
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("toxi-acme-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn free_port() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

fn serve(auto: AutoTls, addr: SocketAddr) -> tokio::task::JoinHandle<toxi_core::Result<()>> {
    tokio::spawn(SecureServer::new(router()).with_workers(1).auto_tls(auto).listen(addr))
}

/// GET / with `name` pinned to `addr`, trusting only `root_pem`.
async fn get(name: &str, addr: SocketAddr, root_pem: &[u8]) -> Result<String, String> {
    let root = reqwest::Certificate::from_pem(root_pem).map_err(|e| e.to_string())?;
    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .tls_built_in_root_certs(false)
        .add_root_certificate(root)
        .resolve(name, addr)
        .build()
        .map_err(|e| e.to_string())?;
    let res = client
        .get(format!("https://{name}:{}/", addr.port()))
        .send()
        .await
        .map_err(|e| format!("{e:?}"))?;
    res.text().await.map_err(|e| e.to_string())
}

async fn until<F: FnMut() -> bool>(limit: Duration, mut done: F) -> bool {
    let start = Instant::now();
    while start.elapsed() < limit {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    done()
}

#[tokio::test]
async fn a_cached_certificate_keeps_serving_while_renewal_fails() {
    let certs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/certs");
    let (Ok(cert), Ok(key), Ok(ca)) = (
        std::fs::read(certs.join("cert.pem")),
        std::fs::read(certs.join("key.pem")),
        std::fs::read(certs.join("ca.pem")),
    ) else {
        eprintln!("skipping: run tests/certs/make-certs.sh");
        return;
    };

    // nothing listens on port 9, so every renewal attempt fails
    let cache = scratch("cached");
    let folder = cache.join("127.0.0.1_9");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("localhost.pem"), [key, cert].concat()).unwrap();

    let auto = AutoTls::new(["localhost"])
        .directory("https://127.0.0.1:9/directory")
        .cache_dir(&cache)
        .renew_before(Duration::from_secs(100 * 365 * 86_400));
    let addr = free_port();
    let server = serve(auto.clone(), addr);

    let mut answer = Err(String::new());
    for _ in 0..50 {
        answer = get("localhost", addr, &ca).await;
        if answer.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(answer.as_deref(), Ok("hi"));
    assert!(auto.expires_at().is_some());

    // after the failed attempt the same certificate is still served
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(get("localhost", addr, &ca).await.as_deref(), Ok("hi"));

    server.abort();
    let _ = std::fs::remove_dir_all(cache);
}

struct Pebble {
    directory: String,
    ca: PathBuf,
    roots: String,
}

fn pebble() -> Option<Pebble> {
    Some(Pebble {
        directory: std::env::var("TOXI_PEBBLE_DIRECTORY").ok()?,
        ca: std::env::var("TOXI_PEBBLE_CA").ok()?.into(),
        roots: std::env::var("TOXI_PEBBLE_ROOTS").ok()?,
    })
}

/// The root Pebble signs issued certificates with. It changes every time
/// Pebble starts, so it is fetched rather than kept.
async fn issuing_root(p: &Pebble) -> Vec<u8> {
    let ca = reqwest::Certificate::from_pem(&std::fs::read(&p.ca).unwrap()).unwrap();
    let client = reqwest::Client::builder().use_rustls_tls().add_root_certificate(ca).build().unwrap();
    client.get(&p.roots).send().await.unwrap().bytes().await.unwrap().to_vec()
}

fn configured(p: &Pebble, domain: &str, cache: &Path) -> AutoTls {
    AutoTls::new([domain])
        .contact("admin@example.com")
        .directory(&p.directory)
        .directory_ca(&p.ca)
        .cache_dir(cache)
}

#[tokio::test]
async fn pebble_issues_over_tls_alpn_then_restarts_from_cache_then_renews() {
    let Some(p) = pebble() else {
        eprintln!("skipping: TOXI_PEBBLE_DIRECTORY not set");
        return;
    };
    let domain = "alpn.toxi.test";
    let cache = scratch("alpn");
    let addr: SocketAddr = "127.0.0.1:5001".parse().unwrap();

    // first start: nothing cached, a real order
    let auto = configured(&p, domain, &cache);
    let server = serve(auto.clone(), addr);
    assert!(until(Duration::from_secs(90), || auto.expires_at().is_some()).await, "no certificate issued");
    let root = issuing_root(&p).await;
    assert_eq!(get(domain, addr, &root).await.as_deref(), Ok("hi"));
    let first = auto.certificate_chain().unwrap();
    server.abort();
    drop(auto);
    tokio::time::sleep(Duration::from_millis(200)).await;

    // restart: the cached certificate is up before any order could finish
    let auto = configured(&p, domain, &cache);
    let server = serve(auto.clone(), addr);
    assert!(until(Duration::from_secs(2), || auto.certificate_chain().is_some()).await);
    assert_eq!(auto.certificate_chain().unwrap()[0], first[0], "a restart ordered again");
    assert_eq!(get(domain, addr, &root).await.as_deref(), Ok("hi"));
    server.abort();
    drop(auto);
    tokio::time::sleep(Duration::from_millis(200)).await;

    // renewal: every certificate counts as due, so a new one replaces it
    // under a running server
    let auto = configured(&p, domain, &cache)
        .renew_before(Duration::from_secs(100 * 365 * 86_400))
        .check_interval(Duration::from_secs(1));
    let server = serve(auto.clone(), addr);
    let renewed = until(Duration::from_secs(90), || {
        auto.certificate_chain().is_some_and(|c| c[0] != first[0])
    })
    .await;
    assert!(renewed, "no renewal happened");
    assert_eq!(get(domain, addr, &root).await.as_deref(), Ok("hi"));
    server.abort();
    let _ = std::fs::remove_dir_all(cache);
}

#[tokio::test]
async fn pebble_issues_over_http01() {
    let Some(p) = pebble() else { return };
    let domain = "http.toxi.test";
    let cache = scratch("http01");
    let addr = free_port();

    let auto = configured(&p, domain, &cache).http01("127.0.0.1:5002".parse().unwrap());
    let server = serve(auto.clone(), addr);
    assert!(until(Duration::from_secs(90), || auto.expires_at().is_some()).await, "no certificate issued");
    let root = issuing_root(&p).await;
    assert_eq!(get(domain, addr, &root).await.as_deref(), Ok("hi"));

    // the challenge listener sends everything else to https
    let res = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
        .get("http://127.0.0.1:5002/some/page?q=1")
        .header("host", domain)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 308);
    assert_eq!(res.headers()["location"], format!("https://{domain}/some/page?q=1"));

    server.abort();
    let _ = std::fs::remove_dir_all(cache);
}
