//! Following redirects, over real sockets.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

type Seen = Arc<Mutex<Vec<String>>>;

/// A server that answers each request with `reply(request)` and keeps
/// every request it got, head and body, lowercased.
async fn serve(reply: impl Fn(&str) -> String + Send + Sync + 'static) -> (SocketAddr, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen: Seen = Arc::default();
    let log = seen.clone();
    let reply = Arc::new(reply);
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let log = log.clone();
            let reply = reply.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16 * 1024];
                let mut got = 0;
                // the head, then whatever content-length says is left
                loop {
                    let n = sock.read(&mut buf[got..]).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    got += n;
                    let text = String::from_utf8_lossy(&buf[..got]).to_ascii_lowercase();
                    if let Some(end) = text.find("\r\n\r\n") {
                        let len = text
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if got >= end + 4 + len {
                            break;
                        }
                    }
                }
                let text = String::from_utf8_lossy(&buf[..got]).to_ascii_lowercase();
                let answer = reply(&text);
                log.lock().unwrap().push(text);
                let _ = sock.write_all(answer.as_bytes()).await;
            });
        }
    });
    (addr, seen)
}

fn moved(code: u16, to: &str) -> String {
    format!("HTTP/1.1 {code} Moved\r\nlocation: {to}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
}

fn ok(body: &str) -> String {
    format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len())
}

/// `/a` sends you to `to`, everything else answers with its path.
async fn bouncer(code: u16, to: String) -> (SocketAddr, Seen) {
    serve(move |req| {
        let path = req.split_whitespace().nth(1).unwrap_or_default().to_string();
        if path == "/a" {
            moved(code, &to)
        } else {
            ok(&path)
        }
    })
    .await
}

#[tokio::test]
async fn redirects_are_not_followed_unless_asked() {
    let (addr, _) = bouncer(302, "/b".into()).await;
    let res = Client::new().unwrap().get(&format!("http://{addr}/a")).send().await.unwrap();
    assert_eq!(res.status(), 302);
}

#[tokio::test]
async fn a_policy_follows_a_relative_location() {
    let (addr, _) = bouncer(302, "/b".into()).await;
    let client = Client::builder().redirect(RedirectPolicy::follow(5)).build().unwrap();
    let res = client.get(&format!("http://{addr}/a")).send().await.unwrap();
    assert_eq!(res.status(), 200);
    assert!(res.url().ends_with("/b"), "{}", res.url());
    assert_eq!(res.text().await.unwrap(), "/b");
}

#[tokio::test]
async fn past_the_limit_the_last_redirect_comes_back() {
    let (addr, seen) = serve(|req| {
        let n: u32 = req.split_whitespace().nth(1).unwrap()[1..].parse().unwrap();
        moved(302, &format!("/{}", n + 1))
    })
    .await;
    let client = Client::builder().redirect(RedirectPolicy::follow(2)).build().unwrap();
    let res = client.get(&format!("http://{addr}/0")).send().await.unwrap();
    assert_eq!(res.status(), 302);
    assert_eq!(seen.lock().unwrap().len(), 3, "the first call and two hops");
}

#[tokio::test]
async fn credentials_stay_on_the_origin_that_was_given_them() {
    let (other, other_seen) = serve(|_| ok("there")).await;
    let (addr, seen) = bouncer(302, format!("http://{other}/landing")).await;
    let client = Client::builder()
        .redirect(RedirectPolicy::follow(3))
        .default_header(http::header::PROXY_AUTHORIZATION, "Basic eA==".parse().unwrap())
        .build()
        .unwrap();
    let res = client
        .get(&format!("http://{addr}/a"))
        .bearer("secret")
        .header("cookie", "session=1")
        .header("x-request-id", "r1")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    let first = seen.lock().unwrap()[0].clone();
    assert!(first.contains("authorization: bearer secret"), "{first}");
    let hop = other_seen.lock().unwrap()[0].clone();
    assert!(!hop.contains("authorization"), "{hop}");
    assert!(!hop.contains("cookie"), "{hop}");
    assert!(hop.contains("x-request-id: r1"), "{hop}");

    // same origin keeps them
    let (addr, seen) = bouncer(302, "/b".into()).await;
    client.get(&format!("http://{addr}/a")).bearer("secret").send().await.unwrap();
    assert!(seen.lock().unwrap()[1].contains("authorization: bearer secret"));
}

#[tokio::test]
async fn see_other_turns_a_post_into_a_get_and_307_keeps_it() {
    let client = Client::builder().redirect(RedirectPolicy::follow(3)).build().unwrap();

    let (addr, seen) = bouncer(303, "/b".into()).await;
    client.post(&format!("http://{addr}/a")).body("payload").send().await.unwrap();
    let hop = seen.lock().unwrap()[1].clone();
    assert!(hop.starts_with("get /b"), "{hop}");
    assert!(!hop.contains("payload"), "{hop}");

    let (addr, seen) = bouncer(307, "/b".into()).await;
    client.post(&format!("http://{addr}/a")).body("payload").send().await.unwrap();
    let hop = seen.lock().unwrap()[1].clone();
    assert!(hop.starts_with("post /b"), "{hop}");
    assert!(hop.ends_with("payload"), "{hop}");
}

#[tokio::test]
async fn a_scheme_change_is_followed_only_when_allowed() {
    let (addr, _) = bouncer(302, "https://127.0.0.1:1/b".into()).await;
    let client = Client::builder().redirect(RedirectPolicy::follow(3)).build().unwrap();
    let res = client.get(&format!("http://{addr}/a")).send().await.unwrap();
    assert_eq!(res.status(), 302, "same scheme only by default");

    let client = Client::builder()
        .redirect(RedirectPolicy::follow(3).any_scheme())
        .connect_timeout(std::time::Duration::from_millis(300))
        .build()
        .unwrap();
    let err = client.get(&format!("http://{addr}/a")).send().await.unwrap_err();
    assert!(err.is_connect(), "it went for the https url: {err}");
}

#[test]
fn locations_resolve_against_the_url_they_came_from() {
    let base: Uri = "http://a.example:8080/x/y?q=1".parse().unwrap();
    let r = |l: &str| super::redirect::resolve(&base, l).unwrap().to_string();
    assert_eq!(r("/b?c=2"), "http://a.example:8080/b?c=2");
    assert_eq!(r("z"), "http://a.example:8080/x/z");
    assert_eq!(r("//b.example/p"), "http://b.example/p");
    assert_eq!(r("https://c.example/"), "https://c.example/");
    assert!(super::redirect::resolve(&base, "ftp://x/").is_none());
}
