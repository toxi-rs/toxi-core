//! The port 80 listener HTTP-01 needs. Answers challenge tokens and sends
//! everything else to https.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

use super::resolver::Resolver;
use crate::error::{Error, Result};

const PREFIX: &str = "/.well-known/acme-challenge/";

pub(crate) fn bind(addr: SocketAddr) -> Result<std::net::TcpListener> {
    let listener = std::net::TcpListener::bind(addr)
        .map_err(|e| Error::InternalServerError(format!("acme: http-01 listener on {addr}: {e}")))?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

pub(crate) async fn serve(listener: std::net::TcpListener, resolver: Arc<Resolver>) {
    let listener = match TcpListener::from_std(listener) {
        Ok(l) => l,
        Err(e) => {
            log::error!("acme: http-01 listener: {e}");
            return;
        }
    };
    loop {
        let Ok((stream, _)) = listener.accept().await else { continue };
        let resolver = resolver.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req| {
                let resolver = resolver.clone();
                async move { Ok::<_, Infallible>(answer(&req, &resolver)) }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

fn answer(req: &Request<Incoming>, resolver: &Resolver) -> Response<Full<Bytes>> {
    let path = req.uri().path();
    if let Some(token) = path.strip_prefix(PREFIX) {
        return match resolver.http_token(token) {
            Some(key_auth) => Response::builder()
                .header("content-type", "application/octet-stream")
                .body(Full::new(Bytes::from(key_auth)))
                .unwrap_or_default(),
            None => status(StatusCode::NOT_FOUND),
        };
    }
    let host = req
        .headers()
        .get(http::header::HOST)
        .and_then(|h| h.to_str().ok())
        .map(strip_port);
    match host {
        Some(host) => {
            let target = req.uri().path_and_query().map(|p| p.as_str()).unwrap_or("/");
            Response::builder()
                .status(StatusCode::PERMANENT_REDIRECT)
                .header(http::header::LOCATION, format!("https://{host}{target}"))
                .body(Full::default())
                .unwrap_or_default()
        }
        None => status(StatusCode::BAD_REQUEST),
    }
}

fn strip_port(host: &str) -> String {
    match host.rfind(':') {
        // "[::1]" has colons and no port
        Some(i) if !host[i..].contains(']') => host[..i].to_string(),
        _ => host.to_string(),
    }
}

fn status(code: StatusCode) -> Response<Full<Bytes>> {
    let mut res = Response::new(Full::default());
    *res.status_mut() = code;
    res
}
