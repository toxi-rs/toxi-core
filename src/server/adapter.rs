//! Bridges hyper's body types to Toxi's, and stamps CORS headers on the way out.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tower_service::Service;

use crate::error::Error;
use crate::router::CorsConfig;
use crate::types::{ToxiRequest, ToxiResponse};

/// Adapter to convert `hyper::Request<Incoming>` to ToxiRequest
#[derive(Clone)]
pub struct BodyAdapter<S> {
    inner: S,
    cors: Option<Arc<ResolvedCors>>,
    // 0 means no limit. with_body_limit used to store a number that nothing
    // ever read, so every server accepted a body of any size.
    max_body_size: usize,
    body_idle: Option<std::time::Duration>,
    peer: Option<crate::tls::PeerIdentity>,
    peer_addr: Option<crate::PeerAddr>,
}

pub(crate) use super::cors::{CorsRequest, ResolvedCors};

impl<S> BodyAdapter<S> {
    /// Create a new `BodyAdapter` wrapping the given inner service.
    pub fn new(service: S) -> Self {
        Self {
            inner: service,
            cors: None,
            max_body_size: 0,
            body_idle: None,
            peer: None,
            peer_addr: None,
        }
    }

    /// Refuse request bodies larger than this. 0 means no limit.
    pub fn with_body_limit(mut self, max_bytes: usize) -> Self {
        self.max_body_size = max_bytes;
        self
    }

    /// Cut off a request body that stops arriving for this long. Unset
    /// means no idle limit.
    pub fn with_body_idle_timeout(mut self, idle: std::time::Duration) -> Self {
        self.body_idle = Some(idle);
        self
    }

    /// The client certificate this connection's handshake verified, put
    /// in every request's extensions. One per connection, not per
    /// request, because that is where the handshake is.
    pub fn with_peer_identity(mut self, peer: Option<crate::tls::PeerIdentity>) -> Self {
        self.peer = peer;
        self
    }

    /// The address of the connection's remote end, put in every request's
    /// extensions as a [`PeerAddr`](crate::PeerAddr).
    pub fn with_peer_addr(mut self, peer: Option<crate::PeerAddr>) -> Self {
        self.peer_addr = peer;
        self
    }

    /// Attach a CORS configuration to this adapter.
    pub fn with_cors(mut self, cors_config: Option<CorsConfig>) -> Self {
        self.cors = cors_config.as_ref().map(|c| Arc::new(ResolvedCors::resolve(c)));
        self
    }

}


impl<S> Service<hyper::Request<hyper::body::Incoming>> for BodyAdapter<S>
where
    S: Service<ToxiRequest> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Response: crate::service::IntoServiceResponse,
    S::Error: Into<crate::service::BoxError> + 'static,
{
    type Response = hyper::Response<crate::types::BoxBody>;
    type Error = Error;
    type Future = Pin<Box<dyn std::future::Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(crate::service::into_error)
    }

    fn call(&mut self, req: hyper::Request<hyper::body::Incoming>) -> Self::Future {
        // Case-insensitive byte comparison avoids allocating a lowercase
        // copy of the header value on every request.
        let is_ws_upgrade = req.headers().get(hyper::header::UPGRADE)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
            .unwrap_or(false);
        if is_ws_upgrade {
            log::info!("WebSocket upgrade: {} {}", req.method(), req.uri().path());
        }
            
        // Method and Uri are both Bytes-backed, so holding on to them for the
        // error path costs an atomic increment rather than an allocation.
        let method = req.method().clone();
        let uri = req.uri().clone();
        let max_body_size = self.max_body_size;
        let body_idle = self.body_idle;

        // hyper's body goes through as-is. it used to be boxed here, which
        // was an allocation on every request before anything happened.
        let mut req = req.map(crate::types::Body::incoming);
        if max_body_size > 0 {
            req.extensions_mut()
                .insert(crate::extract::BodyLimit(max_body_size));
        }
        if let Some(idle) = body_idle {
            req.extensions_mut().insert(crate::extract::BodyIdle(idle));
        }
        if let Some(peer) = &self.peer {
            req.extensions_mut().insert(peer.clone());
        }
        if let Some(addr) = &self.peer_addr {
            req.extensions_mut().insert(addr.clone());
        }
        let cors = self.cors.clone();
        let cors_req = cors.as_ref().map(|_| CorsRequest::from_headers(req.headers()));
        let fut = self.inner.call(req);

        Box::pin(async move {
            match fut.await {
                Ok(response) => {
                    use crate::service::IntoServiceResponse;
                    let mut hyper_response: hyper::Response<crate::types::BoxBody> =
                        response.into_service_response().into();
                    if let (Some(cors), Some(r)) = (&cors, &cors_req) {
                        cors.apply(hyper_response.headers_mut(), r);
                    }
                    Ok(hyper_response)
                },
                Err(error) => {
                    let error = crate::service::into_error(error);
                    log_failure(&method, &uri, &error);

                    // Whatever the protocol, a failure reads the same. This
                    // path used to answer an HTML page while the HTTP/1.1
                    // codec answered JSON for the same handler.
                    let mut error_response: hyper::Response<crate::types::BoxBody> =
                        ToxiResponse::from(error).into();
                    if let (Some(cors), Some(r)) = (&cors, &cors_req) {
                        cors.apply(error_response.headers_mut(), r);
                    }
                    Ok(error_response)
                }
            }
        })
    }
}

/// One line per failed request, with the whole source chain on it.
///
/// Without this a 500 reached the client and left nothing behind, so the only
/// way to find out what broke was to reproduce it.
pub(crate) fn log_failure(method: &http::Method, uri: &http::Uri, error: &Error) {
    if !error.is_server_error() {
        // The client got it wrong, and it already knows.
        log::debug!("{method} {} -> {} {error}", uri.path(), error.status_code().as_u16());
        return;
    }

    let mut chain = String::new();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        chain.push_str("\n  caused by: ");
        chain.push_str(&cause.to_string());
        source = cause.source();
    }

    log::error!(
        "{method} {} -> {} {error}{chain}",
        uri.path(),
        error.status_code().as_u16()
    );
}
