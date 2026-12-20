//! Bridges hyper's body types to Toxi's, and stamps CORS headers on the way out.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use http::HeaderValue;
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
}

/// CORS headers resolved once at configuration time.
///
/// Joining the method lists and parsing header values on every response
/// costs several allocations per request for values that never change
/// while the server runs.
#[derive(Clone, Default)]
pub(crate) struct ResolvedCors {
    allow_origin: Option<HeaderValue>,
    allow_methods: Option<HeaderValue>,
    allow_headers: Option<HeaderValue>,
    allow_credentials: bool,
    max_age: Option<HeaderValue>,
}

impl ResolvedCors {
    pub(crate) fn resolve(config: &CorsConfig) -> Self {
        Self {
            allow_origin: config
                .allowed_origins
                .first()
                .and_then(|o| HeaderValue::from_str(o).ok()),
            allow_methods: (!config.allowed_methods.is_empty())
                .then(|| HeaderValue::from_str(&config.allowed_methods.join(", ")).ok())
                .flatten(),
            allow_headers: (!config.allowed_headers.is_empty())
                .then(|| HeaderValue::from_str(&config.allowed_headers.join(", ")).ok())
                .flatten(),
            allow_credentials: config.allow_credentials,
            max_age: HeaderValue::from_str(&config.max_age.to_string()).ok(),
        }
    }
}

impl<S> BodyAdapter<S> {
    /// Create a new `BodyAdapter` wrapping the given inner service.
    pub fn new(service: S) -> Self {
        Self {
            inner: service,
            cors: None,
            max_body_size: 0,
        }
    }

    /// Refuse request bodies larger than this. 0 means no limit.
    pub fn with_body_limit(mut self, max_bytes: usize) -> Self {
        self.max_body_size = max_bytes;
        self
    }

    /// Attach a CORS configuration to this adapter.
    pub fn with_cors(mut self, cors_config: Option<CorsConfig>) -> Self {
        self.cors = cors_config.as_ref().map(|c| Arc::new(ResolvedCors::resolve(c)));
        self
    }

    /// Add CORS headers to a hyper response
    fn add_cors_to_response(&self, res: &mut hyper::Response<crate::types::BoxBody>) {
        if let Some(cors) = &self.cors {
            cors.apply(res.headers_mut());
        }
    }
}

/// Pre-resolved CORS headers shared across responses.
impl ResolvedCors {
    /// Insert the resolved headers. Clones are reference-counted header
    /// values, so per-response cost stays constant and small.
    pub(crate) fn apply(&self, headers: &mut http::HeaderMap) {
        if let Some(origin) = &self.allow_origin {
            headers.insert(http::header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
        }

        if let Some(methods) = &self.allow_methods {
            headers.insert(http::header::ACCESS_CONTROL_ALLOW_METHODS, methods.clone());
        }

        if let Some(header_list) = &self.allow_headers {
            headers.insert(http::header::ACCESS_CONTROL_ALLOW_HEADERS, header_list.clone());
        }

        if self.allow_credentials {
            headers.insert(http::header::ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
        }

        if let Some(max_age) = &self.max_age {
            headers.insert(http::header::ACCESS_CONTROL_MAX_AGE, max_age.clone());
        }
    }
}


impl<S> Service<hyper::Request<hyper::body::Incoming>> for BodyAdapter<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = hyper::Response<crate::types::BoxBody>;
    type Error = Error;
    type Future = Pin<Box<dyn std::future::Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: hyper::Request<hyper::body::Incoming>) -> Self::Future {
        // Case-insensitive byte comparison avoids allocating a lowercase
        // copy of the header value on every request.
        let is_ws_upgrade = req.headers().get(hyper::header::UPGRADE)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
            .unwrap_or(false);
        // Only the development error page cares, so the Accept header is only
        // scanned when there is going to be one. This used to run a substring
        // search over Accept on every request in production.
        let accept = in_development().then(|| req.headers().get(hyper::header::ACCEPT).cloned());

        if is_ws_upgrade {
            log::info!("WebSocket upgrade: {} {}", req.method(), req.uri().path());
        }
            
        // Method and Uri are both Bytes-backed, so holding on to them for the
        // error path costs an atomic increment rather than an allocation.
        let method = req.method().clone();
        let uri = req.uri().clone();
        let max_body_size = self.max_body_size;

        // hyper's body goes through as-is. it used to be boxed here, which
        // was an allocation on every request before anything happened.
        let mut req = req.map(crate::types::Body::incoming);
        if max_body_size > 0 {
            req.extensions_mut()
                .insert(crate::extract::BodyLimit(max_body_size));
        }
        let fut = self.inner.call(req);
        let cors = self.cors.clone();

        Box::pin(async move {
            match fut.await {
                Ok(response) => {
                    let mut hyper_response: hyper::Response<crate::types::BoxBody> = response.into();
                    // Add CORS headers to successful responses
                    let adapter = BodyAdapter { inner: (), cors: cors.clone(), max_body_size: 0 };
                    adapter.add_cors_to_response(&mut hyper_response);
                    Ok(hyper_response)
                },
                Err(error) => {
                    log_failure(&method, &uri, &error);

                    let accepts_html = accept.flatten().is_some_and(|h| {
                        h.to_str().unwrap_or("").contains("text/html")
                    });
                    if accepts_html && error.is_server_error() {
                        use bytes::Bytes;
                        
                        use hyper::header::{CONTENT_TYPE, SERVER};
                        
                        let html = crate::error::render_ignition_error(&error);
                        
                        let mut res = hyper::Response::builder()
                            .status(error.status_code())
                            .header(CONTENT_TYPE, "text/html; charset=utf-8")
                            .header(SERVER, crate::response::SERVER_HEADER_VALUE)
                            .body(crate::types::Body::from(Bytes::from(html)))
                            .unwrap();
                        
                        // Add CORS headers to error responses too
                        let adapter = BodyAdapter { inner: (), cors: cors.clone(), max_body_size: 0 };
                        adapter.add_cors_to_response(&mut res);
                        Ok(res)
                    } else {
                        let mut error_response: hyper::Response<crate::types::BoxBody> = ToxiResponse::from(error).into();
                        // Add CORS headers to error responses
                        let adapter = BodyAdapter { inner: (), cors, max_body_size: 0 };
                        adapter.add_cors_to_response(&mut error_response);
                        Ok(error_response)
                    }
                }
            }
        })
    }
}

/// Whether this is a development run. Read once - this used to be a
/// `std::env::var` on every failing request.
fn in_development() -> bool {
    static DEV: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *DEV.get_or_init(|| {
        // Unset means production. This page carries the internal error, so
        // the deployment that forgot to set anything must not get it.
        // `toxi dev` sets TOXI_ENV=development for you.
        std::env::var("TOXI_ENV")
            .map(|v| v == "development")
            .unwrap_or(false)
    })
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
