//! An HTTP client for the service half of a service.
//!
//! Most of what a backend does is answer one call by making another, so the
//! client is part of the framework rather than something to bring along.
//! It is hyper's pooled client underneath, the same hyper the server runs
//! on, with the same [`Body`](crate::types::Body) on both sides: a handler
//! can hand an incoming body straight to an outbound call and nothing is
//! copied on the way through.
//!
//! ## What it does without being asked
//!
//! - **A deadline.** Thirty seconds on every call, and it is a number you can
//!   lower, not a feature you can forget to turn on. A call with no bound is
//!   the most common way one slow dependency takes out everything upstream of
//!   it, so going without one takes a call: [`RequestBuilder::no_timeout`].
//! - **A connection pool**, keep-alive, and HTTP/2 when the server offers it
//!   over ALPN.
//! - **TLS** from the rustls stack the server already uses, trusting the
//!   Mozilla root set compiled into the binary.
//!
//! Retry and the circuit breaker are not on by default, because both change
//! how much traffic a failing downstream gets and that is the caller's call.
//! Both are one line.
//!
//! ## Calling another service
//!
//! ```rust,no_run
//! use toxi_core::client::Client;
//! use std::time::Duration;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let http = Client::builder()
//!     .timeout(Duration::from_millis(800))
//!     .connect_timeout(Duration::from_millis(200))
//!     .build()?;
//!
//! let order: serde_json::Value = http
//!     .get("http://orders.internal:9913/orders?sku=widget-1")
//!     .header("x-request-id", "abc123")
//!     .send()
//!     .await?
//!     .error_for_status()?
//!     .json()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Retry and the breaker
//!
//! ```rust,no_run
//! use toxi_core::client::{Client, CircuitBreaker, RetryPolicy};
//! use std::sync::Arc;
//!
//! # fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let http = Client::builder()
//!     .retry(RetryPolicy::new().budget(0.2))
//!     .circuit_breaker(Arc::new(CircuitBreaker::with_defaults()))
//!     .build()?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Passing a body through
//!
//! ```rust,no_run
//! use toxi_core::client::Client;
//! use toxi_core::{Request, Response, Result};
//!
//! async fn proxy(req: Request, http: Client) -> Result<Response> {
//!     let upstream = http
//!         .request(req.method().clone(), "http://backend.internal/v1")
//!         .headers(req.headers())
//!         .stream(req.into_body())
//!         .send()
//!         .await?;
//!     Ok(Response::new(upstream.into_inner()))
//! }
//! ```

mod breaker;
mod connect;
mod error;
mod request;
mod response;
mod retry;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::{Duration, Instant};

use http::{HeaderMap, HeaderValue, Method, Uri};
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::TokioExecutor;

pub use breaker::{BreakerConfig, CircuitBreaker, CircuitState};
pub use connect::ClientTls;
pub use error::ClientError;
pub use request::RequestBuilder;
pub use response::ClientResponse;
pub use retry::RetryPolicy;

use connect::Connector;
use request::ReqBody;
use retry::RetryBudget;

use crate::error::Result;
use crate::types::Body;

/// The default deadline on a call. Thirty seconds, which is long for a
/// service mesh and short enough that nothing is parked forever.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// The default connect deadline.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

struct Inner {
    hyper: HyperClient<Connector, Body>,
    timeout: Option<Duration>,
    connect_timeout: Duration,
    retry: Option<RetryPolicy>,
    budget: Option<RetryBudget>,
    breaker: Option<Arc<CircuitBreaker>>,
    default_headers: HeaderMap,
}

/// A pooled HTTP client.
///
/// Clone it freely: clones share one pool. Build one per process, or one per
/// downstream when their deadlines differ, and keep it. A client built per
/// call has no pool and pays a handshake every time.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl Client {
    /// A client with the defaults: a thirty second deadline, a five second
    /// connect deadline, TLS against the public roots, no retry.
    pub fn new() -> Result<Self> {
        Self::builder().build()
    }

    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    pub fn get(&self, url: &str) -> RequestBuilder {
        self.request(Method::GET, url)
    }

    pub fn head(&self, url: &str) -> RequestBuilder {
        self.request(Method::HEAD, url)
    }

    pub fn post(&self, url: &str) -> RequestBuilder {
        self.request(Method::POST, url)
    }

    pub fn put(&self, url: &str) -> RequestBuilder {
        self.request(Method::PUT, url)
    }

    pub fn patch(&self, url: &str) -> RequestBuilder {
        self.request(Method::PATCH, url)
    }

    pub fn delete(&self, url: &str) -> RequestBuilder {
        self.request(Method::DELETE, url)
    }

    pub fn request(&self, method: Method, url: &str) -> RequestBuilder {
        RequestBuilder::new(self.clone(), method, url)
    }

    /// The breaker this client was built with, for a metric or a health
    /// endpoint.
    pub fn circuit_breaker(&self) -> Option<&Arc<CircuitBreaker>> {
        self.inner.breaker.as_ref()
    }

    /// The deadline this client puts on a call unless the call sets its own.
    pub fn timeout(&self) -> Option<Duration> {
        self.inner.timeout
    }

    pub(crate) fn default_timeout(&self) -> Option<Duration> {
        self.inner.timeout
    }

    pub(crate) async fn execute(
        &self,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        mut body: ReqBody,
        timeout: Option<Duration>,
    ) -> std::result::Result<ClientResponse, ClientError> {
        let inner = &self.inner;
        let url = uri.to_string();
        let host = uri.authority().map(|a| a.as_str().to_string()).unwrap_or_default();

        if let Some(breaker) = &inner.breaker {
            if !breaker.allow(&host) {
                return Err(ClientError::CircuitOpen { host });
            }
        }

        let started = Instant::now();
        let replayable = body.replayable();
        let policy = inner.retry.as_ref().filter(|p| {
            // A stream can only go out once, so a policy that would replay it
            // is not applied rather than quietly sending an empty body.
            replayable && p.method_allows(&method)
        });
        let attempts = policy.map_or(1, |p| p.attempts());

        if let Some(budget) = &inner.budget {
            budget.record_call();
        }

        let mut last: Option<ClientError> = None;
        for attempt in 0..attempts {
            if attempt > 0 {
                let wait = policy.map_or(Duration::ZERO, |p| p.backoff(attempt - 1));
                let wait = match timeout {
                    Some(total) => wait.min(total.saturating_sub(started.elapsed())),
                    None => wait,
                };
                tokio::time::sleep(wait).await;
            }

            let left = match remaining(timeout, started) {
                Ok(left) => left,
                Err(()) => {
                    let err = ClientError::Timeout {
                        url: url.clone(),
                        after: timeout.unwrap_or_default(),
                    };
                    return Err(self.fail(&host, err));
                }
            };

            let mut req = http::Request::builder().method(method.clone()).uri(uri.clone());
            if let Some(dst) = req.headers_mut() {
                for (name, value) in &inner.default_headers {
                    dst.insert(name.clone(), value.clone());
                }
                for (name, value) in &headers {
                    dst.append(name.clone(), value.clone());
                }
            }
            let req = match req.body(body.take()) {
                Ok(req) => req,
                Err(e) => return Err(ClientError::Request(e.to_string())),
            };

            let call = inner.hyper.request(req);
            let outcome = match left {
                Some(left) => match tokio::time::timeout(left, call).await {
                    Ok(r) => r,
                    Err(_) => {
                        // A deadline that has run out is not retried, whatever
                        // the policy says: the callee may be most of the way
                        // through the work already.
                        let err = ClientError::Timeout {
                            url: url.clone(),
                            after: timeout.unwrap_or_default(),
                        };
                        return Err(self.fail(&host, err));
                    }
                },
                None => call.await,
            };

            match outcome {
                Ok(res) => {
                    let status = res.status();
                    let retry_status = policy.is_some_and(|p| p.should_retry_status(status))
                        && attempt + 1 < attempts
                        && self.take_budget();
                    if retry_status {
                        last = Some(ClientError::Status {
                            url: url.clone(),
                            status,
                        });
                        continue;
                    }
                    if let Some(breaker) = &inner.breaker {
                        if status.is_server_error() {
                            breaker.record_failure(&host);
                        } else {
                            breaker.record_success(&host);
                        }
                    }
                    let (parts, incoming) = res.into_parts();
                    let res = http::Response::from_parts(parts, Body::Incoming(incoming));
                    let left = remaining(timeout, started).unwrap_or(None);
                    return Ok(ClientResponse::new(res, url, left));
                }
                Err(e) => {
                    let err = error::from_hyper(&url, e, inner.connect_timeout);
                    let again = policy.is_some_and(|p| p.should_retry_error(&err))
                        && attempt + 1 < attempts
                        && self.take_budget();
                    if !again {
                        return Err(self.fail(&host, err));
                    }
                    last = Some(err);
                }
            }
        }

        let err = last.unwrap_or_else(|| ClientError::Request("no attempt was made".into()));
        Err(self.fail(&host, err))
    }

    fn take_budget(&self) -> bool {
        match &self.inner.budget {
            Some(budget) => budget.try_retry(),
            None => true,
        }
    }

    /// Tell the breaker how it went, then hand the error on.
    fn fail(&self, host: &str, err: ClientError) -> ClientError {
        if let Some(breaker) = &self.inner.breaker {
            if err.counts_against_host() {
                breaker.record_failure(host);
            }
        }
        err
    }
}

/// How much of the deadline is left. `Err(())` means none.
fn remaining(
    timeout: Option<Duration>,
    started: Instant,
) -> std::result::Result<Option<Duration>, ()> {
    match timeout {
        None => Ok(None),
        Some(total) => {
            let left = total.checked_sub(started.elapsed()).unwrap_or_default();
            if left.is_zero() {
                Err(())
            } else {
                Ok(Some(left))
            }
        }
    }
}

/// Everything a [`Client`] can be told before it is built.
pub struct ClientBuilder {
    timeout: Option<Duration>,
    connect_timeout: Duration,
    pool_idle_timeout: Duration,
    pool_max_idle_per_host: usize,
    nodelay: bool,
    http2_only: bool,
    tls: Option<ClientTls>,
    retry: Option<RetryPolicy>,
    breaker: Option<Arc<CircuitBreaker>>,
    default_headers: HeaderMap,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            timeout: Some(DEFAULT_TIMEOUT),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            pool_idle_timeout: Duration::from_secs(90),
            pool_max_idle_per_host: 32,
            nodelay: true,
            http2_only: false,
            tls: Some(ClientTls::new()),
            retry: None,
            breaker: None,
            default_headers: HeaderMap::new(),
        }
    }
}

impl ClientBuilder {
    /// The deadline on a whole call: connect, send, response head, and the
    /// body when it is read through [`ClientResponse::bytes`] and friends.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Build a client whose calls have no deadline unless each one sets its
    /// own.
    ///
    /// Spelled out rather than reachable by leaving something unset, because
    /// an unbounded outbound call is the single most common production
    /// incident in a service mesh.
    pub fn no_default_timeout(mut self) -> Self {
        self.timeout = None;
        self
    }

    /// The deadline on getting a connection, inside the call's deadline.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// How long an idle pooled connection is kept.
    pub fn pool_idle_timeout(mut self, timeout: Duration) -> Self {
        self.pool_idle_timeout = timeout;
        self
    }

    /// How many idle connections are kept per host.
    pub fn pool_max_idle_per_host(mut self, max: usize) -> Self {
        self.pool_max_idle_per_host = max;
        self
    }

    /// TCP_NODELAY. On, because a request that fits in one segment should
    /// not wait for a second one.
    pub fn nodelay(mut self, on: bool) -> Self {
        self.nodelay = on;
        self
    }

    /// Speak HTTP/2 from the first byte, without ALPN and without an upgrade.
    ///
    /// This is what cleartext h2 between two services in a cluster looks
    /// like. Over TLS it is unnecessary: ALPN picks h2 on its own.
    pub fn http2_prior_knowledge(mut self) -> Self {
        self.http2_only = true;
        self
    }

    /// What to trust and what to present.
    pub fn tls(mut self, tls: ClientTls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Refuse https outright. One fewer thing compiled into a binary that
    /// only ever calls inside a cluster.
    pub fn no_tls(mut self) -> Self {
        self.tls = None;
        self
    }

    /// Retry, off unless set.
    pub fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = Some(policy);
        self
    }

    /// A circuit breaker, off unless set. Share one between clients that
    /// talk to the same hosts.
    pub fn circuit_breaker(mut self, breaker: Arc<CircuitBreaker>) -> Self {
        self.breaker = Some(breaker);
        self
    }

    /// A header on every call this client makes.
    pub fn default_header(mut self, name: http::HeaderName, value: HeaderValue) -> Self {
        self.default_headers.insert(name, value);
        self
    }

    /// Shorthand for a `user-agent` default header.
    pub fn user_agent(self, ua: &str) -> Self {
        match HeaderValue::from_str(ua) {
            Ok(v) => self.default_header(http::header::USER_AGENT, v),
            Err(_) => self,
        }
    }

    pub fn build(self) -> Result<Client> {
        let tls = match &self.tls {
            Some(tls) => {
                let tls = if self.http2_only {
                    tls.clone().alpn(&[b"h2"])
                } else {
                    tls.clone()
                };
                Some(Arc::new(tls.build()?))
            }
            None => None,
        };

        let connector = Connector::new(Some(self.connect_timeout), self.nodelay, tls);

        let mut builder = HyperClient::builder(TokioExecutor::new());
        builder
            .pool_idle_timeout(self.pool_idle_timeout)
            .pool_max_idle_per_host(self.pool_max_idle_per_host)
            .http2_only(self.http2_only);

        let budget = self
            .retry
            .as_ref()
            .and_then(|p| p.budget_ratio())
            .map(RetryBudget::new);

        Ok(Client {
            inner: Arc::new(Inner {
                hyper: builder.build(connector),
                timeout: self.timeout,
                connect_timeout: self.connect_timeout,
                retry: self.retry,
                budget,
                breaker: self.breaker,
                default_headers: self.default_headers,
            }),
        })
    }
}
