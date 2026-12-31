//! Putting a [`Client`] together.

use std::sync::Arc;
use std::time::Duration;

use http::{HeaderMap, HeaderValue};
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::TokioExecutor;

use super::breaker::CircuitBreaker;
use super::connect::{ClientTls, Connector};
use super::propagate::Propagation;
use super::redirect::RedirectPolicy;
use super::retry::{RetryBudget, RetryPolicy};
use super::{Client, Inner, DEFAULT_CONNECT_TIMEOUT, DEFAULT_TIMEOUT};
use crate::error::Result;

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
    propagate_deadline: bool,
    propagate_trace: bool,
    propagation: Propagation,
    redirect: RedirectPolicy,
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
            propagate_deadline: true,
            propagate_trace: true,
            propagation: Propagation::default(),
            redirect: RedirectPolicy::none(),
        }
    }
}

impl ClientBuilder {
    /// The deadline on a whole call: connect, send, response head, and the
    /// body when it is read through [`ClientResponse::bytes`](crate::client::ClientResponse::bytes) and friends.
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

    /// Follow redirects. Off unless set: a 3xx comes back as it is. See
    /// [`RedirectPolicy`](crate::client::RedirectPolicy) for what is
    /// followed and which headers are left off on another origin.
    pub fn redirect(mut self, policy: RedirectPolicy) -> Self {
        self.redirect = policy;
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

    /// Send `traceparent` and `grpc-timeout` to `host` on every call.
    ///
    /// The client adds a trace id and the time the call has left only for
    /// the hosts named here, or for one call that asks with
    /// [`RequestBuilder::propagate_context`](crate::client::RequestBuilder::propagate_context).
    /// Other hosts, a third-party API say, see neither. Headers you set on
    /// a call yourself are always sent.
    ///
    /// `host` is a name as it appears in the URL (`orders.internal`,
    /// `10.0.0.7`), or `*.svc.cluster.local` for every name under a
    /// domain. Call it once per host.
    ///
    /// ```rust,no_run
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// let http = toxi_core::client::Client::builder()
    ///     .propagate_to("orders.internal")
    ///     .propagate_to("*.svc.cluster.local")
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn propagate_to(mut self, host: &str) -> Self {
        self.propagation.add(host);
        self
    }

    /// Send `traceparent` and `grpc-timeout` to every host, for a client
    /// that only ever calls your own services.
    pub fn propagate_everywhere(mut self) -> Self {
        self.propagation = Propagation::Everywhere;
        self
    }

    /// Never add a `grpc-timeout`, even for the hosts named in
    /// [`propagate_to`](Self::propagate_to).
    ///
    /// The header carries the time the call has left, which lets a
    /// timeout at the edge stop the work three services in rather than
    /// only the waiting in front of it.
    pub fn no_deadline_propagation(mut self) -> Self {
        self.propagate_deadline = false;
        self
    }

    /// Never add a `traceparent`, even for the hosts named in
    /// [`propagate_to`](Self::propagate_to).
    ///
    /// For those hosts a call made inside a handler usually inherits a
    /// trace through `GrpcContext::outgoing`; a call with no inbound
    /// request behind it gets a fresh trace rather than none, so the two
    /// sides of the hop can still be lined up in a log.
    pub fn no_trace_propagation(mut self) -> Self {
        self.propagate_trace = false;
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
                propagate_deadline: self.propagate_deadline,
                propagate_trace: self.propagate_trace,
                propagation: self.propagation,
                redirect: self.redirect,
            }),
        })
    }
}
