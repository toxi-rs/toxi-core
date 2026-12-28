# The HTTP client

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

Behind the `client` feature. It is hyper's pooled client on the hyper the
server already runs on, carrying the same `Body` type, so a handler can
hand an incoming body to an outbound call and a proxy passes one through
without a copy.

Measured against reqwest on the same box and the same workload: 266,865
requests a second at 32 concurrent against 167,579, and 318,776 at 128
against 194,670, with less resident memory at both levels, 8.8 MB against
9.6 and 13.7 against 15.2. Faster at every concurrency measured. The
reasons are unglamorous: one hyper rather than two in the dependency graph,
no second body type to convert through, and a pool shared with the
server's.

```rust
use std::time::Duration;
use toxi_core::client::{Client, RetryPolicy};
use toxi_core::Result;
use serde::Deserialize;

#[derive(Deserialize)]
struct Order { id: u64 }

async fn fetch(token: &str) -> Result<u64> {
    let http = Client::builder()
        .timeout(Duration::from_secs(5))
        .retry(RetryPolicy::new().budget(0.2))
        .build()?;

    let order: Order = http
        .get("https://orders.internal/orders/42")
        .bearer(token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    Ok(order.id)
}
```

## Client

```rust,ignore
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

impl Client {
    pub fn new() -> Result<Self>;
    pub fn builder() -> ClientBuilder;
    pub fn get(&self, url: &str) -> RequestBuilder;
    pub fn head(&self, url: &str) -> RequestBuilder;
    pub fn post(&self, url: &str) -> RequestBuilder;
    pub fn put(&self, url: &str) -> RequestBuilder;
    pub fn patch(&self, url: &str) -> RequestBuilder;
    pub fn delete(&self, url: &str) -> RequestBuilder;
    pub fn request(&self, method: Method, url: &str) -> RequestBuilder;
    pub fn circuit_breaker(&self) -> Option<&Arc<CircuitBreaker>>;
    pub fn timeout(&self) -> Option<Duration>;
}
```

`Client` is `Clone` and cheap to clone. `new()` is fallible and there is no
`Default`.

## ClientBuilder

| Method | Default |
| --- | --- |
| `timeout(Duration)` | 30 s on the whole exchange |
| `no_default_timeout()` | |
| `connect_timeout(Duration)` | 5 s |
| `pool_idle_timeout(Duration)` | 90 s |
| `pool_max_idle_per_host(usize)` | 32 |
| `nodelay(bool)` | `true` |
| `http2_prior_knowledge()` | off |
| `tls(ClientTls)` | `ClientTls::new()`, the Mozilla roots |
| `no_tls()` | |
| `retry(RetryPolicy)` | none |
| `circuit_breaker(Arc<CircuitBreaker>)` | none |
| `default_header(HeaderName, HeaderValue)` | none |
| `no_deadline_propagation()` | propagation on |
| `no_trace_propagation()` | propagation on |
| `user_agent(&str)` | none sent |
| `build() -> Result<Client>` | |

HTTP/2 is chosen by ALPN at the TLS handshake: `ClientTls` offers `h2` and
`http/1.1`, and the connector reports back which was negotiated so hyper's
pool knows. Cleartext has no ALPN, so h2c only happens if you ask for it
with `http2_prior_knowledge()`, which also narrows the TLS ALPN list to
`h2` alone.

A connection is kept and reused; the body has to be read for it to go back
to the pool.

`user_agent` with a value that is not a valid header value is silently
ignored.

## Headers the client adds

1. Every `default_header`, inserted.
2. The per-call headers, appended on top. Insert then append means a
   per-call header of the same name joins the default rather than
   replacing it, and both go on the wire.
3. `grpc-timeout`, carrying what is left of the deadline, unless
   `no_deadline_propagation()` or the caller set the header themselves.
4. `traceparent`, if absent, minted once per call before the retry loop so
   a retried call is one trace rather than several.
5. `content-type: application/json` from `RequestBuilder::json`, if not
   already set.
6. `authorization: Bearer ..` from `RequestBuilder::bearer`.

There is no automatic `user-agent`.

## RequestBuilder

```rust,ignore
pub fn header<K, V>(self, name: K, value: V) -> Self
where K: TryInto<HeaderName>, V: TryInto<HeaderValue>;
pub fn headers(self, headers: &HeaderMap) -> Self;
pub fn bearer(self, token: &str) -> Self;
pub fn body(self, body: impl Into<Bytes>) -> Self;
pub fn json<T: serde::Serialize>(self, value: &T) -> Self;
pub fn stream(self, body: Body) -> Self;
pub fn timeout(self, timeout: Duration) -> Self;
pub fn no_timeout(self) -> Self;
pub async fn send(self) -> Result<ClientResponse, ClientError>;
```

`json` and `header` do not return a `Result`. A serialization failure or an
invalid header is stashed on the builder and surfaces from `send()` as
`ClientError::Request`, so the chain stays unbroken.

The URL is validated eagerly: it needs a scheme, the scheme has to be
`http` or `https`, and it needs an authority.

`timeout` is per call. `no_timeout` is explicitly unbounded for this call,
which is different from saying nothing, and leaves the response body
unbounded too.

## ClientResponse

```rust,ignore
pub fn status(&self) -> StatusCode;
pub fn headers(&self) -> &HeaderMap;
pub fn version(&self) -> Version;
pub fn url(&self) -> &str;
pub fn error_for_status(self) -> Result<Self, ClientError>;
pub async fn bytes(self) -> Result<Bytes, ClientError>;
pub async fn text(self) -> Result<String, ClientError>;
pub async fn json<T: DeserializeOwned>(self) -> Result<T, ClientError>;
pub fn into_body(self) -> Body;
pub fn into_inner(self) -> http::Response<Body>;
pub fn into_parts(self) -> (http::response::Parts, Body);
pub fn time_left(&self) -> Option<Duration>;
pub fn into_bounded_body(self) -> Body;
```

`error_for_status` fails on anything in 400 to 599. `From<ClientResponse>
for ToxiResponse` exists, so a proxy handler can return one directly.

The buffered readers get the deadline for nothing, because they are one
timeout around a collect. A body the caller streams on needs a wrapper and
the wrapper costs an allocation, so it is a call rather than the default:

`into_bounded_body()` puts what is left of the call's deadline on the
body. The timer starts when the call is made, over the already-computed
remainder. On expiry the body **fails** rather than hanging or truncating
silently, which is a truncated transfer on the wire and is what the far end
needs to see. With no deadline it is exactly `into_body()`, no wrapper and
no allocation.

## Errors

```rust,ignore
pub enum ClientError {
    Request(String),
    Connect { url: String, detail: String },
    ConnectTimeout { url: String, after: Duration },
    Timeout { url: String, after: Duration },
    Protocol { url: String, detail: String },
    Body { url: String, detail: String },
    Decode { url: String, detail: String },
    Status { url: String, status: StatusCode },
    CircuitOpen { host: String },
}
```

with `is_connect()` (`Connect` only, not `ConnectTimeout`), `is_timeout()`
(either kind), `is_connect_timeout()`, `status()` and `is_circuit_open()`.

Into `Error`, which is what a handler propagating one gets:

| `ClientError` | `Error` |
| --- | --- |
| `Status` with 500 to 599 | `ServiceUnavailable` |
| `Status`, any other code | `InternalServerError` |
| `Request`, `Decode` | `InternalServerError` |
| everything else | `ServiceUnavailable` |

A status a downstream returned is not passed on as this service's own. A
5xx from it means the dependency is down, so `ServiceUnavailable`. A 4xx
from it means this process called it wrong, so `InternalServerError`, and
the message names an internal host that a passed-through 4xx body would
have shown the caller. A handler that knows better matches on
`ClientError::Status` and decides for itself.

## RetryPolicy

Off unless configured, and narrow when it is.

```rust,ignore
pub fn new() -> Self;                              // 2 retries, 50 ms base, 1 s cap
pub fn max_retries(self, n: u32) -> Self;
pub fn base_delay(self, base: Duration) -> Self;
pub fn max_backoff(self, max: Duration) -> Self;
pub fn on_connect_timeout(self) -> Self;
pub fn on_non_idempotent(self) -> Self;
pub fn on_status(self, statuses: &[StatusCode]) -> Self;
pub fn budget(self, ratio: f32) -> Self;
```

By default a call is retried only when all three hold:

- the body is replayable, meaning empty or bytes in memory. A streamed
  body disables retry for that call however the policy is configured.
- the method is idempotent: GET, HEAD, PUT, DELETE, OPTIONS, TRACE.
- the error is `Connect`, a refused connection.

Everything else is an explicit opt-in, because each one is a way to turn a
slow downstream into a dead one. `on_connect_timeout()` adds the case where
the host accepted the SYN and went quiet, which usually means saturated.
`on_non_idempotent()` lets POST and PATCH through. `on_status(&[..])` adds
exact status matches; nothing is retried on status by default.

A call that ran out of its own deadline is never retried, whatever the
policy says.

Backoff is exponential with **full jitter**: a uniform draw from zero to
`min(base << attempt, max_backoff)`, not the cap plus or minus a wobble.
The wait is then clamped to what is left of the overall deadline. The
generator is a SplitMix64 mix of a process counter, so there is no `rand`
dependency; the requirement is that callers disagree, not that the draw is
unpredictable.

`budget(ratio)` caps retries at a fraction of the calls made, so an outage
does not triple the traffic arriving at it. The allowance is
`calls * ratio + 3`, the `+ 3` being a floor so a quiet client can still
retry its first failure, and the window halves itself every 10,000 calls.
Calls are counted once per logical call, not once per attempt.

## CircuitBreaker

Off unless configured. One independent record per host, keyed on
`host:port`. Share one breaker between the clients that talk to the same
hosts.

```rust,ignore
pub struct BreakerConfig {
    pub failures: u32,    // default 5
    pub cooldown: Duration, // default 5 s
    pub successes: u32,   // default 2
}

impl CircuitBreaker {
    pub fn new(config: BreakerConfig) -> Self;
    pub fn with_defaults() -> Self;
    pub fn state(&self, host: &str) -> CircuitState;
    pub fn refused(&self) -> u64;
}

pub enum CircuitState { Closed, Open, HalfOpen }
```

| From | To | On |
| --- | --- | --- |
| Closed | Open | `failures` consecutive failures |
| Open | HalfOpen | the cooldown has passed, noticed on the next observation |
| HalfOpen | Closed | `successes` successes |
| HalfOpen | Open | any single failure |

Failures have to be consecutive: one success zeroes the run. Half-open is
one call's worth of trust rather than a fresh allowance, so the first
failure there reopens the circuit immediately whatever the count says.
While open, a call is refused without being sent, as
`ClientError::CircuitOpen`, and `refused()` counts those.

A 5xx response counts as a failure; a 4xx counts as a **success**, because
the dependency answered. `Request`, `Decode` and `CircuitOpen` errors do
not count against the host.

`state()` takes `&self` but drives the Open to HalfOpen transition, so
observing is not free of side effects. The transition happens on
observation rather than on a timer.

## TLS

`client::ClientTls` is a re-export of `tls::ClientTls`: one type, two
paths, shared with the gRPC client.

```rust,ignore
pub fn new() -> Self;                 // trusts the Mozilla roots
pub fn private_roots_only(self) -> Self;
pub fn root_ca_pem(self, path: impl AsRef<Path>) -> Result<Self>;
pub fn client_auth_pem(self, cert: impl AsRef<Path>, key: impl AsRef<Path>) -> Result<Self>;
pub fn alpn(self, protocols: &[&[u8]]) -> Self;
pub fn build(&self) -> Result<rustls::ClientConfig>;
```

```rust
use toxi_core::client::{Client, ClientTls};
use toxi_core::Result;

fn mesh_client() -> Result<Client> {
    let tls = ClientTls::new()
        .private_roots_only()
        .root_ca_pem("/etc/mesh/ca.pem")?
        .client_auth_pem("/etc/mesh/client.pem", "/etc/mesh/client.key")?;
    Client::builder().tls(tls).build()
}
```

Drop `private_roots_only()` to keep the public roots alongside the private
CA.

Two things to know. `ClientTls::default()` is not `ClientTls::new()`: the
derived default trusts nothing, so building from it fails with "no trust
anchors, nothing would verify". And `no_tls()` is not a build-time
refusal of `https://`; an https URL then fails at connect time as a
`ClientError::Connect`.
