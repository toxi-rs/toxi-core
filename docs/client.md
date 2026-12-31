# The HTTP client

Needs the `client` feature. A pooled, keep-alive HTTP client that uses the
same `Body` type as the server, so a handler can forward a request body to
another service without copying it.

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

Create one `Client` and clone it where you need it; clones share the
connection pool. Read each response body so its connection goes back to
the pool.

## Making requests

`Client` has `get`, `head`, `post`, `put`, `patch`, `delete` and
`request(method, url)`. Each returns a `RequestBuilder`:

| Method | Does |
| --- | --- |
| `header(name, value)` | adds a header |
| `headers(&map)` | adds several headers |
| `bearer(token)` | sets `Authorization: Bearer ...` |
| `body(bytes)` | sets a body |
| `json(&value)` | sets a JSON body and content type |
| `stream(body)` | sends a streamed `Body` |
| `timeout(d)` / `no_timeout()` | overrides the timeout for this call |
| `send()` | sends the request |

An invalid header or a value that fails to serialize is reported by
`send()`.

## Reading responses

`ClientResponse` has `status()`, `headers()`, `version()` and `url()`, and
reads the body with `bytes()`, `text()` or `json::<T>()`.
`error_for_status()` turns a 4xx or 5xx into an error.

A handler can return a `ClientResponse` directly, which makes a simple
proxy easy. `into_body()` gives you the body to stream yourself.
`into_bounded_body()` does the same but fails the body if the call's
timeout runs out while you are still reading it.

## Client settings

| Method | Default |
| --- | --- |
| `timeout(d)` | 30 s for the whole request |
| `no_default_timeout()` | removes the timeout |
| `connect_timeout(d)` | 5 s |
| `pool_idle_timeout(d)` | 90 s |
| `pool_max_idle_per_host(n)` | 32 |
| `nodelay(bool)` | `true` |
| `http2_prior_knowledge()` | off |
| `tls(ClientTls)` | public Mozilla root certificates |
| `no_tls()` | allow plain HTTP only |
| `retry(RetryPolicy)` | no retries |
| `circuit_breaker(breaker)` | none |
| `redirect(RedirectPolicy)` | redirects are not followed |
| `default_header(name, value)` | none |
| `user_agent(s)` | none sent |
| `propagate_to(host)` | no host gets `traceparent` or `grpc-timeout` |
| `propagate_everywhere()` | off |
| `no_deadline_propagation()` | `grpc-timeout` goes to the hosts above |
| `no_trace_propagation()` | `traceparent` goes to the hosts above |

Over HTTPS, HTTP/2 is used when the server supports it. Over plain HTTP,
call `http2_prior_knowledge()` to use HTTP/2.

### Redirects

A 3xx comes back as it is unless the client is given a policy:

```rust,no_run
use toxi_core::client::{Client, RedirectPolicy};

# fn run() -> Result<(), Box<dyn std::error::Error>> {
let http = Client::builder()
    .redirect(RedirectPolicy::follow(5)) // up to 5 hops, same scheme
    .build()?;
let lenient = Client::builder()
    .redirect(RedirectPolicy::follow(5).any_scheme()) // http and https both ways
    .build()?;
# Ok(())
# }
```

- Past the limit, the last redirect response comes back, so its status
  and `location` header can still be read. `res.url()` is the URL that
  answered.
- On a hop to another origin (a different scheme, host or port), the
  `authorization`, `proxy-authorization` and `cookie` headers are left off,
  default headers included. Other headers go along.
- 303 turns the call into a GET with no body (a HEAD stays a HEAD), and so
  do 301 and 302 for a POST. 307 and 308 repeat the method and body. A
  streamed body cannot be sent twice, so a 307 or 308 after one comes back
  unfollowed.
- The call's deadline covers every hop.

### Trace and deadline headers

The client can add a `traceparent` (the trace id) and a `grpc-timeout`
(the time the call has left) so the service you call joins the trace and
stops working when you stop waiting. It adds them only for the hosts you
name, so a third-party API never sees them:

```rust,no_run
use toxi_core::client::Client;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let http = Client::builder()
    .propagate_to("orders.internal")
    .propagate_to("*.svc.cluster.local") // every name under it
    .build()?;

// orders.internal gets both headers
http.get("http://orders.internal/orders").send().await?;
// api.example.com gets neither
http.get("https://api.example.com/v1/rates").send().await?;
// unless one call asks for them
http.get("https://partner.example.com/hook").propagate_context().send().await?;
# Ok(())
# }
```

A host is matched by the name in the URL, without the port.
`propagate_everywhere()` sends both to every host, for a client that only
calls your own services. `no_trace_propagation()` and
`no_deadline_propagation()` turn one header off for every host. Headers you
set on a call yourself, such as a `traceparent` from `GrpcContext::outgoing`,
are always sent as they are. See [context.md](context.md).

## Errors

`send()` returns a `ClientError`. Check it with `is_connect()`,
`is_timeout()`, `is_connect_timeout()`, `is_circuit_open()` and
`status()`.

When a handler returns a `ClientError` with `?`, the client sees:

| Error | Response |
| --- | --- |
| a 5xx from the other service | 503 |
| a 4xx from the other service | 500 |
| a bad request or undecodable body | 500 |
| connection failures and timeouts | 503 |

Match on `ClientError::Status` if you want different behavior.

## Retries

Retries are off until you set a `RetryPolicy`. `RetryPolicy::new()`
retries up to twice, with backoff starting at 50 ms and capped at 1 s.

By default a request is retried only when the connection was refused, the
method is idempotent (GET, HEAD, PUT, DELETE, OPTIONS, TRACE), and the body
is in memory. Streamed bodies are never retried. A request that ran out of
time is never retried.

| Method | Effect |
| --- | --- |
| `max_retries(n)` | number of retries |
| `base_delay(d)` / `max_backoff(d)` | backoff range |
| `on_connect_timeout()` | also retry connection timeouts |
| `on_non_idempotent()` | also retry POST and PATCH |
| `on_status(&[..])` | also retry on these status codes |
| `budget(ratio)` | cap retries at this fraction of all calls |

Use `budget` so an outage does not multiply the traffic hitting the failing
service. `budget(0.2)` allows retries for about one call in five.

## Circuit breaker

A circuit breaker stops calling a host that keeps failing, and tries again
after a cooldown. It tracks each `host:port` separately. Share one breaker
between clients that call the same hosts.

```rust
use std::sync::Arc;
use std::time::Duration;
use toxi_core::client::{BreakerConfig, CircuitBreaker, Client};
use toxi_core::Result;

fn guarded() -> Result<Client> {
    let breaker = Arc::new(CircuitBreaker::new(BreakerConfig {
        failures: 5,
        cooldown: Duration::from_secs(5),
        successes: 2,
    }));
    Client::builder().circuit_breaker(breaker).build()
}
```

After `failures` failures in a row, the circuit opens and calls fail at
once with `ClientError::CircuitOpen`. After `cooldown`, a trial call is let
through. `successes` successful calls close the circuit again; a failure
reopens it.

A 5xx response counts as a failure. A 4xx counts as a success, since the
service did answer. `CircuitBreaker::with_defaults()` uses 5 failures, a
5 second cooldown and 2 successes.

## TLS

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

`ClientTls::new()` trusts the public Mozilla roots. `root_ca_pem` adds your
own CA, and `private_roots_only()` drops the public roots. Use
`ClientTls::new()` rather than `ClientTls::default()`, which trusts nothing.
The gRPC client takes the same `ClientTls`.

### Settings for one host

Two settings apply to one named host and leave every other host on the
normal check:

```rust
use toxi_core::client::ClientTls;

# fn run(ca: &std::path::Path) -> toxi_core::Result<()> {
let tls = ClientTls::new()
    // billing.internal is checked against its own CA, and only that CA
    .host_root_ca_pem("billing.internal", ca)?
    // DANGEROUS: no certificate check at all for this one device
    .danger_accept_invalid_certs_for_host("192.168.1.20");
# let _ = tls;
# Ok(())
# }
```

The host is matched exactly against the name or IP address in the URL.

`danger_accept_invalid_certs_for_host` turns off the certificate check for
that host: an expired, self-signed or wrong-name certificate is accepted,
so anyone who can intercept traffic to it can read and change it. Use it
only for a device or test server on a network you control, and prefer
`host_root_ca_pem` whenever you have the CA. A warning is logged when it
is set.
