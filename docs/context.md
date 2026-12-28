# What a call carries across a hop

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

Two things travel with a request whatever protocol it is on: how long the
caller is still prepared to wait, and which trace it belongs to. Both
modules are always compiled and neither needs a feature.

## Trace: W3C traceparent

`toxi_core::trace`. Propagation only. Nothing here records spans, talks to a
collector, or pulls in OpenTelemetry; the ids come from a xorshift seeded
off the standard library's `RandomState`, so the whole thing adds no
dependency.

```rust,ignore
pub const TRACEPARENT: &str = "traceparent";
pub const TRACESTATE: &str = "tracestate";
pub const FLAG_SAMPLED: u8 = 0x01;

impl TraceContext {
    pub fn new() -> Self;
    pub fn from_headers(headers: &HeaderMap) -> Self;
    pub fn from_request<B>(req: &http::Request<B>) -> Self;
    pub fn continued(&self) -> bool;
    pub fn is_sampled(&self) -> bool;
    pub fn trace_id(&self) -> String;   // 32 hex characters
    pub fn span_id(&self) -> String;    // 16 hex characters
    pub fn parent_id(&self) -> Option<String>;
    pub fn traceparent(&self) -> String;
    pub fn apply(&self, headers: &mut HeaderMap);
}

pub fn ensure_traceparent(headers: &mut HeaderMap);
```

The `Trace` extractor is how a handler reads it. It is built on demand
rather than stashed on every request, so a handler that does not ask pays
nothing.

```rust
use toxi_core::{Response, Result, Router, Trace};

async fn checkout(Trace(trace): Trace) -> Result<Response> {
    log::info!("trace={} span={} checkout", trace.trace_id(), trace.span_id());
    Ok(Response::json(serde_json::json!({ "trace": trace.trace_id() })))
}

let mut router = Router::new();
router.post("/checkout", checkout);
```

### The rules it follows

The wire format is `00-<32 hex trace id>-<16 hex span id>-<2 hex flags>`.

A request that arrived with a valid `traceparent` continues that trace: the
trace id and the flags carry on, `tracestate` comes along with them, and
`continued()` is true. **The span id is always fresh**, never the caller's,
because two hops sharing one span id leave a backend unable to tell which
called which; the caller's span becomes this one's `parent_id`.

A request that arrived with none mints a trace rather than travelling
anonymously, so a trace can start at the edge. So does a request whose
header is malformed, all-zero in either id, uppercase, shorter than 55
characters, or version `ff`, which is reserved. A version past `00` is read
as far as the fields this understands, which is what the specification asks
for; a longer header is accepted only when character 55 is a dash.

`tracestate` is only carried when a `traceparent` came with it, since on its
own it means nothing.

`apply` replaces whatever trace headers a header map already has.
`ensure_traceparent` adds one only when there is none, which is what an
outbound client does for a call nobody handed a context to.

### Across hops

Both clients put it on every call. The HTTP client's
`ClientBuilder::no_trace_propagation` turns it off for a third party that
would rather not see the header. On the gRPC side `GrpcContext` carries a
trace context, so a trace that started at an HTTP edge continues through a
gRPC call and back out of the HTTP call the gRPC handler makes.

Measured on the gRPC path: three calls carrying no `traceparent` produced
three distinct 55 character headers, and two calls carrying
`00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01` both kept that
trace id under a different span. Unary gRPC throughput with propagation on
is inside the run to run spread: 48,081 calls a second before and 47,812
after, medians of eight interleaved runs of 128,000 calls at 32 concurrent
on one kept connection.

## Deadline: grpc-timeout

`toxi_core::deadline`.

```rust,ignore
pub const DEADLINE_HEADER: &str = "grpc-timeout";
pub fn encode_timeout(d: Duration) -> String;
pub fn parse_timeout(value: &str) -> Option<Duration>;
pub fn remaining_from_headers(headers: &HeaderMap) -> Option<Duration>;
```

One header carries a deadline across a hop whatever the protocol
underneath. gRPC defined it and every gRPC server already honours it, and a
mesh is rarely all one protocol: an HTTP gateway in front of a gRPC service
has the same deadline to pass on and nothing else standard to pass it in. A
server that does not know the header ignores it, so sending it is safe.

The wire format is up to eight digits and a unit character: `H` hours, `M`
minutes, `S` seconds, `m` milliseconds, `u` microseconds, `n` nanoseconds.
`encode_timeout` picks the finest unit whose number still fits in eight
digits, so short deadlines go out in nanoseconds and long ones move up
through microseconds, milliseconds, seconds and minutes.

```rust
use std::time::Duration;
use toxi_core::deadline::{encode_timeout, parse_timeout};

assert_eq!(parse_timeout(&encode_timeout(Duration::from_millis(250))), Some(Duration::from_millis(250)));
assert_eq!(parse_timeout(&encode_timeout(Duration::from_secs(3600))), Some(Duration::from_secs(3600)));

// Anything malformed is no deadline, not a rejected call.
assert_eq!(parse_timeout("10x"), None);
assert_eq!(parse_timeout("-5m"), None);
assert_eq!(parse_timeout("999999999m"), None);
```

### Across hops

The HTTP client sends the deadline it is working to, so the callee stops
when the caller does. `ClientBuilder::no_deadline_propagation` turns it off.

`GrpcClient` sends it too, and takes the shorter of its own and one
inherited through metadata, so a deadline only ever tightens as it travels
and no hop can extend one set in front of it. A gRPC handler is bounded by
the deadline the call carried and answers `grpc-status: 4`
(`DEADLINE_EXCEEDED`) when it runs out, including partway through a stream.

`GrpcContext::from_request` reads the deadline off the request a handler is
serving, `GrpcContext::with_timeout` starts one at the edge of a mesh, and
`ctx.outgoing()` is the metadata for the next hop with the remaining
deadline already in it.

Measured on a three service mesh: an edge with a 1500 ms deadline on its
HTTP hop, in front of a service whose own gRPC client is configured for
30 s, and the service two hops in sees 1499 ms rather than 30000 ms.
