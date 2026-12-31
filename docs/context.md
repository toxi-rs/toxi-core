# Deadlines and tracing

Two things can travel with a request from service to service: a trace id
and a deadline. Both modules are always available.

## Tracing with traceparent

`toxi_core::trace` reads and writes the W3C `traceparent` header. It only
passes ids along; it does not record spans or send them anywhere.

Read the current trace in a handler with the `Trace` extractor:

```rust
use toxi_core::{Response, Result, Router, Trace};

async fn checkout(Trace(trace): Trace) -> Result<Response> {
    log::info!("trace={} span={} checkout", trace.trace_id(), trace.span_id());
    Ok(Response::json(serde_json::json!({ "trace": trace.trace_id() })))
}

let mut router = Router::new();
router.post("/checkout", checkout);
```

If the request has a valid `traceparent`, the trace continues: same trace
id, a new span id, and the caller's span as `parent_id()`. `continued()`
tells you which case you are in. If the header is missing or invalid, a new
trace starts.

`TraceContext` methods: `trace_id()`, `span_id()`, `parent_id()`,
`is_sampled()`, `continued()`, `traceparent()` and `apply(&mut headers)`.
`ensure_traceparent(&mut headers)` adds a header only if one is missing.

The gRPC client adds `traceparent` to every outgoing call. The HTTP client
adds it only for the hosts named with `ClientBuilder::propagate_to`, or on
one call with `RequestBuilder::propagate_context`, so a third-party API does
not see it; see [client.md](client.md#trace-and-deadline-headers).

## Deadlines with grpc-timeout

`toxi_core::deadline` carries a deadline in the `grpc-timeout` header,
over HTTP as well as gRPC. Servers that do not know the header ignore it.

```rust
use std::time::Duration;
use toxi_core::deadline::{encode_timeout, parse_timeout};

assert_eq!(parse_timeout(&encode_timeout(Duration::from_millis(250))), Some(Duration::from_millis(250)));
assert_eq!(parse_timeout(&encode_timeout(Duration::from_secs(3600))), Some(Duration::from_secs(3600)));

// An invalid value means no deadline.
assert_eq!(parse_timeout("10x"), None);
assert_eq!(parse_timeout("-5m"), None);
assert_eq!(parse_timeout("999999999m"), None);
```

`remaining_from_headers(&headers)` returns the time left on a request.

The HTTP client sends its deadline to the same hosts it sends
`traceparent` to: those named with `ClientBuilder::propagate_to`, or one
call with `RequestBuilder::propagate_context`. `GrpcClient` sends it on
every call, and uses
the shorter of its own deadline and the one it inherited, so a deadline can
only shrink as it travels. A gRPC handler that runs out of time answers
`DEADLINE_EXCEEDED`.

In a gRPC handler, `GrpcContext::from_request` reads the incoming deadline,
`GrpcContext::with_timeout` starts a new one, and `ctx.outgoing()` gives you
metadata for the next call with the remaining time filled in.
