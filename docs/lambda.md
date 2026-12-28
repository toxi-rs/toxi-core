# AWS Lambda

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

Behind the `lambda` feature. A custom runtime that polls the Lambda
runtime API and routes each invocation through the same `Router` a server
uses, so one set of handlers serves a function and a server.

The runtime API client is HTTP/1.1 over tokio with a kept-warm connection,
written against `httparse`, which `h1` already uses, so the feature adds
no dependency that was not already in the tree.

```rust,ignore
pub const RUNTIME_API_ENV: &str = "AWS_LAMBDA_RUNTIME_API";

pub fn in_lambda() -> bool;

pub async fn serve<S>(service: S) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + 'static,
    S::Future: Send + 'static;

pub async fn serve_events<F, Fut>(handler: F) -> Result<()>
where
    F: Fn(serde_json::Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = std::result::Result<serde_json::Value, String>> + Send;

pub async fn report_init_error(message: &str);

pub struct Invocation {
    pub request_id: String,
    pub deadline: Option<Duration>,
    pub invoked_arn: Option<String>,
    pub trace_id: Option<String>,
}
```

```rust,no_run
use toxi_core::{Response, Result, Router, Server};
use toxi_core::serverless;

async fn hello() -> Result<Response> {
    Ok(Response::json(serde_json::json!({ "ok": true })))
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/api/hello", hello);

    if serverless::in_lambda() {
        serverless::serve(router).await
    } else {
        Server::new(router).listen(3000).await
    }
}
```

`in_lambda()` is the presence of `AWS_LAMBDA_RUNTIME_API`, which is the
only environment variable read. Its absence makes `serve` return an error
saying the process is not in a Lambda sandbox.

One variable is **written**: `_X_AMZN_TRACE_ID`, set per invocation from
the runtime API's `Lambda-Runtime-Trace-Id`, because the X-Ray SDKs read it
out of the environment and it changes with every invocation.

## Payload formats

`serve` detects the shape of each event and builds a `Request` from it.
The discriminators, checked in this order:

| Format | Detected by |
| --- | --- |
| `Payload::HttpV2` | top-level `"version" == "2.0"` |
| `Payload::Alb` | `requestContext` contains the key `elb` |
| `Payload::HttpV1` | both `httpMethod` and `path` at the top level |

A Lambda Function URL is not a separate case: it uses the v2 format. ALB
is checked before v1 because an ALB event also carries `httpMethod` and
`path`.

An event matching none of the three becomes a function error saying to use
`serve_events` instead.

v2 takes the method from `requestContext.http.method`, the path from
`rawPath`, and the query from `rawQueryString`. v1 and ALB take
`httpMethod` and `path`, and build the query from
`multiValueQueryStringParameters` in preference to
`queryStringParameters`, because only the multi-value form keeps repeats,
re-percent-encoding everything outside the unreserved set.

Headers come from `multiValueHeaders` when the event has them, with the
single-value `headers` map skipped on v1 and ALB so repeats are not
flattened.

## Cookies

v2 keeps cookies out of the header map in both directions. Inbound, the
`cookies` array is folded back into one `cookie` header joined with `"; "`.
Outbound, `Set-Cookie` is kept out of the folded `headers` object and every
value is emitted in the `cookies` array instead, because v2 folds repeated
headers with a comma and `Set-Cookie` is the one header that must never be
folded.

v1 gets both `headers`, comma-folded, and `multiValueHeaders`. ALB gets
`multiValueHeaders` only, plus a `statusDescription` of the form
`"404 Not Found"`, which an ALB refuses a reply without.

## Binary bodies

Inbound, a body with `isBase64Encoded: true` is decoded; otherwise the
string's bytes are taken as they are. A non-string body is a 400.

Outbound, the content type decides. No `Content-Type` at all counts as
textual, which is the 204 and 304 case. Otherwise the type before any `;`
is textual when it starts `text/`, ends `+json` or `+xml`, or is exactly
`application/json`, `application/javascript`, `application/xml`,
`application/x-www-form-urlencoded` or
`application/graphql-response+json`. Everything else goes out base64 with
`isBase64Encoded: true`. A body that claimed to be text and turns out not
to be valid UTF-8 is shipped base64 too, which beats shipping replacement
characters.

## The 6 MB limit

`event::MAX_RESPONSE` is 6 MiB, Lambda's own cap on a synchronous response
payload. A response over it is refused rather than truncated: the caller
gets a 500 and the size goes to `log::error!`.

The check is against the collected body, before base64 expansion, so a
binary body near the limit becomes about a third larger on the wire and
Lambda will refuse it itself. The runtime API client has a separate 8 MiB
inbound guard, since anything past that is the runtime API misbehaving
rather than a large event.

## Errors

A handler error on the HTTP path becomes a **response**, not a function
error: the status from `Error::status_code()` and the generic body, logged
only when it is a 5xx. An HTTP caller wants a status code, and a retry of a
404 helps nobody.

`serve_events` is the other way round. Its `Err(String)` is reported to the
runtime API as a real function error, because the trigger is the thing that
should see it and decide about a retry.

```rust,no_run
use serde_json::{json, Value};
use toxi_core::serverless;

#[tokio::main]
async fn main() -> toxi_core::Result<()> {
    serverless::serve_events(|event: Value| async move {
        let records = event.get("Records").and_then(Value::as_array).map_or(0, Vec::len);
        if records == 0 {
            return Err("no records in the batch".to_string());
        }
        Ok(json!({ "processed": records }))
    })
    .await
}
```

`report_init_error(message)` is for anything that has to happen before the
first poll, such as building a connection pool. It posts to the runtime
API's init error endpoint, after which the process should exit.

## The runtime API connection

Plaintext HTTP/1.1 to the loopback address the sandbox gives, with
`TCP_NODELAY` and the socket kept warm between invocations, dropped only
when a response says `Connection: close`, and retried once on a stale
pooled socket.

The poll for the next invocation has **no timeout** on purpose: the sandbox
is frozen between invocations and that call is what thaws it.
