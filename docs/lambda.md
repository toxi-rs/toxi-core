# AWS Lambda

Needs the `lambda` feature. Run the same `Router` as an AWS Lambda function
or as a normal server.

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

`serverless::in_lambda()` is true when `AWS_LAMBDA_RUNTIME_API` is set,
which Lambda does for you. Build for Lambda's custom runtime
(`provided.al2023`) and name the binary `bootstrap`.

## Supported triggers

`serve` accepts events from:

- API Gateway HTTP APIs (payload format 2.0)
- Lambda Function URLs
- API Gateway REST APIs (payload format 1.0)
- Application Load Balancers

Cookies, repeated headers, repeated query parameters and binary bodies are
handled for each format. Text responses (`text/*`, JSON, XML, forms) are
sent as text; everything else is base64-encoded.

Lambda limits a response to 6 MB. A larger response is replaced with a 500
and the size is logged.

A handler error becomes a normal HTTP error response, not a Lambda
function error.

## Other events

For SQS, S3, EventBridge and other non-HTTP triggers, use `serve_events`
with a function from `serde_json::Value` to `Result<Value, String>`. An
`Err` is reported to Lambda as a function error, so the trigger can retry.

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

If setup fails before you start serving (for example, a database pool),
call `serverless::report_init_error(message)` and exit.

The X-Ray trace id is set in `_X_AMZN_TRACE_ID` for each invocation.
