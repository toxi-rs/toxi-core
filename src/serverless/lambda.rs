//! AWS Lambda custom runtime, behind the `lambda` feature.
//!
//! A function built on `provided.al2023` is handed `AWS_LAMBDA_RUNTIME_API`
//! and is expected to poll it for work. [`serve`] does that with a router, so
//! the same handlers answer an API Gateway route, a Function URL and a local
//! `toxi dev`. [`serve_events`] does it with a closure, for the triggers that
//! carry no HTTP at all: a queue, a schedule, a bus.
//!
//! Nothing here starts an accept loop or a worker thread. One invocation runs
//! at a time inside a function sandbox, so a second runtime would only cost
//! memory the sandbox is billed for.
//!
//! `docs/lambda.md` has the payload formats and how each is detected, the
//! cookie and binary body rules, and the 6 MB response cap.

use std::future::Future;
use std::time::{Duration, Instant};

use http::StatusCode;
use serde_json::Value;
use tower_service::Service;

use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};

use super::event;
pub use super::client::Client;
pub use super::event::Payload;

/// The environment variable the sandbox sets. Its absence means this process
/// is not a Lambda, which is the check `toxi dev` wants.
pub const RUNTIME_API_ENV: &str = "AWS_LAMBDA_RUNTIME_API";

/// True when this process was started by a Lambda sandbox.
pub fn in_lambda() -> bool {
    std::env::var_os(RUNTIME_API_ENV).is_some()
}

/// What the runtime API said about the invocation in hand.
#[derive(Debug, Clone)]
pub struct Invocation {
    pub request_id: String,
    pub deadline: Option<Duration>,
    pub invoked_arn: Option<String>,
    pub trace_id: Option<String>,
}

fn runtime_addr() -> Result<String> {
    std::env::var(RUNTIME_API_ENV).map_err(|_| {
        Error::InternalServerError(format!(
            "{RUNTIME_API_ENV} is not set, so this process is not running in a Lambda sandbox"
        ))
    })
}

/// Serve HTTP events from the Lambda runtime API until the sandbox goes away.
///
/// Returns only on a runtime API failure. A handler that returns an error
/// becomes a response, not a function error, because an HTTP caller wants a
/// status code and a retry of a 404 helps nobody.
pub async fn serve<S>(service: S) -> Result<()>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    let mut client = Client::new(runtime_addr()?);
    loop {
        let (invocation, event) = match next(&mut client).await {
            Ok(pair) => pair,
            Err(e) => return Err(e),
        };
        let started = Instant::now();
        let reply = handle_http(service.clone(), &event).await;
        finish(&mut client, &invocation, reply, started).await?;
    }
}

/// Serve raw events: SQS, EventBridge, a schedule, anything with no HTTP in
/// it. The closure owns the payload and answers with the JSON Lambda returns.
pub async fn serve_events<F, Fut>(handler: F) -> Result<()>
where
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = std::result::Result<Value, String>> + Send,
{
    let mut client = Client::new(runtime_addr()?);
    loop {
        let (invocation, event) = next(&mut client).await?;
        let started = Instant::now();
        match handler(event).await {
            Ok(value) => {
                let body = serde_json::to_vec(&value)
                    .unwrap_or_else(|_| b"null".to_vec());
                client.respond(&invocation.request_id, &body).await?;
            }
            Err(message) => {
                // A raw event handler failing IS a function error: the
                // trigger should see it and decide about a retry.
                log::error!(
                    "invocation {} failed after {:?}: {message}",
                    invocation.request_id,
                    started.elapsed()
                );
                client
                    .invocation_error(&invocation.request_id, "Handler.Error", &message)
                    .await?;
            }
        }
    }
}

async fn next(client: &mut Client) -> Result<(Invocation, Value)> {
    let raw = client.next_invocation().await?;

    let request_id = raw
        .header("Lambda-Runtime-Aws-Request-Id")
        .unwrap_or_default()
        .to_string();
    let deadline = raw
        .header("Lambda-Runtime-Deadline-Ms")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(remaining_from_epoch_ms);
    let trace_id = raw.header("Lambda-Runtime-Trace-Id").map(str::to_string);
    let invoked_arn = raw
        .header("Lambda-Runtime-Invoked-Function-Arn")
        .map(str::to_string);

    // The X-Ray SDKs read this out of the environment, and it changes per
    // invocation.
    if let Some(trace) = &trace_id {
        std::env::set_var("_X_AMZN_TRACE_ID", trace);
    }

    let event: Value = if raw.body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&raw.body).map_err(|e| {
            Error::BadRequest(format!("invocation payload is not JSON: {e}"))
        })?
    };

    Ok((
        Invocation {
            request_id,
            deadline,
            invoked_arn,
            trace_id,
        },
        event,
    ))
}

fn remaining_from_epoch_ms(deadline_ms: u64) -> Duration {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    Duration::from_millis(deadline_ms.saturating_sub(now))
}

async fn handle_http<S>(mut service: S, event: &Value) -> std::result::Result<Value, String>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Send,
    S::Future: Send,
{
    let Some(kind) = event::detect(event) else {
        return Err(
            "invocation payload is not an API Gateway, Function URL or ALB event. \
             Use toxi_core::serverless::serve_events for other triggers."
                .to_string(),
        );
    };

    let request = match event::to_request(event, kind) {
        Ok(req) => req,
        Err(e) => {
            log::warn!("rejecting malformed event: {e}");
            return Ok(event::error_response(
                StatusCode::BAD_REQUEST,
                "Bad Request",
                kind,
            ));
        }
    };

    let response = match service.call(request).await {
        Ok(response) => response.into_inner(),
        Err(e) => {
            // The error's own status, and a generic body. An internal
            // message belongs in the log, not in the reply.
            let status = e.status_code();
            if status.is_server_error() {
                log::error!("handler failed: {e}");
            }
            return Ok(event::error_response(
                status,
                status.canonical_reason().unwrap_or("Error"),
                kind,
            ));
        }
    };

    let (status, headers, body) = match event::collect_body(response).await {
        Ok(parts) => parts,
        Err(e) => {
            log::error!("could not read response body: {e}");
            return Ok(event::error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                kind,
            ));
        }
    };

    if body.len() > event::MAX_RESPONSE {
        log::error!(
            "response of {} bytes is over the {} byte Lambda limit",
            body.len(),
            event::MAX_RESPONSE
        );
        return Ok(event::error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            kind,
        ));
    }

    Ok(event::from_response(status, &headers, body, kind))
}

async fn finish(
    client: &mut Client,
    invocation: &Invocation,
    reply: std::result::Result<Value, String>,
    started: Instant,
) -> Result<()> {
    match reply {
        Ok(value) => {
            let body = serde_json::to_vec(&value).map_err(|e| {
                Error::InternalServerError(format!("could not serialise reply: {e}"))
            })?;
            log::debug!(
                "invocation {} answered in {:?}",
                invocation.request_id,
                started.elapsed()
            );
            client.respond(&invocation.request_id, &body).await
        }
        Err(message) => {
            log::error!("invocation {} failed: {message}", invocation.request_id);
            client
                .invocation_error(&invocation.request_id, "Runtime.HandlerError", &message)
                .await
        }
    }
}

/// Report a failure that happened before the first poll. Lambda marks the
/// sandbox dead rather than hanging until the first invocation times out.
pub async fn report_init_error(message: &str) {
    let Ok(addr) = runtime_addr() else { return };
    let mut client = Client::new(addr);
    if let Err(e) = client.init_error("Runtime.InitError", message).await {
        log::error!("could not report init error: {e}");
    }
}

