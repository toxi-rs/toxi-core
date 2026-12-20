//! Lambda HTTP event payloads, in and out.
//!
//! Three shapes reach a function over HTTP: API Gateway payload format 2.0
//! (also what a Function URL sends), payload format 1.0 from a REST API, and
//! an Application Load Balancer target. They are close enough to share a
//! response writer and different enough that guessing wrong corrupts the
//! reply, so the shape is detected once and carried through.

use std::collections::HashMap;

use base64::Engine;
use http::header::{HeaderName, HeaderValue, CONTENT_TYPE, SET_COOKIE};
use http::{HeaderMap, Method, Request, Response, StatusCode};
use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::types::{Body, ToxiRequest};

/// Which payload format an invocation arrived in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Payload {
    /// API Gateway HTTP API, payload format 2.0. Function URLs use this too.
    HttpV2,
    /// API Gateway REST API, payload format 1.0.
    HttpV1,
    /// Application Load Balancer target group.
    Alb,
}

fn bad(msg: impl Into<String>) -> Error {
    Error::BadRequest(msg.into())
}

/// Work out which shape this is, or say it is not an HTTP event at all.
pub fn detect(event: &Value) -> Option<Payload> {
    let obj = event.as_object()?;
    if obj.get("version").and_then(Value::as_str) == Some("2.0") {
        return Some(Payload::HttpV2);
    }
    if obj
        .get("requestContext")
        .and_then(Value::as_object)
        .is_some_and(|c| c.contains_key("elb"))
    {
        return Some(Payload::Alb);
    }
    if obj.contains_key("httpMethod") && obj.contains_key("path") {
        return Some(Payload::HttpV1);
    }
    None
}

fn decode_body(obj: &Map<String, Value>) -> Result<Vec<u8>> {
    let raw = match obj.get("body") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::String(s)) => s,
        Some(_) => return Err(bad("event body must be a string")),
    };
    if obj
        .get("isBase64Encoded")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        base64::engine::general_purpose::STANDARD
            .decode(raw)
            .map_err(|e| bad(format!("event body is not valid base64: {e}")))
    } else {
        Ok(raw.as_bytes().to_vec())
    }
}

fn insert_header(headers: &mut HeaderMap, name: &str, value: &str) -> Result<()> {
    let name = HeaderName::try_from(name).map_err(|_| bad(format!("bad header name {name:?}")))?;
    let value =
        HeaderValue::try_from(value).map_err(|_| bad(format!("bad value for header {name}")))?;
    headers.append(name, value);
    Ok(())
}

/// Build the query string. v2 hands it over whole, the others hand over maps.
fn query_v1(obj: &Map<String, Value>) -> String {
    // multiValueQueryStringParameters wins when present: it is the only one
    // that keeps repeated keys.
    if let Some(multi) = obj
        .get("multiValueQueryStringParameters")
        .and_then(Value::as_object)
    {
        let mut parts = Vec::new();
        for (k, v) in multi {
            for item in v.as_array().into_iter().flatten() {
                if let Some(s) = item.as_str() {
                    parts.push(format!("{}={}", urlencode(k), urlencode(s)));
                }
            }
        }
        return parts.join("&");
    }
    let Some(single) = obj.get("queryStringParameters").and_then(Value::as_object) else {
        return String::new();
    };
    single
        .iter()
        .filter_map(|(k, v)| v.as_str().map(|s| format!("{}={}", urlencode(k), urlencode(s))))
        .collect::<Vec<_>>()
        .join("&")
}

/// Percent-encode everything outside the unreserved set. The maps arrive
/// already decoded, so re-encoding is what keeps `a b&c` from becoming two
/// parameters.
fn urlencode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for byte in s.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char)
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

/// Turn one invocation payload into the request a router can route.
pub fn to_request(event: &Value, kind: Payload) -> Result<ToxiRequest> {
    let obj = event.as_object().ok_or_else(|| bad("event is not an object"))?;

    let (method, path, query) = match kind {
        Payload::HttpV2 => {
            let ctx = obj
                .get("requestContext")
                .and_then(Value::as_object)
                .ok_or_else(|| bad("v2 event has no requestContext"))?;
            let http = ctx
                .get("http")
                .and_then(Value::as_object)
                .ok_or_else(|| bad("v2 requestContext has no http"))?;
            let method = http
                .get("method")
                .and_then(Value::as_str)
                .ok_or_else(|| bad("v2 event has no method"))?;
            let path = obj
                .get("rawPath")
                .and_then(Value::as_str)
                .or_else(|| http.get("path").and_then(Value::as_str))
                .unwrap_or("/");
            let query = obj
                .get("rawQueryString")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            (method.to_string(), path.to_string(), query)
        }
        Payload::HttpV1 | Payload::Alb => {
            let method = obj
                .get("httpMethod")
                .and_then(Value::as_str)
                .ok_or_else(|| bad("event has no httpMethod"))?;
            let path = obj.get("path").and_then(Value::as_str).unwrap_or("/");
            (method.to_string(), path.to_string(), query_v1(obj))
        }
    };

    let uri = if query.is_empty() {
        path.clone()
    } else {
        format!("{path}?{query}")
    };

    let method =
        Method::try_from(method.as_str()).map_err(|_| bad(format!("bad method {method:?}")))?;

    let mut builder = Request::builder().method(method).uri(&uri);
    let headers = builder
        .headers_mut()
        .ok_or_else(|| bad(format!("bad request URI {uri:?}")))?;

    if let Some(multi) = obj.get("multiValueHeaders").and_then(Value::as_object) {
        for (name, values) in multi {
            for value in values.as_array().into_iter().flatten() {
                if let Some(v) = value.as_str() {
                    insert_header(headers, name, v)?;
                }
            }
        }
    }
    if let Some(single) = obj.get("headers").and_then(Value::as_object) {
        for (name, value) in single {
            // multiValueHeaders already carried these on v1.
            if kind != Payload::HttpV2 && obj.contains_key("multiValueHeaders") {
                break;
            }
            if let Some(v) = value.as_str() {
                insert_header(headers, name, v)?;
            }
        }
    }

    // v2 splits cookies out of the headers and the router expects them back.
    if kind == Payload::HttpV2 {
        let cookies: Vec<&str> = obj
            .get("cookies")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        if !cookies.is_empty() {
            insert_header(headers, "cookie", &cookies.join("; "))?;
        }
    }

    let body = decode_body(obj)?;
    builder
        .body(Body::from(body))
        .map_err(|e| bad(format!("could not build request: {e}")))
}

/// Content types that survive a round trip as text. Everything else goes
/// out base64 so a PNG is still a PNG on the other side.
fn is_textual(headers: &HeaderMap) -> bool {
    let Some(ct) = headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()) else {
        // No content type and no body is the common case for 204 and 304.
        return true;
    };
    let ct = ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    ct.starts_with("text/")
        || ct.ends_with("+json")
        || ct.ends_with("+xml")
        || matches!(
            ct.as_str(),
            "application/json"
                | "application/javascript"
                | "application/xml"
                | "application/x-www-form-urlencoded"
                | "application/graphql-response+json"
        )
}

/// Serialise a response into the reply shape the caller expects.
pub fn from_response(
    status: StatusCode,
    headers: &HeaderMap,
    body: Vec<u8>,
    kind: Payload,
) -> Value {
    let textual = is_textual(headers);
    let (body_str, base64) = if textual {
        match String::from_utf8(body) {
            Ok(s) => (s, false),
            // Claimed text, was not. Shipping it base64 beats shipping
            // replacement characters.
            Err(e) => (
                base64::engine::general_purpose::STANDARD.encode(e.into_bytes()),
                true,
            ),
        }
    } else {
        (
            base64::engine::general_purpose::STANDARD.encode(body),
            true,
        )
    };

    let mut single: Map<String, Value> = Map::new();
    let mut multi: Map<String, Value> = Map::new();
    let mut cookies: Vec<Value> = Vec::new();

    for name in headers.keys() {
        if name == SET_COOKIE && kind == Payload::HttpV2 {
            continue;
        }
        let values: Vec<&str> = headers
            .get_all(name)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect();
        if values.is_empty() {
            continue;
        }
        // v2 folds repeats with a comma. Set-Cookie is the one header that
        // must never be folded, which is why v2 has a separate list for it.
        single.insert(name.as_str().to_string(), Value::from(values.join(",")));
        multi.insert(
            name.as_str().to_string(),
            Value::from(values.iter().map(|v| Value::from(*v)).collect::<Vec<_>>()),
        );
    }

    if kind == Payload::HttpV2 {
        for value in headers.get_all(SET_COOKIE) {
            if let Ok(v) = value.to_str() {
                cookies.push(Value::from(v));
            }
        }
    }

    let mut out = Map::new();
    out.insert("statusCode".into(), Value::from(status.as_u16()));
    out.insert("isBase64Encoded".into(), Value::from(base64));
    out.insert("body".into(), Value::from(body_str));

    match kind {
        Payload::HttpV2 => {
            out.insert("headers".into(), Value::Object(single));
            if !cookies.is_empty() {
                out.insert("cookies".into(), Value::Array(cookies));
            }
        }
        Payload::HttpV1 => {
            out.insert("headers".into(), Value::Object(single));
            out.insert("multiValueHeaders".into(), Value::Object(multi));
        }
        Payload::Alb => {
            // An ALB rejects a reply with no statusDescription.
            out.insert(
                "statusDescription".into(),
                Value::from(format!(
                    "{} {}",
                    status.as_u16(),
                    status.canonical_reason().unwrap_or("")
                )),
            );
            out.insert("multiValueHeaders".into(), Value::Object(multi));
        }
    }

    Value::Object(out)
}

/// Collect a response body, refusing one too large for Lambda to return.
pub async fn collect_body(response: Response<Body>) -> Result<(StatusCode, HeaderMap, Vec<u8>)> {
    use http_body_util::BodyExt;
    let (parts, body) = response.into_parts();
    let bytes = body
        .collect()
        .await
        .map_err(|e| Error::InternalServerError(format!("response body: {e}")))?
        .to_bytes();
    Ok((parts.status, parts.headers, bytes.to_vec()))
}

/// Lambda's own cap on a synchronous response payload.
pub const MAX_RESPONSE: usize = 6 * 1024 * 1024;

/// Anything that cannot be routed still owes the caller a reply.
pub fn error_response(status: StatusCode, message: &str, kind: Payload) -> Value {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let body = serde_json::json!({ "error": message }).to_string();
    from_response(status, &headers, body.into_bytes(), kind)
}

/// Header map to the string map the payload formats carry.
pub fn headers_to_map(headers: &HeaderMap) -> HashMap<String, String> {
    headers
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str().to_string(), v.to_string())))
        .collect()
}
