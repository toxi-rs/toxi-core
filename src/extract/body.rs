//! Reading the request body under the server's limits.

use crate::error::{Error, Result};
use crate::types::ToxiRequest;

/// How much request body the server will read, put here by the server.
/// Absent means no limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodyLimit(pub usize);

/// How long a request body may go without delivering a byte, put here by
/// the server. Absent means no idle limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodyIdle(pub std::time::Duration);

/// Read the whole body, refusing anything over the configured limit.
///
/// Counts as it streams rather than collecting first, so a chunked body that
/// never declares a length is held to the same limit as one that does. An
/// upload that stops arriving is cut off after the configured idle window;
/// one that keeps arriving is never cut off, however long it takes.
pub(crate) async fn read_body(req: &mut ToxiRequest) -> Result<bytes::Bytes> {
    use http_body_util::BodyExt;

    let limit = req.extensions().get::<BodyLimit>().map(|l| l.0);
    let idle = req.extensions().get::<BodyIdle>().map(|i| i.0);

    // A declared length over the limit is refused before a byte is read.
    if let Some(max) = limit {
        let declared = req
            .headers()
            .get(http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok());
        if let Some(len) = declared {
            if len > max {
                return Err(Error::PayloadTooLarge(format!(
                    "body declares {len} bytes, limit is {max}"
                )));
            }
        }
    }

    // A body that arrives in one frame is handed straight back. The HTTP/1.1
    // codec always produces one, so this is the difference between copying
    // every request body once and not copying it at all.
    let mut single: Option<bytes::Bytes> = None;
    let mut collected: Option<bytes::BytesMut> = None;
    let mut seen = 0usize;
    let body = req.body_mut();
    loop {
        let next = match idle {
            Some(window) => match tokio::time::timeout(window, body.frame()).await {
                Ok(next) => next,
                Err(_) => {
                    return Err(Error::BadRequest(format!(
                        "request body stalled for more than {window:?}"
                    )))
                }
            },
            None => body.frame().await,
        };
        let Some(frame) = next else { break };
        let frame = frame
            .map_err(crate::error::body_read_error)?;
        let Some(chunk) = frame.data_ref() else {
            continue; // trailers
        };
        if let Some(max) = limit {
            if seen + chunk.len() > max {
                return Err(Error::PayloadTooLarge(format!(
                    "body is larger than the {max} byte limit"
                )));
            }
        }
        seen += chunk.len();

        if let Some(buf) = collected.as_mut() {
            buf.extend_from_slice(chunk);
        } else if let Some(first) = single.take() {
            let mut buf = bytes::BytesMut::with_capacity(first.len() + chunk.len());
            buf.extend_from_slice(&first);
            buf.extend_from_slice(chunk);
            collected = Some(buf);
        } else {
            // Bytes is refcounted; this is a pointer, not the body.
            single = Some(chunk.clone());
        }
    }

    Ok(match (collected, single) {
        (Some(buf), _) => buf.freeze(),
        (None, Some(one)) => one,
        (None, None) => bytes::Bytes::new(),
    })
}
