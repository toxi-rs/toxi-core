//! Knowing when a response is finished, not just returned.
//!
//! Used by the Vercel adapter to say when an invocation ends and by `idle-exit` to
//! count requests in flight. Both need the moment the last byte is handed
//! over, which for a streamed body is long after the handler returns.

use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;

use crate::types::{Body, BodyError, ToxiResponse};

/// Keep `guard` alive until `response` has been sent.
///
/// Bytes already in hand are written straight after the handler returns,
/// so the guard goes now. Wrapping them would turn a sized reply into a
/// chunked one. A streamed body carries the guard and drops it with itself.
pub(crate) fn hold_until_sent<G: Send + Sync + Unpin + 'static>(response: ToxiResponse, guard: G) -> ToxiResponse {
    let (parts, body) = response.0.into_parts();
    let body = match body {
        b @ (Body::Empty | Body::Full(_)) => {
            drop(guard);
            b
        }
        other => Body::new(Held { body: other, _guard: guard }),
    };
    ToxiResponse(http::Response::from_parts(parts, body))
}

struct Held<G> {
    body: Body,
    _guard: G,
}

impl<G: Unpin> http_body::Body for Held<G> {
    type Data = Bytes;
    type Error = BodyError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, BodyError>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}
