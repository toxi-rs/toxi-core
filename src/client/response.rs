//! What comes back from an outbound call.

use bytes::Bytes;
use http::{HeaderMap, StatusCode, Version};
use http_body_util::BodyExt;

use std::future::Future;

use super::error::ClientError;
use crate::types::Body;

/// A response whose head has arrived. The body has not been read yet.
///
/// The body is the same [`Body`] the server hands a handler, so a proxy can
/// take it off one and put it on the other without a copy:
///
/// ```rust
/// use toxi_core::client::Client;
/// use toxi_core::{Response, Result};
///
/// async fn proxy(client: &Client, url: &str) -> Result<Response> {
///     let upstream = client.get(url).send().await?;
///     Ok(Response::from(upstream.into_inner()))
/// }
/// ```
pub struct ClientResponse {
    inner: http::Response<Body>,
    url: String,
    deadline: Option<std::time::Duration>,
}

impl ClientResponse {
    pub(crate) fn new(
        inner: http::Response<Body>,
        url: String,
        deadline: Option<std::time::Duration>,
    ) -> Self {
        Self {
            inner,
            url,
            deadline,
        }
    }

    pub fn status(&self) -> StatusCode {
        self.inner.status()
    }

    pub fn headers(&self) -> &HeaderMap {
        self.inner.headers()
    }

    pub fn version(&self) -> Version {
        self.inner.version()
    }

    /// The URL the call went to, after any scheme and authority the builder
    /// filled in.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Turn a status the caller treats as a failure into one.
    ///
    /// Not automatic: a 404 is an answer for plenty of callers.
    pub fn error_for_status(self) -> Result<Self, ClientError> {
        if self.inner.status().is_client_error() || self.inner.status().is_server_error() {
            return Err(ClientError::Status {
                url: self.url,
                status: self.inner.status(),
            });
        }
        Ok(self)
    }

    /// The whole body, inside whatever is left of the call's deadline.
    pub async fn bytes(self) -> Result<Bytes, ClientError> {
        let url = self.url;
        let collect = self.inner.into_body().collect();
        let collected = match self.deadline {
            Some(left) => match tokio::time::timeout(left, collect).await {
                Ok(r) => r,
                Err(_) => {
                    return Err(ClientError::Timeout {
                        url,
                        after: left,
                    })
                }
            },
            None => collect.await,
        };
        collected
            .map(|c| c.to_bytes())
            .map_err(|e| ClientError::Body {
                url,
                detail: e.to_string(),
            })
    }

    /// The whole body as UTF-8.
    pub async fn text(self) -> Result<String, ClientError> {
        let url = self.url.clone();
        let bytes = self.bytes().await?;
        String::from_utf8(bytes.to_vec()).map_err(|e| ClientError::Decode {
            url,
            detail: e.to_string(),
        })
    }

    /// The whole body, deserialized.
    pub async fn json<T: serde::de::DeserializeOwned>(self) -> Result<T, ClientError> {
        let url = self.url.clone();
        let bytes = self.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|e| ClientError::Decode {
            url,
            detail: e.to_string(),
        })
    }

    /// The body, unread, for streaming it somewhere.
    ///
    /// This one is not bounded: it is the response's own body, handed over
    /// without a copy, which is what a proxy wants. The deadline covers the
    /// head and the buffered readers above, both for free.
    /// [`ClientResponse::into_bounded_body`] puts the rest of the deadline
    /// on the stream, at the cost of one allocation.
    pub fn into_body(self) -> Body {
        self.inner.into_body()
    }

    /// The whole response, head and body, ready to be returned from a
    /// handler.
    pub fn into_inner(self) -> http::Response<Body> {
        self.inner
    }

    /// Split into parts and body.
    pub fn into_parts(self) -> (http::response::Parts, Body) {
        self.inner.into_parts()
    }

    /// How long the body has left before the deadline, if there is one.
    pub fn time_left(&self) -> Option<std::time::Duration> {
        self.deadline
    }
}

impl std::fmt::Debug for ClientResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientResponse")
            .field("status", &self.inner.status())
            .field("url", &self.url)
            .finish()
    }
}

impl From<ClientResponse> for crate::types::ToxiResponse {
    fn from(res: ClientResponse) -> Self {
        crate::types::ToxiResponse::new(res.inner)
    }
}

/// A body that fails once the call's deadline has passed.
///
/// The buffered readers get the deadline for free, because they are one
/// `timeout` around a `collect`. A body the caller streams somewhere needs
/// this, and it costs an allocation, which is why it is a call and not the
/// default.
struct DeadlineBody {
    inner: Body,
    sleep: std::pin::Pin<Box<tokio::time::Sleep>>,
    after: std::time::Duration,
}

impl http_body::Body for DeadlineBody {
    type Data = bytes::Bytes;
    type Error = crate::types::BodyError;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>>
    {
        use std::task::Poll;
        let this = self.get_mut();
        if this.sleep.as_mut().poll(cx).is_ready() {
            let after = this.after;
            return Poll::Ready(Some(Err(crate::types::BodyError::new(format!(
                "client: response body did not finish inside {after:?}"
            )))));
        }
        std::pin::Pin::new(&mut this.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

impl ClientResponse {
    /// The body, unread, with the rest of the call's deadline on it.
    ///
    /// Use this where [`ClientResponse::into_body`] would leave a stream
    /// unbounded. The body fails rather than hanging when the deadline
    /// passes, and a failed body is a truncated transfer on the wire, which
    /// is what the far end needs to see.
    pub fn into_bounded_body(self) -> Body {
        match self.deadline {
            Some(after) => Body::new(DeadlineBody {
                inner: self.inner.into_body(),
                sleep: Box::pin(tokio::time::sleep(after)),
                after,
            }),
            None => self.inner.into_body(),
        }
    }
}
