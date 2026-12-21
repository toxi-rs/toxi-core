//! What comes back from an outbound call.

use bytes::Bytes;
use http::{HeaderMap, StatusCode, Version};
use http_body_util::BodyExt;

use super::error::ClientError;
use crate::types::Body;

/// A response whose head has arrived. The body has not been read yet.
///
/// The body is the same [`Body`] the server hands a handler, so a proxy can
/// take it off one and put it on the other without a copy:
///
/// ```rust,ignore
/// let upstream = client.get(url).send().await?;
/// Ok(Response::new(upstream.into_inner()))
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
    /// The call's deadline does not reach past here: it covers the head and
    /// it covers [`ClientResponse::bytes`] and the readers built on it,
    /// because those are bounded. A stream you take out of the response is
    /// yours to bound.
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
