//! Building one outbound call.

use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Uri};

use super::error::ClientError;
use super::response::ClientResponse;
use super::Client;
use crate::types::Body;

/// The body of an outbound request, and whether it can be sent twice.
pub(crate) enum ReqBody {
    Empty,
    /// Bytes in hand. A retry can send them again.
    Bytes(Bytes),
    /// Somebody else's stream. It can only go out once, so a retry policy
    /// does not apply to it however it is configured.
    Stream(Option<Body>),
}

impl ReqBody {
    pub(crate) fn replayable(&self) -> bool {
        !matches!(self, ReqBody::Stream(_))
    }

    /// A copy for sending again, if it can be.
    pub(crate) fn try_clone(&self) -> Option<ReqBody> {
        match self {
            ReqBody::Empty => Some(ReqBody::Empty),
            ReqBody::Bytes(b) => Some(ReqBody::Bytes(b.clone())),
            ReqBody::Stream(_) => None,
        }
    }

    pub(crate) fn take(&mut self) -> Body {
        match self {
            ReqBody::Empty => Body::Empty,
            ReqBody::Bytes(b) => Body::Full(Some(b.clone())),
            ReqBody::Stream(slot) => slot.take().unwrap_or(Body::Empty),
        }
    }
}

/// One call, not yet sent.
///
/// Nothing here returns a `Result`. A body that will not serialize, or a
/// header name that is not one, is held on the builder and comes back out
/// of [`send`](Self::send) as a [`ClientError::Request`], so the chain
/// stays unbroken.
///
/// ```rust,no_run
/// # use toxi_core::client::{Client, ClientResponse, ClientError};
/// # async fn run(client: Client, rid: &str, order: &serde_json::Value)
/// #     -> Result<ClientResponse, ClientError> {
/// let res = client
///     .post("http://orders.internal/orders")
///     .header("x-request-id", rid)
///     .json(order)
///     .send()
///     .await?;
/// # Ok(res)
/// # }
/// ```
pub struct RequestBuilder {
    client: Client,
    method: Method,
    uri: Result<Uri, ClientError>,
    headers: HeaderMap,
    body: ReqBody,
    timeout: Option<Option<Duration>>,
    propagate: bool,
}

impl RequestBuilder {
    pub(crate) fn new(client: Client, method: Method, url: &str) -> Self {
        let uri = url.parse::<Uri>().map_err(|e| {
            ClientError::Request(format!("{url:?} is not a url: {e}"))
        });
        let uri = uri.and_then(|u| {
            match u.scheme_str() {
                Some("http") | Some("https") => {}
                Some(other) => {
                    return Err(ClientError::Request(format!(
                        "{url:?} has scheme {other:?}, only http and https are sent"
                    )))
                }
                None => {
                    return Err(ClientError::Request(format!(
                        "{url:?} has no scheme, give an absolute url"
                    )))
                }
            }
            if u.authority().is_none() {
                return Err(ClientError::Request(format!("{url:?} has no host")));
            }
            Ok(u)
        });

        Self {
            client,
            method,
            uri,
            headers: HeaderMap::new(),
            body: ReqBody::Empty,
            timeout: None,
            propagate: false,
        }
    }

    /// Add a header. A name or value that is not valid fails the call rather
    /// than being dropped quietly.
    pub fn header<K, V>(mut self, name: K, value: V) -> Self
    where
        K: TryInto<HeaderName>,
        V: TryInto<HeaderValue>,
    {
        match (name.try_into(), value.try_into()) {
            (Ok(name), Ok(value)) => {
                self.headers.append(name, value);
            }
            _ => {
                if self.uri.is_ok() {
                    self.uri = Err(ClientError::Request("invalid header".into()));
                }
            }
        }
        self
    }

    /// Add every header in the map. This is how metadata crosses a hop:
    /// a request id, a tenant, a deadline.
    pub fn headers(mut self, headers: &HeaderMap) -> Self {
        for (name, value) in headers {
            self.headers.append(name.clone(), value.clone());
        }
        self
    }

    /// Bearer token, which is most of what an internal call authenticates
    /// with.
    pub fn bearer(self, token: &str) -> Self {
        self.header(http::header::AUTHORIZATION, format!("Bearer {token}"))
    }

    /// A body already in memory. Replayable, so a retry policy applies.
    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = ReqBody::Bytes(body.into());
        self
    }

    /// Serialize and send as `application/json`.
    pub fn json<T: serde::Serialize>(mut self, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(bytes) => {
                if !self.headers.contains_key(http::header::CONTENT_TYPE) {
                    self.headers.insert(
                        http::header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                }
                self.body = ReqBody::Bytes(Bytes::from(bytes));
            }
            Err(e) => {
                if self.uri.is_ok() {
                    self.uri = Err(ClientError::Request(format!("json: {e}")));
                }
            }
        }
        self
    }

    /// Hand a body straight through, without buffering it.
    ///
    /// This is the proxy case: the body a handler was given goes out on the
    /// next hop as it arrives. A streamed body cannot be replayed, so the
    /// retry policy does not apply to this call however it is configured.
    pub fn stream(mut self, body: Body) -> Self {
        self.body = ReqBody::Stream(Some(body));
        self
    }

    /// Override the client's deadline for this one call.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(Some(timeout));
        self
    }

    /// Let this one call run without a deadline.
    ///
    /// A long download or a server-sent-event stream is the honest use.
    /// Everything else wants a number: an outbound call with no bound is the
    /// usual way one slow dependency takes out everything upstream of it.
    pub fn no_timeout(mut self) -> Self {
        self.timeout = Some(None);
        self
    }

    /// Send `traceparent` and `grpc-timeout` on this call, whatever the
    /// host. See [`ClientBuilder::propagate_to`](crate::client::ClientBuilder::propagate_to)
    /// for the hosts that always get them.
    pub fn propagate_context(mut self) -> Self {
        self.propagate = true;
        self
    }

    /// Send it.
    pub async fn send(self) -> Result<ClientResponse, ClientError> {
        let uri = self.uri?;
        let timeout = match self.timeout {
            Some(t) => t,
            None => self.client.default_timeout(),
        };
        let policy = self.client.redirect_policy();
        if policy.max() == 0 {
            return self
                .client
                .execute(self.method, uri, self.headers, self.body, timeout, self.propagate, false)
                .await;
        }
        follow(self.client, policy, self.method, uri, self.headers, self.body, timeout, self.propagate)
            .await
    }
}

/// The call, then each redirect the policy allows, inside one deadline.
#[allow(clippy::too_many_arguments)]
async fn follow(
    client: Client,
    policy: super::RedirectPolicy,
    mut method: Method,
    mut uri: Uri,
    mut headers: HeaderMap,
    mut body: ReqBody,
    timeout: Option<Duration>,
    propagate: bool,
) -> Result<ClientResponse, ClientError> {
    use super::redirect::{rewrite, same_origin, SENSITIVE};
    let started = std::time::Instant::now();
    let origin = uri.clone();
    let mut hops = 0;
    loop {
        let left = timeout.map(|t| t.saturating_sub(started.elapsed()));
        let again = body.try_clone();
        let strip = !same_origin(&origin, &uri);
        let res = client
            .execute(method.clone(), uri.clone(), headers.clone(), body, left, propagate, strip)
            .await?;
        if hops >= policy.max() {
            return Ok(res);
        }
        let Some(next) = policy.next(&uri, res.status(), res.headers()) else {
            return Ok(res);
        };
        let (next_method, keep_body) = rewrite(res.status(), &method);
        body = if keep_body {
            match again {
                Some(b) => b,
                None => return Ok(res),
            }
        } else {
            headers.remove(http::header::CONTENT_TYPE);
            headers.remove(http::header::CONTENT_LENGTH);
            ReqBody::Empty
        };
        if !same_origin(&uri, &next) {
            for name in &SENSITIVE {
                headers.remove(name);
            }
        }
        method = next_method;
        uri = next;
        hops += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Client;

    #[tokio::test]
    async fn a_url_with_no_scheme_fails_before_anything_is_sent() {
        let c = Client::new().unwrap();
        let err = c.get("orders:9913/x").send().await.unwrap_err();
        assert!(matches!(err, ClientError::Request(_)), "{err}");

        let err = c.get("ftp://a/b").send().await.unwrap_err();
        assert!(err.to_string().contains("only http and https"), "{err}");
    }

    #[test]
    fn a_streamed_body_is_not_replayable_and_bytes_are() {
        assert!(ReqBody::Bytes(Bytes::from_static(b"x")).replayable());
        assert!(ReqBody::Empty.replayable());
        assert!(!ReqBody::Stream(Some(Body::Empty)).replayable());
    }
}
