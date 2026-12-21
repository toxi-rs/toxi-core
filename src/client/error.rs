//! What an outbound call can fail with.
//!
//! The split matters because it is what a retry policy decides on. A call
//! that never reached the server can be sent again; one that timed out may
//! have been handled already and sending it again doubles the load on
//! whatever is already too slow.

use std::time::Duration;

use http::StatusCode;

use crate::error::Error;

/// An outbound call that did not produce a response, or produced one the
/// caller asked to treat as a failure.
#[derive(Debug)]
pub enum ClientError {
    /// The request could not be built: a bad URI, a header that is not valid.
    /// Nothing was sent.
    Request(String),
    /// No connection was established. Refused, reset, DNS, a TLS handshake
    /// that failed. The server did not see the request.
    Connect { url: String, detail: String },
    /// Connecting did not finish inside `connect_timeout`.
    ConnectTimeout { url: String, after: Duration },
    /// The request went out and no complete response came back in time.
    Timeout { url: String, after: Duration },
    /// The exchange broke after the request was sent.
    Protocol { url: String, detail: String },
    /// The response body failed part way through.
    Body { url: String, detail: String },
    /// The body arrived and was not what was asked for.
    Decode { url: String, detail: String },
    /// A status [`crate::client::ClientResponse::error_for_status`] was told
    /// to refuse.
    Status { url: String, status: StatusCode },
    /// The circuit breaker for this host is open and nothing was sent.
    CircuitOpen { host: String },
}

impl ClientError {
    /// The request never reached the server, so sending it again is not a
    /// second execution of anything.
    ///
    /// A connect timeout is not in here. A host that accepts the SYN and then
    /// goes quiet is usually a host that is already overloaded, and the
    /// answer to that is not a second connection. [`crate::client::RetryPolicy::on_connect_timeout`]
    /// turns it on for anyone who has decided otherwise.
    pub fn is_connect(&self) -> bool {
        matches!(self, ClientError::Connect { .. })
    }

    /// Either timeout.
    pub fn is_timeout(&self) -> bool {
        matches!(
            self,
            ClientError::Timeout { .. } | ClientError::ConnectTimeout { .. }
        )
    }

    /// The connect attempt specifically.
    pub fn is_connect_timeout(&self) -> bool {
        matches!(self, ClientError::ConnectTimeout { .. })
    }

    /// A status the caller refused.
    pub fn status(&self) -> Option<StatusCode> {
        match self {
            ClientError::Status { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// The breaker refused to try.
    pub fn is_circuit_open(&self) -> bool {
        matches!(self, ClientError::CircuitOpen { .. })
    }

    /// Whether this counts as the downstream being unhealthy, for the
    /// breaker. A URI the caller built wrong is not the downstream's fault.
    pub(crate) fn counts_against_host(&self) -> bool {
        !matches!(
            self,
            ClientError::Request(_) | ClientError::Decode { .. } | ClientError::CircuitOpen { .. }
        )
    }
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Request(m) => write!(f, "client: bad request: {m}"),
            ClientError::Connect { url, detail } => write!(f, "client: connect {url}: {detail}"),
            ClientError::ConnectTimeout { url, after } => {
                write!(f, "client: connect {url} timed out after {after:?}")
            }
            ClientError::Timeout { url, after } => {
                write!(f, "client: {url} timed out after {after:?}")
            }
            ClientError::Protocol { url, detail } => write!(f, "client: {url}: {detail}"),
            ClientError::Body { url, detail } => write!(f, "client: {url} body: {detail}"),
            ClientError::Decode { url, detail } => write!(f, "client: {url} decode: {detail}"),
            ClientError::Status { url, status } => write!(f, "client: {url} answered {status}"),
            ClientError::CircuitOpen { host } => {
                write!(f, "client: circuit open for {host}, not calling")
            }
        }
    }
}

impl std::error::Error for ClientError {}

impl From<ClientError> for Error {
    fn from(e: ClientError) -> Self {
        match &e {
            // The caller built it wrong. That is this process's bug, not the
            // downstream's, and it should not read as a dependency outage.
            ClientError::Request(_) => Error::InternalServerError(e.to_string()),
            ClientError::Decode { .. } => Error::InternalServerError(e.to_string()),
            // A status from a dependency is not this service's status to
            // pass on. A 4xx from it means this process called it wrong,
            // which is a bug here and not something the caller did, and the
            // message names an internal host, so it goes in the log and the
            // caller gets a 500. A handler that knows better matches on
            // ClientError::Status and decides for itself.
            ClientError::Status { status, .. } if status.is_server_error() => {
                Error::ServiceUnavailable(e.to_string())
            }
            ClientError::Status { .. } => Error::InternalServerError(e.to_string()),
            _ => Error::ServiceUnavailable(e.to_string()),
        }
    }
}

/// Turn a hyper-util client error into ours, keeping the distinction between
/// "never connected" and "connected and then something went wrong".
pub(crate) fn from_hyper(
    url: &str,
    err: hyper_util::client::legacy::Error,
    connect_timeout: Duration,
) -> ClientError {
    if err.is_connect() {
        if timed_out(&err) {
            return ClientError::ConnectTimeout {
                url: url.to_string(),
                after: connect_timeout,
            };
        }
        return ClientError::Connect {
            url: url.to_string(),
            detail: chain(&err),
        };
    }
    ClientError::Protocol {
        url: url.to_string(),
        detail: chain(&err),
    }
}

fn timed_out(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = source {
        if let Some(io) = e.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::TimedOut {
                return true;
            }
        }
        source = e.source();
    }
    false
}

fn chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(e) = source {
        out.push_str(": ");
        out.push_str(&e.to_string());
        source = e.source();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_timeout_is_not_a_connect_failure() {
        let t = ClientError::Timeout {
            url: "http://a/b".into(),
            after: Duration::from_secs(1),
        };
        assert!(t.is_timeout());
        assert!(!t.is_connect());
    }

    #[test]
    fn a_downstream_status_does_not_become_the_callers_status_or_leak_its_url() {
        use crate::error::client_message;

        let e: Error = ClientError::Status {
            url: "http://orders.internal:9913/orders?sku=missing".into(),
            status: StatusCode::NOT_FOUND,
        }
        .into();
        // Not a 404 and not a 400: the caller did nothing wrong.
        assert_eq!(e.status_code(), StatusCode::INTERNAL_SERVER_ERROR);
        // And production does not hand them the internal host.
        std::env::remove_var("TOXI_ENV");
        assert!(
            !client_message(&e).contains("orders.internal"),
            "{}",
            client_message(&e)
        );

        let e: Error = ClientError::Status {
            url: "http://orders.internal:9913/orders".into(),
            status: StatusCode::BAD_GATEWAY,
        }
        .into();
        assert_eq!(e.status_code(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(!client_message(&e).contains("orders.internal"));
    }

    #[test]
    fn a_bad_uri_is_this_process_s_fault_not_the_downstream_s() {
        let e: Error = ClientError::Request("no scheme".into()).into();
        assert!(matches!(e, Error::InternalServerError(_)), "{e:?}");

        let e: Error = ClientError::Connect {
            url: "http://a/b".into(),
            detail: "refused".into(),
        }
        .into();
        assert!(matches!(e, Error::ServiceUnavailable(_)), "{e:?}");
    }

    #[test]
    fn a_refused_connection_counts_against_the_host_and_a_bad_uri_does_not() {
        assert!(ClientError::Connect {
            url: "http://a".into(),
            detail: "refused".into()
        }
        .counts_against_host());
        assert!(!ClientError::Request("bad".into()).counts_against_host());
    }
}
