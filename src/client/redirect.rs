//! Following redirects, when the app asks for it.

use http::{header, HeaderMap, Method, StatusCode, Uri};

/// Whether and how far the client follows a redirect. Off unless set.
///
/// ```rust,no_run
/// use toxi_core::client::{Client, RedirectPolicy};
///
/// # fn run() -> Result<(), Box<dyn std::error::Error>> {
/// let http = Client::builder()
///     .redirect(RedirectPolicy::follow(5))
///     .build()?;
/// # Ok(())
/// # }
/// ```
///
/// - Up to `max` hops. Past that the last redirect response comes back as
///   it is, so its status and `location` can still be read.
/// - The same scheme only, unless [`any_scheme`](Self::any_scheme) is set.
/// - When a hop goes to another origin (scheme, host or port), the
///   `authorization`, `proxy-authorization` and `cookie` headers are left
///   off, default headers included.
/// - 303 turns any method but HEAD into a GET with no body, and 301 or 302
///   do the same to a POST. 307 and 308 send the same method and body
///   again; a streamed body cannot be sent twice, so those come back
///   unfollowed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RedirectPolicy {
    max: usize,
    any_scheme: bool,
}

impl RedirectPolicy {
    /// Never follow. The default.
    pub fn none() -> Self {
        Self::default()
    }

    /// Follow up to `max` redirects on the same scheme.
    pub fn follow(max: usize) -> Self {
        Self { max, any_scheme: false }
    }

    /// Follow between http and https as well, in either direction.
    pub fn any_scheme(mut self) -> Self {
        self.any_scheme = true;
        self
    }

    pub(crate) fn max(&self) -> usize {
        self.max
    }

    /// Where to go next, if this response is a redirect this policy follows.
    pub(crate) fn next(&self, from: &Uri, status: StatusCode, headers: &HeaderMap) -> Option<Uri> {
        if !matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
            return None;
        }
        let location = headers.get(header::LOCATION)?.to_str().ok()?;
        let to = resolve(from, location)?;
        if !self.any_scheme && to.scheme() != from.scheme() {
            return None;
        }
        Some(to)
    }
}

/// The method the next hop uses, and whether the body goes with it.
pub(crate) fn rewrite(status: StatusCode, method: &Method) -> (Method, bool) {
    match status.as_u16() {
        303 if method != Method::HEAD => (Method::GET, false),
        301 | 302 if method == Method::POST => (Method::GET, false),
        _ => (method.clone(), true),
    }
}

pub(crate) fn same_origin(a: &Uri, b: &Uri) -> bool {
    a.scheme() == b.scheme()
        && a.host().map(str::to_ascii_lowercase) == b.host().map(str::to_ascii_lowercase)
        && a.port_u16().or_else(|| default_port(a)) == b.port_u16().or_else(|| default_port(b))
}

fn default_port(u: &Uri) -> Option<u16> {
    match u.scheme_str() {
        Some("https") => Some(443),
        Some("http") => Some(80),
        _ => None,
    }
}

/// Headers that prove who the caller is, left off on another origin.
pub(crate) const SENSITIVE: [header::HeaderName; 3] =
    [header::AUTHORIZATION, header::PROXY_AUTHORIZATION, header::COOKIE];

/// A `location` value against the URL it came from. Only http and https
/// come out.
pub(crate) fn resolve(base: &Uri, location: &str) -> Option<Uri> {
    let location = location.trim();
    let scheme = base.scheme_str().unwrap_or("http");
    let joined = if location.contains("://") {
        location.to_string()
    } else if let Some(rest) = location.strip_prefix("//") {
        format!("{scheme}://{rest}")
    } else {
        let authority = base.authority()?.as_str();
        if location.starts_with('/') {
            format!("{scheme}://{authority}{location}")
        } else {
            let path = base.path();
            let dir = &path[..path.rfind('/').map_or(0, |i| i + 1)];
            let dir = if dir.is_empty() { "/" } else { dir };
            format!("{scheme}://{authority}{dir}{location}")
        }
    };
    let uri: Uri = joined.parse().ok()?;
    match uri.scheme_str() {
        Some("http") | Some("https") if uri.authority().is_some() => Some(uri),
        _ => None,
    }
}
