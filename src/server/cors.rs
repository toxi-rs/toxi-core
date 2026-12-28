//! CORS headers, worked out once per server and matched per request.

use http::header::{
    ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_MAX_AGE, ACCESS_CONTROL_REQUEST_HEADERS,
    ACCESS_CONTROL_REQUEST_METHOD, ORIGIN, VARY,
};
use http::{HeaderMap, HeaderValue};

use crate::router::CorsConfig;

#[derive(Clone)]
enum Origins {
    Any,
    // empty means nobody
    List(Vec<HeaderValue>),
}

impl Default for Origins {
    fn default() -> Self {
        Origins::List(Vec::new())
    }
}

/// CORS headers resolved once at configuration time.
///
/// Joining the method lists and parsing header values on every response
/// costs several allocations per request for values that never change
/// while the server runs.
#[derive(Clone, Default)]
pub(crate) struct ResolvedCors {
    origins: Origins,
    allow_methods: Option<HeaderValue>,
    methods_any: bool,
    allow_headers: Option<HeaderValue>,
    headers_any: bool,
    allow_credentials: bool,
    max_age: Option<HeaderValue>,
}

/// The parts of a request CORS looks at, kept before the request is
/// handed to the router and consumed.
#[derive(Clone, Default)]
pub(crate) struct CorsRequest {
    origin: Option<HeaderValue>,
    method: Option<HeaderValue>,
    headers: Option<HeaderValue>,
}

impl CorsRequest {
    pub(crate) fn from_headers(headers: &HeaderMap) -> Self {
        Self {
            origin: headers.get(ORIGIN).cloned(),
            method: headers.get(ACCESS_CONTROL_REQUEST_METHOD).cloned(),
            headers: headers.get(ACCESS_CONTROL_REQUEST_HEADERS).cloned(),
        }
    }
}

fn joined(list: &[String]) -> Option<HeaderValue> {
    (!list.is_empty())
        .then(|| HeaderValue::from_str(&list.join(", ")).ok())
        .flatten()
}

impl ResolvedCors {
    pub(crate) fn resolve(config: &CorsConfig) -> Self {
        let origins = if config.allowed_origins.iter().any(|o| o == "*") {
            Origins::Any
        } else {
            Origins::List(
                config
                    .allowed_origins
                    .iter()
                    .filter_map(|o| HeaderValue::from_str(o.trim_end_matches('/')).ok())
                    .collect(),
            )
        };
        Self {
            origins,
            allow_methods: joined(&config.allowed_methods),
            methods_any: config.allowed_methods.iter().any(|m| m == "*"),
            allow_headers: joined(&config.allowed_headers),
            headers_any: config.allowed_headers.iter().any(|h| h == "*"),
            allow_credentials: config.allow_credentials,
            max_age: HeaderValue::from_str(&config.max_age.to_string()).ok(),
        }
    }

    /// Whether the answer depends on who asked, which caches need to know.
    fn reflects(&self) -> bool {
        self.allow_credentials || matches!(self.origins, Origins::List(_))
    }

    fn allowed_origin(&self, req: &CorsRequest) -> Option<HeaderValue> {
        match &self.origins {
            // a wildcard with credentials is refused by browsers
            Origins::Any if !self.allow_credentials => Some(HeaderValue::from_static("*")),
            Origins::Any => req.origin.clone(),
            Origins::List(list) => {
                let origin = req.origin.as_ref()?;
                list.iter()
                    .any(|o| o.as_bytes().eq_ignore_ascii_case(origin.as_bytes()))
                    .then(|| origin.clone())
            }
        }
    }

    /// Stamp the headers this request earned. An origin that is not
    /// allowed gets none, which is how a browser is told no.
    pub(crate) fn apply(&self, headers: &mut HeaderMap, req: &CorsRequest) {
        if self.reflects() {
            add_vary_origin(headers);
        }
        let Some(origin) = self.allowed_origin(req) else {
            return;
        };
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin);

        // "*" is only a wildcard without credentials. With them it is the
        // literal name, so echo what the preflight asked for.
        let cred = self.allow_credentials;
        let methods = if cred && self.methods_any { req.method.clone() } else { self.allow_methods.clone() };
        if let Some(methods) = methods {
            headers.insert(ACCESS_CONTROL_ALLOW_METHODS, methods);
        }
        let allowed = if cred && self.headers_any { req.headers.clone() } else { self.allow_headers.clone() };
        if let Some(allowed) = allowed {
            headers.insert(ACCESS_CONTROL_ALLOW_HEADERS, allowed);
        }

        if cred {
            headers.insert(ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
        }
        if let Some(max_age) = &self.max_age {
            headers.insert(ACCESS_CONTROL_MAX_AGE, max_age.clone());
        }
    }
}

fn add_vary_origin(headers: &mut HeaderMap) {
    let already = headers.get_all(VARY).iter().any(|v| {
        v.to_str()
            .map(|s| s.split(',').any(|p| p.trim().eq_ignore_ascii_case("origin") || p.trim() == "*"))
            .unwrap_or(false)
    });
    if !already {
        headers.append(VARY, HeaderValue::from_static("origin"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(origin: &str) -> CorsRequest {
        let mut h = HeaderMap::new();
        h.insert(ORIGIN, HeaderValue::from_str(origin).unwrap());
        CorsRequest::from_headers(&h)
    }

    #[test]
    fn vary_is_not_repeated() {
        let cors = ResolvedCors::resolve(&CorsConfig::restrictive().allow_origin("https://a.example"));
        let mut h = HeaderMap::new();
        h.insert(VARY, HeaderValue::from_static("accept-encoding, Origin"));
        cors.apply(&mut h, &req("https://a.example"));
        assert_eq!(h.get_all(VARY).iter().count(), 1);
    }

    #[test]
    fn a_trailing_slash_in_the_config_still_matches() {
        let cors = ResolvedCors::resolve(&CorsConfig::restrictive().allow_origin("https://a.example/"));
        let mut h = HeaderMap::new();
        cors.apply(&mut h, &req("https://a.example"));
        assert_eq!(h[ACCESS_CONTROL_ALLOW_ORIGIN], "https://a.example");
    }
}
