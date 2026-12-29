//! Cookies, read off the Cookie header.

use super::FromRequest;
use crate::error::Result;
use crate::types::ToxiRequest;

/// Extract cookies from the request
///
/// # Example
/// ```rust
/// use toxi_core::{Cookies, Response, Result};
///
/// async fn handler(cookies: Cookies) -> Result<Response> {
///     if let Some(token) = cookies.get("auth_token") {
///         return Ok(Response::text(token.to_string()));
///     }
///     Ok(Response::text("OK"))
/// }
/// ```
pub struct Cookies {
    cookies: std::collections::HashMap<String, String>,
}

impl Cookies {
    /// Get a cookie value by name.
    pub fn get(&self, name: &str) -> Option<&String> {
        self.cookies.get(name)
    }
    
    /// Check whether a cookie with the given name exists.
    pub fn contains_key(&self, name: &str) -> bool {
        self.cookies.contains_key(name)
    }
    
    /// Iterate over all cookie name-value pairs.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.cookies.iter()
    }
}

impl FromRequest for Cookies {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        // Pre-size the map from the separator count so cookie-heavy
        // requests do not rehash while inserting.
        if let Some(cookie_header) = req.headers().get(http::header::COOKIE) {
            if let Ok(cookie_str) = cookie_header.to_str() {
                let count = cookie_str.bytes().filter(|&b| b == b';').count() + 1;
                let mut cookies_map = std::collections::HashMap::with_capacity(count);
                for cookie_pair in cookie_str.split(';') {
                    let trimmed = cookie_pair.trim();
                    if let Some((name, value)) = trimmed.split_once('=') {
                        cookies_map.insert(name.trim().to_string(), value.trim().to_string());
                    }
                }
                return Ok(Cookies { cookies: cookies_map });
            }
        }

        Ok(Cookies { cookies: std::collections::HashMap::new() })
    }

    #[cfg(feature = "openapi")]
    fn input() -> crate::router::describe::Input {
        crate::router::describe::Input::None
    }
}

