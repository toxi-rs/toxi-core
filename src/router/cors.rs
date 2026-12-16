//! Framework-level CORS configuration, applied by the server rather than
//! by a tower layer - a body-type-changing layer cannot sit on an Endpoint.

/// CORS configuration for the Router
#[derive(Clone, Debug)]
pub struct CorsConfig {
    /// Allowed origins (e.g., "http://localhost:3000")
    /// Use "*" to allow all origins
    pub allowed_origins: Vec<String>,
    /// Allowed HTTP methods (e.g., "GET", "POST", "PUT", "DELETE")
    /// Empty means allow all methods
    pub allowed_methods: Vec<String>,
    /// Allowed HTTP headers (e.g., "Content-Type", "Authorization")
    /// Empty means allow all headers
    pub allowed_headers: Vec<String>,
    /// Whether to allow credentials (cookies, authorization headers)
    pub allow_credentials: bool,
    /// Max age for CORS preflight cache (in seconds)
    pub max_age: u32,
}

impl Default for CorsConfig {
    fn default() -> Self {
        Self {
            allowed_origins: vec!["*".to_string()],
            allowed_methods: vec!["GET".to_string(), "POST".to_string(), "PUT".to_string(), "DELETE".to_string(), "OPTIONS".to_string(), "PATCH".to_string()],
            allowed_headers: vec!["*".to_string()],
            allow_credentials: false,
            max_age: 3600,
        }
    }
}

impl CorsConfig {
    /// Create a new CORS config that allows everything (useful for development)
    pub fn permissive() -> Self {
        Self::default()
    }

    /// Create a new CORS config with no allowed origins (restrictive default)
    pub fn restrictive() -> Self {
        Self {
            allowed_origins: Vec::new(),
            allowed_methods: vec!["GET".to_string(), "POST".to_string()],
            allowed_headers: vec!["Content-Type".to_string()],
            allow_credentials: false,
            max_age: 3600,
        }
    }

    /// Builder: add an allowed origin.
    pub fn allow_origin(mut self, origin: &str) -> Self {
        self.allowed_origins.push(origin.to_string());
        self
    }

    /// Builder: add an allowed HTTP method.
    pub fn allow_method(mut self, method: &str) -> Self {
        self.allowed_methods.push(method.to_string());
        self
    }

    /// Builder: add an allowed HTTP header.
    pub fn allow_header(mut self, header: &str) -> Self {
        self.allowed_headers.push(header.to_string());
        self
    }

    /// Builder: enable credentials (cookies, authorization headers).
    pub fn credentials(mut self) -> Self {
        self.allow_credentials = true;
        self
    }

    /// Builder: set the max age for CORS preflight cache (in seconds).
    pub fn max_age(mut self, seconds: u32) -> Self {
        self.max_age = seconds;
        self
    }
}
