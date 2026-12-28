//! JSON without a second dependency - writing a handler shouldn't mean adding
//! serde_json to your Cargo.toml.
//!
//! ```rust
//! use toxi_core::{json, Json, Response, Result, Value};
//!
//! async fn health() -> Result<Response> {
//!     Ok(Response::json(json!({ "status": "ok" })))
//! }
//!
//! async fn update(Json(body): Json<Value>) -> Result<Response> {
//!     let name = body["name"].as_str().unwrap_or("nobody");
//!     Ok(Response::json(json!({ "greeted": name })))
//! }
//! ```

pub use serde_json::{Map, Number, Value};

/// Parse JSON text.
pub fn parse(text: &str) -> Result<Value, Error> {
    serde_json::from_str(text).map_err(Error)
}

pub fn parse_bytes(bytes: &[u8]) -> Result<Value, Error> {
    serde_json::from_slice(bytes).map_err(Error)
}

/// Straight into your own type.
pub fn from_str<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, Error> {
    serde_json::from_str(text).map_err(Error)
}

pub fn to_string<T: serde::Serialize>(value: &T) -> Result<String, Error> {
    serde_json::to_string(value).map_err(Error)
}

/// Indented, for humans.
pub fn to_string_pretty<T: serde::Serialize>(value: &T) -> Result<String, Error> {
    serde_json::to_string_pretty(value).map_err(Error)
}

pub fn to_vec<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(Error)
}

pub fn to_value<T: serde::Serialize>(value: T) -> Result<Value, Error> {
    serde_json::to_value(value).map_err(Error)
}

pub fn from_value<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, Error> {
    serde_json::from_value(value).map_err(Error)
}

/// What went wrong.
#[derive(Debug)]
pub struct Error(serde_json::Error);

impl Error {
    /// 1-based.
    pub fn line(&self) -> usize {
        self.0.line()
    }

    pub fn column(&self) -> usize {
        self.0.column()
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

impl From<Error> for crate::error::Error {
    fn from(err: Error) -> Self {
        crate::error::Error::BadRequest(format!("invalid JSON: {err}"))
    }
}

/// Build a JSON value inline. Same syntax you already know, routed through
/// `$crate` so the caller needs nothing in its Cargo.toml.
///
/// ```rust
/// use toxi_core::json;
///
/// let body = json!({ "user": { "name": "Alice" }, "count": 42 });
/// assert_eq!(body["user"]["name"], "Alice");
/// ```
#[macro_export]
macro_rules! json {
    ($($tt:tt)*) => {
        $crate::__private::serde_json::json!($($tt)*)
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_round_trip() {
        let value = parse(r#"{"name":"Alice","age":30}"#).unwrap();
        assert_eq!(value["name"].as_str(), Some("Alice"));
        assert_eq!(value["age"].as_u64(), Some(30));
        assert_eq!(to_string(&value).unwrap(), r#"{"age":30,"name":"Alice"}"#);
    }

    #[test]
    fn a_parse_failure_says_where() {
        let err = parse("{\n  \"a\": }").unwrap_err();
        assert_eq!(err.line(), 2);
        assert!(format!("{err}").contains("expected value"), "{err}");
    }

    #[test]
    fn a_parse_failure_becomes_a_bad_request() {
        let err = parse("not json").unwrap_err();
        let as_toxi: crate::error::Error = err.into();
        assert!(matches!(as_toxi, crate::error::Error::BadRequest(_)));
    }

    #[test]
    fn our_own_types_go_both_ways() {
        #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
        struct User {
            name: String,
            age: u8,
        }
        let user = User {
            name: "Bob".into(),
            age: 7,
        };
        let value = to_value(&user).unwrap();
        assert_eq!(value["name"].as_str(), Some("Bob"));
        assert_eq!(from_value::<User>(value).unwrap(), user);
    }

    #[test]
    fn the_macro_needs_no_serde_json_in_scope() {
        // only proves the $crate path resolves; the real check is a caller
        // with no serde_json dep, which is the whole point
        let value = crate::json!({ "ok": true, "items": [1, 2, 3] });
        assert_eq!(value["ok"].as_bool(), Some(true));
        assert_eq!(value["items"][2].as_i64(), Some(3));
    }
}
