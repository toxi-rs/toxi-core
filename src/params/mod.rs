//! Path parameters captured by the router.
//!
//! Captured segments stay exactly as they appeared in the URI. The router used
//! to park them in a `serde_json::Value`, which quietly turned `/docs/3.2` into
//! the number `3.2` and `/users/42` into `42`, so reading them back as a string
//! produced `None`. They are strings here, always, and nothing is parsed until a
//! handler asks for a concrete type through [`Path`](crate::extract::Path).

use std::fmt;
use std::sync::Arc;

use serde::de::Error as DeError;

/// One captured segment, borrowed from the [`Params`] that holds it.
///
/// Derefs to `str`, so most string operations work directly. [`as_str`] returns
/// an `Option` to keep the `serde_json::Value` reading style working; it is
/// always `Some`.
///
/// [`as_str`]: ParamValue::as_str
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ParamValue<'a>(&'a str);

impl<'a> ParamValue<'a> {
    /// The captured text. Never `None`; the `Option` exists so that code written
    /// against the old `serde_json::Value` parameters keeps compiling.
    pub fn as_str(&self) -> Option<&'a str> {
        Some(self.0)
    }

    /// The captured text, without the `Option`.
    pub fn get(&self) -> &'a str {
        self.0
    }

    /// Parse the captured text into `T`.
    pub fn parse<T: std::str::FromStr>(&self) -> std::result::Result<T, T::Err> {
        self.0.parse()
    }
}

impl std::ops::Deref for ParamValue<'_> {
    type Target = str;
    fn deref(&self) -> &str {
        self.0
    }
}

impl AsRef<str> for ParamValue<'_> {
    fn as_ref(&self) -> &str {
        self.0
    }
}

impl fmt::Display for ParamValue<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl PartialEq<str> for ParamValue<'_> {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for ParamValue<'_> {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

/// The parameters captured for one matched route, in the order the pattern
/// declares them.
///
/// Routes rarely declare more than a handful of parameters, so lookup is a
/// linear scan over a flat vector - fewer allocations and better locality than
/// a hash map at this size.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Params {
    entries: Vec<(Arc<str>, Box<str>)>,
}

impl Params {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Reserve room for `n` parameters.
    pub fn with_capacity(n: usize) -> Self {
        Self {
            entries: Vec::with_capacity(n),
        }
    }

    /// Record a captured segment. The name is shared with the compiled route,
    /// so only the value is allocated per request.
    pub fn push(&mut self, name: Arc<str>, value: impl Into<Box<str>>) {
        self.entries.push((name, value.into()));
    }

    /// Look a parameter up by name. The last one wins if a pattern declares the
    /// same name twice.
    pub fn get(&self, name: &str) -> Option<ParamValue<'_>> {
        self.entries
            .iter()
            .rev()
            .find(|(k, _)| &**k == name)
            .map(|(_, v)| ParamValue(v))
    }

    /// The parameter at `index`, in declaration order.
    pub fn get_index(&self, index: usize) -> Option<ParamValue<'_>> {
        self.entries.get(index).map(|(_, v)| ParamValue(v))
    }

    /// Name and value of every parameter, in declaration order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, ParamValue<'_>)> {
        self.entries.iter().map(|(k, v)| (&**k, ParamValue(v)))
    }

    /// How many parameters were captured.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether nothing was captured.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl<'p> IntoIterator for &'p Params {
    type Item = (&'p str, ParamValue<'p>);
    type IntoIter = Box<dyn Iterator<Item = (&'p str, ParamValue<'p>)> + 'p>;
    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

/// What went wrong turning captured segments into a handler's parameter type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamsError(String);

impl ParamsError {
    fn wrong_type(name: &str, value: &str, wanted: &str) -> Self {
        ParamsError(format!(
            "path parameter `{name}` is `{value}`, which is not a valid {wanted}"
        ))
    }

    fn shape(msg: impl Into<String>) -> Self {
        ParamsError(msg.into())
    }

    /// The message, for callers that want to wrap it.
    pub fn message(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ParamsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ParamsError {}

impl DeError for ParamsError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        ParamsError(msg.to_string())
    }
}

mod de;

#[cfg(test)]
mod tests;

