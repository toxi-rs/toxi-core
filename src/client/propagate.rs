//! Which hosts get the trace and deadline headers.

use std::sync::Arc;

/// Where the client puts `traceparent` and `grpc-timeout` on its own.
#[derive(Clone, Debug)]
pub(crate) enum Propagation {
    /// Every host, which is how 4.0.0 behaved.
    Everywhere,
    /// Only these: an exact host, or a suffix kept with its leading dot.
    Hosts(Arc<Vec<String>>),
}

impl Default for Propagation {
    fn default() -> Self {
        Propagation::Hosts(Arc::new(Vec::new()))
    }
}

impl Propagation {
    #[cfg(test)]
    pub(crate) fn hosts(patterns: &[&str]) -> Self {
        let mut p = Propagation::default();
        for pattern in patterns {
            p.add(pattern);
        }
        p
    }

    /// `orders.internal`, or `*.svc.cluster.local` / `.svc.cluster.local`
    /// for every name under it.
    pub(crate) fn add(&mut self, pattern: &str) {
        let pattern = pattern.trim().to_ascii_lowercase();
        let pattern = match pattern.strip_prefix('*') {
            Some(rest) if rest.starts_with('.') => rest.to_string(),
            _ => pattern,
        };
        match self {
            Propagation::Everywhere => {}
            Propagation::Hosts(list) => Arc::make_mut(list).push(pattern),
        }
    }

    pub(crate) fn allows(&self, host: &str) -> bool {
        match self {
            Propagation::Everywhere => true,
            Propagation::Hosts(list) => list.iter().any(|p| matches(p, host)),
        }
    }
}

fn matches(pattern: &str, host: &str) -> bool {
    if pattern.starts_with('.') {
        host.len() > pattern.len()
            && host.as_bytes()[host.len() - pattern.len()..].eq_ignore_ascii_case(pattern.as_bytes())
    } else {
        host.eq_ignore_ascii_case(pattern)
    }
}
