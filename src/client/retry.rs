//! Retry, backoff and jitter.
//!
//! The default is deliberately narrow: a connection that was refused, on a
//! method that is defined to be idempotent, with a replayable body. Every
//! widening is a method you have to call, because every widening is a way to
//! turn a slow downstream into a dead one.

use std::time::Duration;

use http::{Method, StatusCode};

use super::error::ClientError;

/// When to try again, and how long to wait first.
///
/// ```rust
/// use toxi_core::client::RetryPolicy;
/// use toxi_core::StatusCode;
///
/// // the safe default: refused connections, idempotent methods, two retries
/// let policy = RetryPolicy::new();
///
/// // a downstream you have decided is safe to hit twice
/// let policy = RetryPolicy::new().on_status(&[StatusCode::SERVICE_UNAVAILABLE]);
/// # let _ = policy;
/// ```
#[derive(Clone, Debug)]
pub struct RetryPolicy {
    max_retries: u32,
    base: Duration,
    max_backoff: Duration,
    on_connect_timeout: bool,
    on_non_idempotent: bool,
    statuses: Vec<StatusCode>,
    budget: Option<f32>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl RetryPolicy {
    /// Two retries of a refused connection on an idempotent method, 50ms
    /// base, doubling, capped at one second, full jitter.
    pub fn new() -> Self {
        Self {
            max_retries: 2,
            base: Duration::from_millis(50),
            max_backoff: Duration::from_secs(1),
            on_connect_timeout: false,
            on_non_idempotent: false,
            statuses: Vec::new(),
            budget: None,
        }
    }

    /// How many extra attempts. Zero means the policy never fires.
    pub fn max_retries(mut self, n: u32) -> Self {
        self.max_retries = n;
        self
    }

    /// The first wait. Each later one doubles it, up to [`RetryPolicy::max_backoff`].
    pub fn base_delay(mut self, base: Duration) -> Self {
        self.base = base;
        self
    }

    /// The ceiling on a single wait.
    pub fn max_backoff(mut self, max: Duration) -> Self {
        self.max_backoff = max;
        self
    }

    /// Also retry a connect that timed out.
    ///
    /// Off by default. A host that answers the SYN and then stops is usually
    /// saturated, and a second connection is more load on the thing that is
    /// already failing.
    pub fn on_connect_timeout(mut self) -> Self {
        self.on_connect_timeout = true;
        self
    }

    /// Also retry POST and PATCH.
    ///
    /// Off by default, and it stays off unless the call is genuinely safe to
    /// run twice. A refused connection still means the server never saw it,
    /// so this is about the cases where you are not certain of that.
    pub fn on_non_idempotent(mut self) -> Self {
        self.on_non_idempotent = true;
        self
    }

    /// Also retry these response statuses.
    ///
    /// Nothing is in here by default: a response means the server ran, and
    /// whether running it again is sound is something only the caller knows.
    /// 503 and 429 are the usual pair.
    pub fn on_status(mut self, statuses: &[StatusCode]) -> Self {
        self.statuses.extend_from_slice(statuses);
        self
    }

    /// Cap retries at this fraction of the calls made, measured over a
    /// rolling window.
    ///
    /// A client that retries everything during an outage sends two or three
    /// times the traffic at the moment the downstream can least take it.
    /// `0.2` means retries never add more than a fifth.
    pub fn budget(mut self, ratio: f32) -> Self {
        self.budget = Some(ratio.clamp(0.0, 10.0));
        self
    }

    pub(crate) fn budget_ratio(&self) -> Option<f32> {
        self.budget
    }

    pub(crate) fn attempts(&self) -> u32 {
        self.max_retries + 1
    }

    /// Is this method one the HTTP spec says may be repeated?
    pub(crate) fn method_allows(&self, method: &Method) -> bool {
        if self.on_non_idempotent {
            return true;
        }
        matches!(
            *method,
            Method::GET | Method::HEAD | Method::PUT | Method::DELETE | Method::OPTIONS | Method::TRACE
        )
    }

    pub(crate) fn should_retry_error(&self, err: &ClientError) -> bool {
        if err.is_connect() {
            return true;
        }
        if err.is_connect_timeout() {
            return self.on_connect_timeout;
        }
        // Everything else means the request was on the wire. A timeout most
        // of all: the callee may be most of the way through it.
        false
    }

    pub(crate) fn should_retry_status(&self, status: StatusCode) -> bool {
        self.statuses.contains(&status)
    }

    /// Exponential with full jitter: a uniform draw from `[0, backoff]`.
    ///
    /// Without the jitter every caller that failed at the same instant comes
    /// back at the same instant, which is the thundering herd the backoff was
    /// supposed to prevent.
    pub(crate) fn backoff(&self, attempt: u32) -> Duration {
        let shift = attempt.min(20);
        let ceiling = self
            .base
            .checked_mul(1u32 << shift)
            .unwrap_or(self.max_backoff)
            .min(self.max_backoff);
        let nanos = ceiling.as_nanos() as u64;
        if nanos == 0 {
            return Duration::ZERO;
        }
        Duration::from_nanos(jitter(nanos))
    }
}

/// A draw in `[0, bound)`, from the clock and a per-process counter.
///
/// No `rand` dependency for this: the quality a backoff needs is "callers
/// disagree", not unpredictability.
fn jitter(bound: u64) -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0x9e3779b97f4a7c15);

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let mut x = COUNTER.fetch_add(0x9e3779b97f4a7c15, Ordering::Relaxed) ^ nanos;
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58476d1ce4e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d049bb133111eb);
    x ^= x >> 31;
    x % bound
}

/// A rolling count of calls and retries, so a budget can be checked.
#[derive(Debug)]
pub(crate) struct RetryBudget {
    ratio: f32,
    calls: std::sync::atomic::AtomicU64,
    retries: std::sync::atomic::AtomicU64,
}

impl RetryBudget {
    pub(crate) fn new(ratio: f32) -> Self {
        Self {
            ratio,
            calls: std::sync::atomic::AtomicU64::new(0),
            retries: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub(crate) fn record_call(&self) {
        use std::sync::atomic::Ordering;
        // Halve both sides every so often so the window rolls rather than
        // averaging over the life of the process.
        if self.calls.fetch_add(1, Ordering::Relaxed) >= 10_000 {
            self.calls.store(5_000, Ordering::Relaxed);
            let r = self.retries.load(Ordering::Relaxed);
            self.retries.store(r / 2, Ordering::Relaxed);
        }
    }

    /// Take a retry token, or say there is none left.
    pub(crate) fn try_retry(&self) -> bool {
        use std::sync::atomic::Ordering;
        let calls = self.calls.load(Ordering::Relaxed).max(1);
        let retries = self.retries.load(Ordering::Relaxed);
        // A handful of retries is always allowed, or a quiet client could
        // never retry its first failure.
        let allowance = (calls as f32 * self.ratio) as u64 + 3;
        if retries >= allowance {
            return false;
        }
        self.retries.fetch_add(1, Ordering::Relaxed);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_timeout_is_not_retried_and_a_refusal_is() {
        let p = RetryPolicy::new();
        assert!(p.should_retry_error(&ClientError::Connect {
            url: "http://a".into(),
            detail: "refused".into()
        }));
        assert!(!p.should_retry_error(&ClientError::Timeout {
            url: "http://a".into(),
            after: Duration::from_secs(1)
        }));
        assert!(!p.should_retry_error(&ClientError::ConnectTimeout {
            url: "http://a".into(),
            after: Duration::from_secs(1)
        }));
        assert!(RetryPolicy::new()
            .on_connect_timeout()
            .should_retry_error(&ClientError::ConnectTimeout {
                url: "http://a".into(),
                after: Duration::from_secs(1)
            }));
    }

    #[test]
    fn post_is_not_replayed_unless_asked() {
        let p = RetryPolicy::new();
        assert!(p.method_allows(&Method::GET));
        assert!(p.method_allows(&Method::PUT));
        assert!(!p.method_allows(&Method::POST));
        assert!(!p.method_allows(&Method::PATCH));
        assert!(RetryPolicy::new().on_non_idempotent().method_allows(&Method::POST));
    }

    #[test]
    fn no_status_is_retried_until_one_is_named() {
        let p = RetryPolicy::new();
        assert!(!p.should_retry_status(StatusCode::SERVICE_UNAVAILABLE));
        let p = p.on_status(&[StatusCode::SERVICE_UNAVAILABLE]);
        assert!(p.should_retry_status(StatusCode::SERVICE_UNAVAILABLE));
        assert!(!p.should_retry_status(StatusCode::INTERNAL_SERVER_ERROR));
    }

    #[test]
    fn backoff_grows_stays_under_the_cap_and_two_callers_disagree() {
        let p = RetryPolicy::new()
            .base_delay(Duration::from_millis(100))
            .max_backoff(Duration::from_millis(800));
        for attempt in 0..8 {
            assert!(p.backoff(attempt) <= Duration::from_millis(800));
        }
        let draws: std::collections::HashSet<_> =
            (0..32).map(|_| p.backoff(3).as_nanos()).collect();
        assert!(draws.len() > 8, "jitter collapsed to {} values", draws.len());
    }

    #[test]
    fn a_budget_runs_out() {
        let b = RetryBudget::new(0.0);
        assert!(b.try_retry());
        assert!(b.try_retry());
        assert!(b.try_retry());
        assert!(!b.try_retry());
    }
}
