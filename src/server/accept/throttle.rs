//! Rate limiting for the out-of-descriptors log line.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Milliseconds since the first call, never zero.
fn since_start() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    START.get_or_init(std::time::Instant::now).elapsed().as_millis() as u64 + 1
}

/// A log line that cannot flood.
///
/// EMFILE arrives thousands of times a second, and the log is where you go
/// to find out why. 347 identical ERROR lines in a few seconds is the
/// incident report burying the incident.
pub(crate) struct LogThrottle {
    last: AtomicU64,
    skipped: AtomicU64,
}

impl LogThrottle {
    pub(crate) const fn new() -> Self {
        Self {
            last: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
        }
    }

    /// `Some(dropped)` when this line should be written, with the number
    /// suppressed since the last one. `None` to stay quiet.
    pub(crate) fn allow(&self, every: Duration) -> Option<u64> {
        let now = since_start();
        let last = self.last.load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last) < every.as_millis() as u64 {
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        if self
            .last
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            // somebody else took this window
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        Some(self.skipped.swap(0, Ordering::Relaxed))
    }
}

/// Shared across every accept loop in the process, which is the point: the
/// descriptor table they are running out of is shared too.
pub(crate) static EMFILE_LOG: LogThrottle = LogThrottle::new();

/// How often an out-of-descriptors line is allowed through.
pub(crate) const EMFILE_EVERY: Duration = Duration::from_secs(1);

/// One throttled line for an accept that found no descriptors.
pub(crate) fn report_out_of_descriptors(e: &std::io::Error) {
    if let Some(dropped) = EMFILE_LOG.allow(EMFILE_EVERY) {
        if dropped > 0 {
            log::error!("accept: out of file descriptors, pausing 100ms ({e}) [{dropped} more suppressed]");
        } else {
            log::error!("accept: out of file descriptors, pausing 100ms ({e})");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_emfile_log_throttles() {
        let throttle = LogThrottle::new();
        assert!(throttle.allow(Duration::from_secs(60)).is_some());
        for _ in 0..500 {
            assert!(throttle.allow(Duration::from_secs(60)).is_none());
        }
        // Zero window lets the next one out, carrying the count it swallowed.
        assert_eq!(throttle.allow(Duration::ZERO), Some(500));
    }
}
