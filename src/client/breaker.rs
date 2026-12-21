//! A per-host circuit breaker.
//!
//! The point is not to fail faster for its own sake. It is that a downstream
//! which is already failing gets no new load while it recovers, and the
//! caller's own request slots are not all parked on a dependency that is not
//! going to answer.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// What a breaker will do right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CircuitState {
    /// Calls go through.
    Closed,
    /// Calls are refused without being sent.
    Open,
    /// One call is allowed through to see whether the downstream is back.
    HalfOpen,
}

/// How a breaker trips and how it recovers.
#[derive(Clone, Copy, Debug)]
pub struct BreakerConfig {
    /// Consecutive failures before the circuit opens.
    pub failures: u32,
    /// How long it stays open before one probe is let through.
    pub cooldown: Duration,
    /// Consecutive successes from the half-open state before it closes.
    pub successes: u32,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            failures: 5,
            cooldown: Duration::from_secs(5),
            successes: 2,
        }
    }
}

/// One breaker per host, created on first use.
#[derive(Debug)]
pub struct CircuitBreaker {
    config: BreakerConfig,
    hosts: Mutex<HashMap<String, Host>>,
    refused: AtomicU64,
}

#[derive(Debug)]
struct Host {
    state: CircuitState,
    failures: u32,
    successes: u32,
    opened_at: Option<Instant>,
}

impl Default for Host {
    fn default() -> Self {
        Self {
            state: CircuitState::Closed,
            failures: 0,
            successes: 0,
            opened_at: None,
        }
    }
}

impl CircuitBreaker {
    pub fn new(config: BreakerConfig) -> Self {
        Self {
            config,
            hosts: Mutex::new(HashMap::new()),
            refused: AtomicU64::new(0),
        }
    }

    /// Five consecutive failures opens it, five seconds of cooldown, two
    /// successes closes it again.
    pub fn with_defaults() -> Self {
        Self::new(BreakerConfig::default())
    }

    /// What the breaker would do for this host.
    pub fn state(&self, host: &str) -> CircuitState {
        let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        let entry = hosts.entry(host.to_string()).or_default();
        self.settle(entry);
        entry.state
    }

    /// How many calls have been refused without being sent.
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    /// Ask for permission. `false` means do not send.
    pub(crate) fn allow(&self, host: &str) -> bool {
        let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        let entry = hosts.entry(host.to_string()).or_default();
        self.settle(entry);
        match entry.state {
            CircuitState::Closed | CircuitState::HalfOpen => true,
            CircuitState::Open => {
                self.refused.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    pub(crate) fn record_success(&self, host: &str) {
        let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        let entry = hosts.entry(host.to_string()).or_default();
        entry.failures = 0;
        match entry.state {
            CircuitState::HalfOpen => {
                entry.successes += 1;
                if entry.successes >= self.config.successes {
                    entry.state = CircuitState::Closed;
                    entry.successes = 0;
                    entry.opened_at = None;
                }
            }
            _ => {
                entry.state = CircuitState::Closed;
                entry.successes = 0;
                entry.opened_at = None;
            }
        }
    }

    pub(crate) fn record_failure(&self, host: &str) {
        let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        let entry = hosts.entry(host.to_string()).or_default();
        entry.successes = 0;
        entry.failures += 1;
        // A probe that fails sends it straight back to open: half-open is one
        // call's worth of trust, not a fresh allowance.
        if entry.state == CircuitState::HalfOpen || entry.failures >= self.config.failures {
            entry.state = CircuitState::Open;
            entry.opened_at = Some(Instant::now());
        }
    }

    /// Move an open circuit to half-open once the cooldown has run out.
    fn settle(&self, entry: &mut Host) {
        if entry.state == CircuitState::Open {
            if let Some(at) = entry.opened_at {
                if at.elapsed() >= self.config.cooldown {
                    entry.state = CircuitState::HalfOpen;
                    entry.successes = 0;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fast() -> CircuitBreaker {
        CircuitBreaker::new(BreakerConfig {
            failures: 3,
            cooldown: Duration::from_millis(40),
            successes: 2,
        })
    }

    #[test]
    fn it_opens_after_the_run_of_failures_and_refuses_without_sending() {
        let b = fast();
        for _ in 0..2 {
            b.record_failure("a:1");
        }
        assert_eq!(b.state("a:1"), CircuitState::Closed);
        b.record_failure("a:1");
        assert_eq!(b.state("a:1"), CircuitState::Open);
        assert!(!b.allow("a:1"));
        assert_eq!(b.refused(), 1);
        // another host is untouched
        assert!(b.allow("b:2"));
    }

    #[test]
    fn a_success_in_the_middle_resets_the_run() {
        let b = fast();
        b.record_failure("a:1");
        b.record_failure("a:1");
        b.record_success("a:1");
        b.record_failure("a:1");
        b.record_failure("a:1");
        assert_eq!(b.state("a:1"), CircuitState::Closed);
    }

    #[test]
    fn it_probes_once_after_the_cooldown_and_a_failed_probe_reopens_it() {
        let b = fast();
        for _ in 0..3 {
            b.record_failure("a:1");
        }
        assert_eq!(b.state("a:1"), CircuitState::Open);
        std::thread::sleep(Duration::from_millis(60));
        assert_eq!(b.state("a:1"), CircuitState::HalfOpen);
        assert!(b.allow("a:1"));

        b.record_failure("a:1");
        assert_eq!(b.state("a:1"), CircuitState::Open);

        std::thread::sleep(Duration::from_millis(60));
        b.record_success("a:1");
        b.record_success("a:1");
        assert_eq!(b.state("a:1"), CircuitState::Closed);
    }
}
