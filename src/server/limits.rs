//! Descriptor limits, and the connection cap derived from them.
//!
//! A server is a program whose working set is file descriptors, and the
//! default soft limit on most Linux distributions is 1024. Nothing in Toxi
//! used to touch it, so a process with headroom for hundreds of thousands
//! of connections stopped at a few hundred and `accept` began returning
//! EMFILE. Raising the soft limit to the hard limit is what nginx, envoy
//! and postgres all do at startup, and it needs no privilege: the hard
//! limit is the ceiling the operator already set.

use std::sync::OnceLock;

/// Descriptors set aside for everything that is not a connection: the
/// listeners, log files, database pools, TLS session stores, /dev/urandom.
const RESERVED: u64 = 256;

/// The fraction of the remaining budget that may go to connections. The
/// rest absorbs a burst arriving while the pool is already near the cap.
const HEADROOM_NUMERATOR: u64 = 3;
const HEADROOM_DENOMINATOR: u64 = 4;

/// Connections the derived default will not exceed however many descriptors
/// are available. A descriptor is cheap; the buffers, the task and the TLS
/// state behind it are not. Measured, an established HTTP/1.1 connection
/// that has sent a request costs about 10 KB resident, so this ceiling is
/// roughly 160 MB, which a small host can absorb without being surprised.
///
/// Without it, a hard limit of 1,048,576, which is what systemd hands a
/// service on a current distribution, would derive a cap of 786,240 and
/// about 7.5 GB. The descriptor limit is not a statement about memory.
///
/// Past this, connections wait in the accept backlog, and the kernel
/// refuses them once that fills: ordinary overload back pressure, rather
/// than EMFILE or the OOM killer. A server that wants more says so with
/// `max_connections`.
const CEILING: u64 = 16_384;

/// Never derive a cap below this, however small the limit.
const FLOOR: u64 = 64;

/// What the descriptor limit was, and what it is now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Descriptors {
    /// The soft limit before Toxi touched it.
    pub was: u64,
    /// The soft limit now.
    pub soft: u64,
    /// The ceiling the operator set, which Toxi does not raise.
    pub hard: u64,
}

impl Descriptors {
    /// Whether the raise actually moved anything.
    pub fn raised(&self) -> bool {
        self.soft > self.was
    }
}

static RAISED: OnceLock<Descriptors> = OnceLock::new();

/// Raise the soft descriptor limit toward the hard limit, once per process.
///
/// Never lowers it, and never touches the hard limit, so a container or a
/// systemd unit that set a deliberate ceiling keeps it.
pub fn raise() -> Descriptors {
    *RAISED.get_or_init(raise_once)
}

/// The limit as it stands, without changing it.
pub fn current() -> Descriptors {
    RAISED.get().copied().unwrap_or_else(read_limit)
}

/// How many concurrent connections a worker may hold, given the descriptor
/// budget and how many workers are sharing it.
///
/// The budget is shared: the limit is per process, not per worker, so eight
/// workers each capped at the whole budget would still exhaust it.
pub fn default_max_connections(soft: u64, workers: usize) -> usize {
    let workers = workers.max(1) as u64;
    let total = default_total_connections(soft) as u64;
    let per_worker = (total / workers).max(1);
    // usize on a 32-bit target is narrower than the rlimit type.
    per_worker.min(usize::MAX as u64) as usize
}

/// How many concurrent connections the process may hold, across every
/// worker, given the descriptor budget.
///
/// This is the figure to hand a cap that the workers share. Handing them
/// the per-worker one instead caps the whole process at one worker's share.
pub fn default_total_connections(soft: u64) -> usize {
    let budget = soft.saturating_sub(RESERVED);
    let usable = budget / HEADROOM_DENOMINATOR * HEADROOM_NUMERATOR;
    let total = usable.clamp(FLOOR, CEILING);
    total.min(usize::MAX as u64) as usize
}

#[cfg(unix)]
fn read_limit() -> Descriptors {
    match getrlimit() {
        Some((soft, hard)) => Descriptors {
            was: soft,
            soft,
            hard,
        },
        None => Descriptors {
            was: 1024,
            soft: 1024,
            hard: 1024,
        },
    }
}

#[cfg(unix)]
fn raise_once() -> Descriptors {
    let Some((was, hard)) = getrlimit() else {
        log::debug!("could not read RLIMIT_NOFILE; leaving the descriptor limit alone");
        return Descriptors {
            was: 1024,
            soft: 1024,
            hard: 1024,
        };
    };

    if was >= hard {
        return Descriptors {
            was,
            soft: was,
            hard,
        };
    }

    // macOS refuses RLIM_INFINITY and silently caps at kern.maxfilesperproc,
    // so walk down rather than giving up on the first refusal.
    let mut candidates = vec![hard];
    if hard == RLIM_INFINITY {
        candidates = vec![1_048_576, 262_144, 65_536, 10_240];
    }
    candidates.retain(|&c| c > was);

    for target in candidates {
        if setrlimit(target, hard) {
            log::info!("descriptor limit raised from {was} to {target} (hard limit {hard})");
            return Descriptors {
                was,
                soft: target,
                hard,
            };
        }
    }

    log::warn!("could not raise the descriptor limit above {was}; accept will refuse connections beyond it");
    Descriptors {
        was,
        soft: was,
        hard,
    }
}

#[cfg(unix)]
const RLIM_INFINITY: u64 = libc::RLIM_INFINITY as u64;

#[cfg(unix)]
fn getrlimit() -> Option<(u64, u64)> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: lim is a valid, fully initialised rlimit for the kernel to fill.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) };
    if rc != 0 {
        return None;
    }
    Some((lim.rlim_cur as u64, lim.rlim_max as u64))
}

#[cfg(unix)]
fn setrlimit(soft: u64, hard: u64) -> bool {
    let lim = libc::rlimit {
        rlim_cur: soft as libc::rlim_t,
        rlim_max: hard as libc::rlim_t,
    };
    // SAFETY: lim is a valid rlimit; the call only reads it.
    unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lim) == 0 }
}

#[cfg(not(unix))]
fn read_limit() -> Descriptors {
    // Windows has no RLIMIT_NOFILE. Sockets are not descriptors there and
    // the practical ceiling is the ephemeral port range, so report the
    // number the cap below should be derived from and leave it at that.
    Descriptors {
        was: 16_384,
        soft: 16_384,
        hard: 16_384,
    }
}

#[cfg(not(unix))]
fn raise_once() -> Descriptors {
    read_limit()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cap_leaves_the_budget_room_to_breathe() {
        // The whole point: a cap at or above the limit means accept hits
        // EMFILE before the cap ever engages.
        for soft in [1024u64, 4096, 65_536, 1_048_576] {
            let total = default_max_connections(soft, 1) as u64;
            assert!(
                total < soft,
                "cap {total} is not below the descriptor limit {soft}"
            );
        }
    }

    #[test]
    fn workers_share_one_budget() {
        let one = default_max_connections(4096, 1);
        let eight = default_max_connections(4096, 8);
        assert_eq!(eight, one / 8);
        assert!(eight * 8 <= one);
    }

    #[test]
    fn a_tiny_limit_still_serves_something() {
        assert!(default_max_connections(64, 1) >= 1);
        assert!(default_max_connections(64, 16) >= 1);
    }

    #[test]
    fn a_huge_limit_is_capped_by_memory_not_descriptors() {
        assert_eq!(default_max_connections(100_000_000, 1) as u64, CEILING);
    }

    #[cfg(unix)]
    #[test]
    fn the_limit_is_readable() {
        let d = current();
        assert!(d.soft > 0);
        assert!(d.hard >= d.soft);
    }
}

#[cfg(test)]
mod shared_cap {
    use super::*;

    /// The workers share one semaphore, so the server has to size it to the
    /// whole process. Sized to a worker's share instead, eight workers all
    /// draw on 1/8 of the budget and the process stops at that.
    #[test]
    fn the_total_does_not_shrink_as_workers_are_added() {
        let soft = 1_048_576;
        let one = default_total_connections(soft);
        for workers in [1usize, 2, 4, 8, 16, 64] {
            assert_eq!(
                default_total_connections(soft),
                one,
                "the process total moved at {workers} workers"
            );
            assert!(
                default_max_connections(soft, workers) <= one,
                "a worker's share cannot exceed the total"
            );
        }
        assert_eq!(one as u64, CEILING);
    }

    #[test]
    fn a_worker_share_times_the_workers_is_the_total() {
        let soft = 1_048_576;
        let total = default_total_connections(soft);
        for workers in [1usize, 2, 4, 8, 16] {
            assert_eq!(default_max_connections(soft, workers) * workers, total);
        }
    }

    #[test]
    fn a_small_budget_still_leaves_every_worker_something() {
        assert!(default_max_connections(300, 64) >= 1);
        assert!(default_total_connections(300) >= 1);
    }
}
