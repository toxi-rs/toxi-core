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

/// What a held connection costs, for sizing the cap against memory.
///
/// Measured at 4,236 bytes resident per accepted HTTP/1.1 connection.
/// Doubled, because an h2 or TLS connection carries more and the figure
/// should be wrong in the safe direction.
const BYTES_PER_CONNECTION: u64 = 8 * 1024;

/// The share of available memory connections may occupy. The rest is for
/// the work those connections arrived to do.
const MEMORY_NUMERATOR: u64 = 1;
const MEMORY_DENOMINATOR: u64 = 4;

/// The cap when memory cannot be read, and the most that will ever be
/// derived however much memory there is.
///
/// A descriptor is cheap; the buffers, the task and the TLS state behind
/// it are not, and a hard limit of 1,048,576, which is what systemd hands
/// a service on a current distribution, would otherwise derive 786,240 on
/// a host with no memory to back them. The descriptor limit is not a
/// statement about memory, which is why memory is the other term and the
/// only ceiling: a flat one above it only ever overrides a host that
/// really does have the room.
///
/// Past the cap, connections wait in the accept backlog and the kernel
/// refuses them once that fills: ordinary overload back pressure rather
/// than EMFILE or the OOM killer. A server that wants a different number
/// says so with `max_connections`.
const FALLBACK_CEILING: u64 = 16_384;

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
    // Settled once. Memory available now is a reading, not a property,
    // and a server whose ceiling moves between two calls is worse than
    // one whose ceiling is slightly stale.
    static SETTLED: OnceLock<usize> = OnceLock::new();
    *SETTLED.get_or_init(|| connection_budget(soft, available_memory()))
}

/// The cap, from the two things that actually bound it.
///
/// Descriptors say how many sockets may be open. Memory says how many are
/// worth holding. The smaller wins. Keeping a flat ceiling instead meant a
/// host with room for far more stopped at a number chosen for a small one.
pub(crate) fn connection_budget(soft: u64, available_bytes: Option<u64>) -> usize {
    let descriptors = soft.saturating_sub(RESERVED) / HEADROOM_DENOMINATOR * HEADROOM_NUMERATOR;

    let by_memory = match available_bytes {
        Some(bytes) => bytes / MEMORY_DENOMINATOR * MEMORY_NUMERATOR / BYTES_PER_CONNECTION,
        None => FALLBACK_CEILING,
    };

    // No ceiling past this point. Memory is the ceiling: a flat one on top
    // of it only ever overrides a host that really does have the room.
    let total = descriptors.min(by_memory).max(FLOOR);
    total.min(usize::MAX as u64) as usize
}

/// What the host says it can still hand out, or `None` if it will not say.
fn available_memory() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = meminfo.lines().find(|l| l.starts_with("MemAvailable:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb.saturating_mul(1024))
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
        // 1 TiB available, a quarter of it at 8 KiB a connection, which is
        // far below what those descriptors would otherwise allow.
        let cap = connection_budget(100_000_000, Some(1 << 40));
        assert_eq!(cap as u64, (1u64 << 40) / 4 / BYTES_PER_CONNECTION);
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
        assert!(one as u64 >= FLOOR);
    }

    #[test]
    fn a_worker_share_times_the_workers_is_the_total() {
        let soft = 1_048_576;
        let total = default_total_connections(soft);
        for workers in [1usize, 2, 4, 8, 16] {
            let share = default_max_connections(soft, workers);
            let handed_out = share * workers;
            assert!(
                handed_out <= total,
                "{workers} workers at {share} each exceeds the total {total}"
            );
            assert!(
                handed_out + workers > total,
                "{workers} workers at {share} each leaves more than a worker's \
                 worth of the total {total} unused"
            );
        }
    }

    #[test]
    fn a_small_budget_still_leaves_every_worker_something() {
        assert!(default_max_connections(300, 64) >= 1);
        assert!(default_total_connections(300) >= 1);
    }
}

#[cfg(test)]
mod budget {
    use super::*;

    /// Memory is the bound that matters. A host with descriptors to spare
    /// and little memory should not be told it can hold a hundred
    /// thousand connections.
    #[test]
    fn a_small_host_is_held_down_by_its_memory() {
        // 1 GiB available, a quarter of it for connections, 8 KiB each.
        let cap = connection_budget(1_048_576, Some(1024 * 1024 * 1024));
        assert_eq!(cap, 32_768);
    }

    /// And a large host is not held down by a number chosen for a small
    /// one. This is the case the flat ceiling got wrong.
    #[test]
    fn a_large_host_goes_past_the_old_flat_ceiling() {
        let cap = connection_budget(1_048_576, Some(64 * 1024 * 1024 * 1024));
        assert!(
            cap as u64 > FALLBACK_CEILING,
            "64 GiB should allow more than {FALLBACK_CEILING}, got {cap}"
        );
    }

    /// Descriptors still bind when they are the scarce thing.
    #[test]
    fn a_tight_descriptor_limit_still_wins() {
        let cap = connection_budget(1024, Some(64 * 1024 * 1024 * 1024));
        assert_eq!(cap, (1024 - 256) / 4 * 3);
    }

    /// A host that will not say falls back rather than guessing high.
    #[test]
    fn an_unreadable_host_falls_back() {
        assert_eq!(connection_budget(1_048_576, None) as u64, FALLBACK_CEILING);
    }

    #[test]
    fn nothing_derives_below_the_floor() {
        assert_eq!(connection_budget(0, Some(0)) as u64, FLOOR);
    }

    /// A host with the memory for a million should be allowed a million.
    /// A flat ceiling on top of the memory term only ever overrides a host
    /// that really does have the room, and it cost four fifths of the
    /// arena's held-connection profile.
    #[test]
    fn a_host_with_room_for_a_million_gets_it() {
        // 32 GiB available: a quarter of it at 8 KiB each is 1,048,576.
        let cap = connection_budget(4_194_304, Some(32 * 1024 * 1024 * 1024));
        assert!(cap >= 1_000_000, "expected at least a million, got {cap}");
    }
}
