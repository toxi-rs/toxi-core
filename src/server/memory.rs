//! How much memory this process may use: what the host has free, or the
//! container's limit when that is lower.
//!
//! In a container `/proc/meminfo` describes the host, so a 128 MB container
//! on a 64 GB machine reads as having 60 GB to spare. The cgroup's own
//! limit is the number that holds there: `memory.max` on cgroup v2,
//! `memory.limit_in_bytes` on v1.

use std::path::{Path, PathBuf};

/// Anything above this is "no limit" written as a number, which is how v1
/// spells it (a page-aligned i64::MAX).
const UNLIMITED: u64 = 1 << 60;

/// The smaller of the host's available memory and the cgroup limit.
pub(crate) fn available() -> Option<u64> {
    let host = std::fs::read_to_string("/proc/meminfo").ok().and_then(|m| mem_available(&m));
    let cgroup = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|c| cgroup_limit(&c, Path::new("/sys/fs/cgroup")));
    smaller(host, cgroup)
}

fn smaller(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

fn mem_available(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find(|l| l.starts_with("MemAvailable:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb.saturating_mul(1024))
}

/// The tightest memory limit on this process's cgroup or any parent of it
/// that is visible, read from `/proc/self/cgroup` and the cgroup mount.
pub(crate) fn cgroup_limit(proc_cgroup: &str, root: &Path) -> Option<u64> {
    let mut found = None;
    for line in proc_cgroup.lines() {
        let mut fields = line.splitn(3, ':');
        let (Some(_), Some(controllers), Some(path)) = (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let read = if controllers.is_empty() {
            // v2: one unified hierarchy
            walk(root, path, "memory.max")
        } else if controllers.split(',').any(|c| c == "memory") {
            walk(&root.join("memory"), path, "memory.limit_in_bytes")
        } else {
            continue;
        };
        found = smaller(found, read);
    }
    found
}

/// The smallest `file` from the cgroup at `path` up to the mount root.
fn walk(mount: &Path, path: &str, file: &str) -> Option<u64> {
    let mut dir = PathBuf::from(mount);
    let mut dirs = vec![dir.clone()];
    for part in path.split('/').filter(|p| !p.is_empty() && *p != "..") {
        dir.push(part);
        dirs.push(dir.clone());
    }
    dirs.iter()
        .filter_map(|d| std::fs::read_to_string(d.join(file)).ok())
        .filter_map(|text| parse_limit(&text))
        .min()
}

fn parse_limit(text: &str) -> Option<u64> {
    let text = text.trim();
    if text == "max" {
        return None;
    }
    let bytes: u64 = text.parse().ok()?;
    (bytes < UNLIMITED).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("toxi-cgroup-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_v2_container_limit_is_read() {
        let root = root("v2");
        std::fs::write(root.join("memory.max"), "134217728\n").unwrap();
        assert_eq!(cgroup_limit("0::/\n", &root), Some(128 * 1024 * 1024));
    }

    #[test]
    fn a_v2_limit_on_a_parent_counts() {
        let root = root("v2-parent");
        let leaf = root.join("system.slice/app.service");
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::write(root.join("system.slice/memory.max"), "268435456").unwrap();
        std::fs::write(leaf.join("memory.max"), "max").unwrap();
        assert_eq!(cgroup_limit("0::/system.slice/app.service\n", &root), Some(256 * 1024 * 1024));
    }

    #[test]
    fn no_limit_is_none() {
        let root = root("none");
        std::fs::write(root.join("memory.max"), "max\n").unwrap();
        assert_eq!(cgroup_limit("0::/\n", &root), None);
    }

    #[test]
    fn v1_reads_limit_in_bytes_and_ignores_the_unlimited_number() {
        let root = root("v1");
        std::fs::create_dir_all(root.join("memory")).unwrap();
        std::fs::write(root.join("memory/memory.limit_in_bytes"), "9223372036854771712\n").unwrap();
        let cgroup = "12:cpu,cpuacct:/\n5:memory:/\n";
        assert_eq!(cgroup_limit(cgroup, &root), None);
        std::fs::write(root.join("memory/memory.limit_in_bytes"), "536870912\n").unwrap();
        assert_eq!(cgroup_limit(cgroup, &root), Some(512 * 1024 * 1024));
    }

    #[test]
    fn the_smaller_of_host_and_container_wins() {
        assert_eq!(smaller(Some(60 << 30), Some(128 << 20)), Some(128 << 20));
        assert_eq!(smaller(None, Some(1)), Some(1));
        assert_eq!(smaller(Some(2), None), Some(2));
        assert_eq!(mem_available("MemTotal: 10 kB\nMemAvailable:   4 kB\n"), Some(4096));
    }

    /// The 128 MB container that prompted this: the cap is sized from the
    /// container, not the host.
    #[test]
    fn a_small_container_gets_a_small_cap() {
        let host = Some(60u64 << 30);
        let container = Some(128u64 << 20);
        let cap = crate::server::limits::connection_budget(1_048_576, smaller(host, container));
        assert_eq!(cap, 4096);
    }
}
