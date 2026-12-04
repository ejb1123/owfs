//! Thread and core placement for daemons (off unless configured).
//!
//! - `OWFS_CPUS=<list>` (e.g. `0-3,16-19`): the CPUs this process may use.
//!   Applied to the main thread before any other thread starts, so every
//!   thread (tokio workers, the I/O driver, ublk queues, io_uring workers)
//!   inherits it. Linux cpulist syntax: `a`, `a-b`, `a-b:stride`, comma
//!   separated. Or by last-level cache: `l3:<n>` is the n-th L3 domain
//!   (numbered by lowest CPU, wrapping around), `l3:<a>-<b>` domains a..b.
//!   On an EPYC with 8 CCDs, chunk server instance k with `l3:k` gets its
//!   own CCD: its workers and I/O driver share one L3 (measured: −32% CPU
//!   per 4k read at qd64, docs/benchmarks.md).
//! - `OWFS_PIN=1`: additionally give each tokio worker and each dedicated
//!   thread (I/O driver, ublk queue, RDMA poller) its own CPU, round robin
//!   over the set (`OWFS_CPUS`, or every CPU the process may use).
//!
//! Linux only; elsewhere everything here is a no-op.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

/// The placement read from the environment, once per process.
#[derive(Debug)]
pub struct Plan {
    /// Allowed CPUs (empty: no restriction).
    pub set: Vec<usize>,
    /// One CPU per thread.
    pub pin: bool,
    next: AtomicUsize,
}

/// Parse a Linux cpulist (`0-3,8,16-31:2`). Duplicates are dropped, order kept.
pub fn parse_list(s: &str) -> Result<Vec<usize>, String> {
    let mut out: Vec<usize> = Vec::new();
    for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (range, stride) = match part.split_once(':') {
            Some((r, st)) => (r, st.parse::<usize>().map_err(|e| format!("bad stride in {part:?}: {e}"))?),
            None => (part, 1),
        };
        if stride == 0 {
            return Err(format!("zero stride in {part:?}"));
        }
        let (a, b) = match range.split_once('-') {
            Some((a, b)) => (a, b),
            None => (range, range),
        };
        let a: usize = a.trim().parse().map_err(|e| format!("bad cpu in {part:?}: {e}"))?;
        let b: usize = b.trim().parse().map_err(|e| format!("bad cpu in {part:?}: {e}"))?;
        if b < a {
            return Err(format!("empty range {part:?}"));
        }
        for c in (a..=b).step_by(stride) {
            if !out.contains(&c) {
                out.push(c);
            }
        }
    }
    Ok(out)
}

/// The L3 cache domains under a sysfs root (`/sys` normally), each a sorted
/// CPU list, ordered by lowest CPU. Empty if the topology isn't exposed.
pub fn l3_domains_at(sys: &Path) -> Vec<Vec<usize>> {
    let mut out: Vec<Vec<usize>> = Vec::new();
    let Ok(rd) = std::fs::read_dir(sys.join("devices/system/cpu")) else { return out };
    for e in rd.flatten() {
        let name = e.file_name();
        let Some(n) = name.to_str().and_then(|n| n.strip_prefix("cpu")) else { continue };
        if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        // The cache index whose level is 3 (index3 on x86, but don't assume).
        let Ok(caches) = std::fs::read_dir(e.path().join("cache")) else { continue };
        for c in caches.flatten() {
            let level = std::fs::read_to_string(c.path().join("level")).unwrap_or_default();
            if level.trim() != "3" {
                continue;
            }
            let list = std::fs::read_to_string(c.path().join("shared_cpu_list")).unwrap_or_default();
            if let Ok(mut cpus) = parse_list(list.trim()) {
                cpus.sort_unstable();
                if !cpus.is_empty() && !out.contains(&cpus) {
                    out.push(cpus);
                }
            }
        }
    }
    out.sort_by_key(|d| d[0]);
    out
}

/// Resolve an `OWFS_CPUS` value: a cpulist, or `l3:<n>` / `l3:<a>-<b>`
/// against the given L3 domains (indexes wrap around).
pub fn resolve(spec: &str, l3: &[Vec<usize>]) -> Result<Vec<usize>, String> {
    let spec = spec.trim();
    let Some(sel) = spec.strip_prefix("l3:") else { return parse_list(spec) };
    if l3.is_empty() {
        return Err("no L3 cache topology in sysfs".into());
    }
    let num = |x: &str| x.trim().parse::<usize>().map_err(|e| format!("bad L3 domain in {spec:?}: {e}"));
    let (a, b) = match sel.split_once('-') {
        Some((a, b)) => (num(a)?, num(b)?),
        None => (num(sel)?, num(sel)?),
    };
    if b < a {
        return Err(format!("empty range {spec:?}"));
    }
    let mut out = Vec::new();
    for i in a..=b {
        for &c in &l3[i % l3.len()] {
            if !out.contains(&c) {
                out.push(c);
            }
        }
    }
    Ok(out)
}

impl Plan {
    fn from_env() -> Self {
        let set = match std::env::var("OWFS_CPUS") {
            Ok(s) if !s.trim().is_empty() => resolve(&s, &l3_domains_at(Path::new("/sys"))).unwrap_or_else(|e| {
                eprintln!("ignoring OWFS_CPUS={s:?}: {e}");
                Vec::new()
            }),
            _ => Vec::new(),
        };
        let pin = matches!(std::env::var("OWFS_PIN").as_deref().map(str::trim), Ok("1" | "true" | "on" | "yes"));
        Self { set, pin, next: AtomicUsize::new(0) }
    }

    /// CPUs to hand out one per pinned thread.
    fn pool(&self) -> Vec<usize> {
        if !self.set.is_empty() {
            return self.set.clone();
        }
        current_affinity().unwrap_or_default()
    }

    /// The next CPU for a pinned thread, round robin.
    fn take(&self) -> Option<usize> {
        let pool = self.pool();
        (!pool.is_empty()).then(|| pool[self.next.fetch_add(1, Ordering::Relaxed) % pool.len()])
    }
}

/// This process's placement.
pub fn plan() -> &'static Plan {
    static PLAN: OnceLock<Plan> = OnceLock::new();
    PLAN.get_or_init(Plan::from_env)
}

/// Apply `OWFS_CPUS` to the calling thread. Call first thing in `main`,
/// before any thread (or runtime) exists: threads inherit it.
pub fn init_process() {
    let p = plan();
    if !p.set.is_empty() {
        if let Err(e) = set_affinity(&p.set) {
            eprintln!("OWFS_CPUS: {e}");
        }
    }
}

/// For tokio's `on_thread_start`: the first `workers` threads a
/// multi-thread runtime starts are its workers (spawned while the runtime
/// is built); with `OWFS_PIN` each gets its own CPU. Later threads
/// (spawn_blocking) keep the process-wide set.
pub fn worker_hook(workers: usize) -> impl Fn() + Send + Sync + 'static {
    let started = AtomicUsize::new(0);
    move || {
        if started.fetch_add(1, Ordering::Relaxed) < workers {
            pin_thread();
        }
    }
}

/// Pin the calling (dedicated) thread to its own CPU when `OWFS_PIN` is
/// set. Returns the CPU.
pub fn pin_thread() -> Option<usize> {
    let p = plan();
    if !p.pin {
        return None;
    }
    let cpu = p.take()?;
    set_affinity(&[cpu]).ok()?;
    Some(cpu)
}

#[cfg(target_os = "linux")]
fn set_affinity(cpus: &[usize]) -> Result<(), String> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        for &c in cpus {
            if c >= libc::CPU_SETSIZE as usize {
                return Err(format!("cpu {c} out of range"));
            }
            libc::CPU_SET(c, &mut set);
        }
        if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) != 0 {
            return Err(format!("sched_setaffinity {cpus:?}: {}", std::io::Error::last_os_error()));
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn set_affinity(_cpus: &[usize]) -> Result<(), String> {
    Ok(())
}

/// The calling thread's allowed CPUs.
#[cfg(target_os = "linux")]
pub fn current_affinity() -> Option<Vec<usize>> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
            return None;
        }
        Some((0..libc::CPU_SETSIZE as usize).filter(|&c| libc::CPU_ISSET(c, &set)).collect())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn current_affinity() -> Option<Vec<usize>> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpulist() {
        assert_eq!(parse_list("0-3,16-19").unwrap(), vec![0, 1, 2, 3, 16, 17, 18, 19]);
        assert_eq!(parse_list("5").unwrap(), vec![5]);
        assert_eq!(parse_list("0-7:2, 3,2").unwrap(), vec![0, 2, 4, 6, 3]);
        assert_eq!(parse_list("").unwrap(), Vec::<usize>::new());
        assert!(parse_list("3-1").is_err());
        assert!(parse_list("a").is_err());
        assert!(parse_list("0-4:0").is_err());
    }

    /// A fake sysfs with the dev server's layout: 8 CCDs, CCD k = CPUs
    /// {2k, 2k+1, 2k+16, 2k+17}; index2 is a per-core L2 (must be ignored).
    fn fake_sys() -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!("owfs-cpus-{}-{:?}", std::process::id(), std::thread::current().id()));
        let _ = std::fs::remove_dir_all(&root);
        for cpu in 0..32usize {
            let k = (cpu % 16) / 2;
            let base = root.join(format!("devices/system/cpu/cpu{cpu}/cache"));
            for (idx, level, list) in [
                ("index2", "2", format!("{},{}", cpu % 16, cpu % 16 + 16)),
                ("index3", "3", format!("{}-{},{}-{}", 2 * k, 2 * k + 1, 2 * k + 16, 2 * k + 17)),
            ] {
                let d = base.join(idx);
                std::fs::create_dir_all(&d).unwrap();
                std::fs::write(d.join("level"), format!("{level}\n")).unwrap();
                std::fs::write(d.join("shared_cpu_list"), format!("{list}\n")).unwrap();
            }
        }
        // Non-CPU entries sysfs also has.
        std::fs::create_dir_all(root.join("devices/system/cpu/cpufreq")).unwrap();
        std::fs::write(root.join("devices/system/cpu/online"), "0-31\n").unwrap();
        root
    }

    #[test]
    fn l3_domains_and_selection() {
        let root = fake_sys();
        let l3 = l3_domains_at(&root);
        assert_eq!(l3.len(), 8);
        assert_eq!(l3[0], vec![0, 1, 16, 17]);
        assert_eq!(l3[7], vec![14, 15, 30, 31]);
        assert_eq!(resolve("l3:2", &l3).unwrap(), vec![4, 5, 20, 21]);
        assert_eq!(resolve("l3:9", &l3).unwrap(), vec![2, 3, 18, 19], "wraps around");
        assert_eq!(resolve("l3:5-7", &l3).unwrap(), vec![10, 11, 26, 27, 12, 13, 28, 29, 14, 15, 30, 31]);
        assert_eq!(resolve(" 0-1,16 ", &l3).unwrap(), vec![0, 1, 16], "plain cpulists still work");
        assert!(resolve("l3:3-1", &l3).is_err());
        assert!(resolve("l3:x", &l3).is_err());
        assert!(resolve("l3:0", &[]).is_err(), "no topology");
        assert!(l3_domains_at(&root.join("missing")).is_empty());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pin_and_restore() {
        // In a thread of its own: affinity is per thread.
        std::thread::spawn(|| {
            let all = current_affinity().unwrap();
            let first = all[0];
            set_affinity(&[first]).unwrap();
            assert_eq!(current_affinity().unwrap(), vec![first]);
            set_affinity(&all).unwrap();
            assert_eq!(current_affinity().unwrap(), all);
        })
        .join()
        .unwrap();
    }
}
