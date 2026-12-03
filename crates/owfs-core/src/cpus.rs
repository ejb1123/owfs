//! Thread and core placement for daemons (off unless configured).
//!
//! - `OWFS_CPUS=<list>` (e.g. `0-3,16-19`): the CPUs this process may use.
//!   Applied to the main thread before any other thread starts, so every
//!   thread (tokio workers, the I/O driver, ublk queues, io_uring workers)
//!   inherits it. Linux cpulist syntax: `a`, `a-b`, `a-b:stride`, comma
//!   separated.
//! - `OWFS_PIN=1`: additionally give each tokio worker and each dedicated
//!   thread (I/O driver, ublk queue, RDMA poller) its own CPU, round robin
//!   over the set (`OWFS_CPUS`, or every CPU the process may use).
//!
//! Linux only; elsewhere everything here is a no-op.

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

impl Plan {
    fn from_env() -> Self {
        let set = match std::env::var("OWFS_CPUS") {
            Ok(s) if !s.trim().is_empty() => parse_list(&s).unwrap_or_else(|e| {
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
