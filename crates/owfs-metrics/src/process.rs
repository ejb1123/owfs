//! Standard `process_*` metrics (from `/proc/self` on Linux) and
//! `owfs_build_info`, registered once in [`crate::global`].

use crate::Out;
use std::sync::Once;

static BUILD: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();

/// Record the version and build string reported in `owfs_build_info`.
/// Call before [`register`] (daemons pass `owfs_core::format::BUILD`).
pub fn set_build(version: &str, build: &str) {
    let _ = BUILD.set((version.to_string(), build.to_string()));
}

/// Register the process collector in the global registry (idempotent).
pub fn register() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| crate::global().collect(collect).forever());
}

fn collect(o: &mut Out) {
    let (version, build) =
        BUILD.get().cloned().unwrap_or_else(|| (env!("CARGO_PKG_VERSION").to_string(), String::new()));
    o.gauge("owfs_build_info", "owfs version and build of this process", &[("version", version.as_str()), ("build", build.as_str())], 1.0);
    let Some(p) = read() else { return };
    o.counter_f64("process_cpu_seconds_total", "Total user and system CPU time spent in seconds.", &[], p.cpu_seconds);
    o.gauge("process_resident_memory_bytes", "Resident memory size in bytes.", &[], p.rss_bytes as f64);
    o.gauge("process_virtual_memory_bytes", "Virtual memory size in bytes.", &[], p.vsize_bytes as f64);
    o.gauge("process_open_fds", "Number of open file descriptors.", &[], p.open_fds as f64);
    if let Some(m) = p.max_fds {
        o.gauge("process_max_fds", "Maximum number of open file descriptors.", &[], m as f64);
    }
    o.gauge("process_threads", "Number of OS threads in the process.", &[], p.threads as f64);
    if let Some(s) = p.start_time {
        o.gauge("process_start_time_seconds", "Start time of the process since unix epoch in seconds.", &[], s);
    }
}

/// What `/proc/self` says about this process.
#[derive(Debug, Clone, Default)]
pub struct ProcStats {
    pub cpu_seconds: f64,
    pub rss_bytes: u64,
    pub vsize_bytes: u64,
    pub threads: u64,
    pub open_fds: u64,
    pub max_fds: Option<u64>,
    pub start_time: Option<f64>,
}

/// Linux user-space clock ticks per second (`sysconf(_SC_CLK_TCK)`): 100 on
/// every architecture Linux supports in practice.
const TICKS: f64 = 100.0;

/// Read `/proc/self`. None off Linux.
pub fn read() -> Option<ProcStats> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // Fields after the parenthesised command name (which may hold spaces).
    let rest = &stat[stat.rfind(')')? + 2..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    // f[0] is field 3 (state); field n is f[n - 3].
    let num = |n: usize| f.get(n - 3).and_then(|v| v.parse::<u64>().ok());
    let mut p = ProcStats {
        cpu_seconds: (num(14)? + num(15)?) as f64 / TICKS,
        threads: num(20).unwrap_or(0),
        vsize_bytes: num(23).unwrap_or(0),
        ..Default::default()
    };
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(v) = line.strip_prefix("VmRSS:") {
                p.rss_bytes = v.trim().trim_end_matches("kB").trim().parse::<u64>().unwrap_or(0) * 1024;
            }
        }
    }
    p.open_fds = std::fs::read_dir("/proc/self/fd").map(|d| d.count() as u64).unwrap_or(0);
    if let Ok(limits) = std::fs::read_to_string("/proc/self/limits") {
        p.max_fds = limits
            .lines()
            .find(|l| l.starts_with("Max open files"))
            .and_then(|l| l.split_whitespace().nth(3))
            .and_then(|v| v.parse().ok());
    }
    let btime = std::fs::read_to_string("/proc/stat")
        .ok()
        .and_then(|s| s.lines().find_map(|l| l.strip_prefix("btime ").and_then(|v| v.trim().parse::<u64>().ok())));
    if let (Some(b), Some(start)) = (btime, num(22)) {
        p.start_time = Some(b as f64 + start as f64 / TICKS);
    }
    Some(p)
}

#[cfg(test)]
mod tests {
    #[test]
    fn proc_stats() {
        super::register();
        let text = crate::render(&[crate::global()]);
        assert!(text.contains("owfs_build_info{"));
        if cfg!(target_os = "linux") {
            let p = super::read().unwrap();
            assert!(p.rss_bytes > 0 && p.threads > 0 && p.open_fds > 0);
            assert!(p.start_time.unwrap() > 1.6e9);
            assert!(text.contains("process_resident_memory_bytes "));
        }
    }
}
