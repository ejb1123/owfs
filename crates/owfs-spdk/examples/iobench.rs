//! IoEngine benchmark: the same workload on any backend, so SPDK and
//! io_uring compare on one device (drive bound to vfio-pci vs the same
//! drive's /dev/nvmeXnY or /dev/ngXnY, or the NVMe/TCP test target).
//!
//!   iobench <device> [options]
//!     device       spdk:<spec> | block device | image file
//!     --rw R       randread (default) | randwrite | read | write
//!     --bs N       block size (4K)
//!     --qd LIST    queue depths, comma-separated (1,32,128)
//!     --secs N     seconds per depth (10)
//!     --span N     bytes of the device to use from offset 0 (all)
//!     --backend B  uring (default for paths) | threads
//!     --spin       PollMode::Spin (driver thread never sleeps)
//!     --destroy    allow writes to a block device
//!     --json       one JSON object per depth instead of a table
//!
//! CPU per I/O: the whole process (rusage) and the engine's driver thread
//! alone (/proc/self/task/*/schedstat of "owfs-io-driver"): the latter is
//! the backend's own cost (submission, completion polling, bounce copies).

use owfs_blockio::blockdev::{AlignedBuf, FileDevice};
use owfs_blockio::ioq::{Backend, IoEngine, IoOptions, PollMode};
use std::time::{Duration, Instant};

struct Args {
    device: String,
    rw: String,
    bs: usize,
    qds: Vec<usize>,
    secs: u64,
    span: Option<u64>,
    backend: Backend,
    spin: bool,
    destroy: bool,
    json: bool,
}

fn size(s: &str) -> u64 {
    let (n, m) = match s.as_bytes().last() {
        Some(b'K' | b'k') => (&s[..s.len() - 1], 1u64 << 10),
        Some(b'M' | b'm') => (&s[..s.len() - 1], 1 << 20),
        Some(b'G' | b'g') => (&s[..s.len() - 1], 1 << 30),
        _ => (s, 1),
    };
    n.parse::<u64>().expect("size") * m
}

fn args() -> Args {
    let mut a = Args {
        device: String::new(),
        rw: "randread".into(),
        bs: 4096,
        qds: vec![1, 32, 128],
        secs: 10,
        span: None,
        backend: Backend::IoUring,
        spin: false,
        destroy: false,
        json: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(x) = it.next() {
        let mut v = || it.next().unwrap_or_else(|| panic!("{x} needs a value"));
        match x.as_str() {
            "--rw" => a.rw = v(),
            "--bs" => a.bs = size(&v()) as usize,
            "--qd" => a.qds = v().split(',').map(|q| q.parse().expect("qd")).collect(),
            "--secs" => a.secs = v().parse().expect("secs"),
            "--span" => a.span = Some(size(&v())),
            "--backend" => {
                a.backend = match v().as_str() {
                    "uring" | "io_uring" => Backend::IoUring,
                    "threads" => Backend::Threads,
                    b => panic!("unknown backend {b}"),
                }
            }
            "--spin" => a.spin = true,
            "--destroy" => a.destroy = true,
            "--json" => a.json = true,
            d if !d.starts_with("--") && a.device.is_empty() => a.device = d.into(),
            o => panic!("unknown argument {o} (see the source header for usage)"),
        }
    }
    assert!(!a.device.is_empty(), "usage: iobench <device> [options]");
    assert!(["randread", "randwrite", "read", "write"].contains(&a.rw.as_str()), "bad --rw");
    assert!(a.bs >= 4096 && a.bs.is_multiple_of(4096), "--bs must be a multiple of 4K");
    a
}

fn open(a: &Args) -> IoEngine {
    let poll = if a.spin { PollMode::Spin } else { PollMode::Adaptive };
    if owfs_spdk::Spec::is_spdk(&a.device) {
        let spec = owfs_spdk::Spec::parse(&a.device).unwrap();
        return owfs_spdk::engine(&spec, IoOptions { backend: Backend::Auto, poll }).unwrap();
    }
    let writes = a.rw.contains("write");
    let is_block = std::fs::metadata(&a.device).map(|m| {
        use std::os::unix::fs::FileTypeExt;
        m.file_type().is_block_device()
    });
    if writes && is_block.unwrap_or(false) && !a.destroy {
        panic!("{} is a block device: writing destroys its data, pass --destroy", a.device);
    }
    IoEngine::start(FileDevice::open(&a.device).unwrap(), IoOptions { backend: a.backend, poll }).unwrap()
}

fn rusage_ns() -> u64 {
    // SAFETY: plain syscall into a zeroed struct.
    let r = unsafe {
        let mut r: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut r);
        r
    };
    let t = |tv: libc::timeval| tv.tv_sec as u64 * 1_000_000_000 + tv.tv_usec as u64 * 1000;
    t(r.ru_utime) + t(r.ru_stime)
}

/// CPU ns of the threads named `name` (Linux schedstat, ns precision).
fn thread_cpu_ns(name: &str) -> u64 {
    let Ok(dir) = std::fs::read_dir("/proc/self/task") else { return 0 };
    dir.flatten()
        .filter(|t| std::fs::read_to_string(t.path().join("comm")).is_ok_and(|c| c.trim() == name))
        .filter_map(|t| std::fs::read_to_string(t.path().join("schedstat")).ok()?.split_whitespace().next()?.parse::<u64>().ok())
        .sum()
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545F4914F6CDD1D)
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let a = args();
    let io = open(&a);
    let span = a.span.unwrap_or(io.len()).min(io.len());
    let blocks = span / a.bs as u64;
    assert!(blocks > 0, "span smaller than one block");
    if !a.json {
        println!("device {} backend {} rw {} bs {} span {} MiB{}", a.device, io.backend(), a.rw, a.bs, span >> 20, if a.spin { " spin" } else { "" });
        println!("{:>5} {:>10} {:>9} {:>8} {:>8} {:>8} {:>8} {:>10} {:>10}", "qd", "IOPS", "MiB/s", "avg_us", "p50_us", "p99_us", "p999_us", "cpu_us/io", "drv_us/io");
    }
    for &qd in &a.qds {
        let random = a.rw.starts_with("rand");
        let write = a.rw.contains("write");
        let stop = Instant::now() + Duration::from_secs(a.secs);
        let (cpu0, drv0, t0) = (rusage_ns(), thread_cpu_ns("owfs-io-driver"), Instant::now());
        let mut set = tokio::task::JoinSet::new();
        for w in 0..qd {
            let io = io.clone();
            let bs = a.bs;
            set.spawn(async move {
                let mut rng = Rng(0x9E3779B97F4A7C15 ^ (w as u64 + 1).wrapping_mul(0xD1B54A32D192ED03));
                let mut lat = Vec::with_capacity(1 << 16);
                let mut seq = (w as u64 * blocks / qd as u64) % blocks;
                let mut buf = Some(AlignedBuf::zeroed(bs));
                while Instant::now() < stop {
                    let blk = if random {
                        rng.next() % blocks
                    } else {
                        seq = (seq + 1) % blocks;
                        seq
                    };
                    let off = blk * bs as u64;
                    let t = Instant::now();
                    if write {
                        io.write(off, buf.take().unwrap()).await.expect("write");
                        buf = Some(AlignedBuf::zeroed(bs));
                    } else {
                        io.read(off, bs).await.expect("read");
                    }
                    lat.push(t.elapsed().as_nanos() as u32);
                }
                lat
            });
        }
        let mut lat = Vec::new();
        while let Some(r) = set.join_next().await {
            lat.extend(r.unwrap());
        }
        let secs = t0.elapsed().as_secs_f64();
        let (cpu, drv) = (rusage_ns() - cpu0, thread_cpu_ns("owfs-io-driver").saturating_sub(drv0));
        lat.sort_unstable();
        let n = lat.len().max(1);
        let pct = |p: f64| lat[((n as f64 * p) as usize).min(n - 1)] as f64 / 1000.0;
        let avg = lat.iter().map(|&x| x as f64).sum::<f64>() / n as f64 / 1000.0;
        let iops = n as f64 / secs;
        let mibs = iops * a.bs as f64 / (1 << 20) as f64;
        let cpu_io = cpu as f64 / 1000.0 / n as f64;
        let drv_io = drv as f64 / 1000.0 / n as f64;
        if a.json {
            println!(
                "{{\"device\":\"{}\",\"backend\":\"{}\",\"rw\":\"{}\",\"bs\":{},\"qd\":{qd},\"spin\":{},\"iops\":{iops:.0},\"mib_s\":{mibs:.1},\"avg_us\":{avg:.2},\"p50_us\":{:.2},\"p99_us\":{:.2},\"p999_us\":{:.2},\"cpu_us_per_io\":{cpu_io:.3},\"driver_us_per_io\":{drv_io:.3}}}",
                a.device.replace('"', "'"), io.backend(), a.rw, a.bs, a.spin, pct(0.5), pct(0.99), pct(0.999)
            );
        } else {
            println!(
                "{qd:>5} {iops:>10.0} {mibs:>9.1} {avg:>8.1} {:>8.1} {:>8.1} {:>8.1} {cpu_io:>10.2} {drv_io:>10.2}",
                pct(0.5),
                pct(0.99),
                pct(0.999)
            );
        }
    }
}
