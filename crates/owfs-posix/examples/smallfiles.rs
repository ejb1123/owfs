//! Small-file rates through owfs-posix (P3 packed files vs striped):
//! `smallfiles META_URL FILES SIZE THREADS packed|striped`.
//! Creates FILES files of SIZE bytes from THREADS concurrent writers
//! (create, write, close), then reads every file back from a fresh client
//! (open, read, close). Prints one line per phase.

use owfs_posix::{Caller, Options, PosixFs};
use std::sync::Arc;
use std::time::Instant;

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    if a.len() != 6 {
        eprintln!("usage: smallfiles META_URL FILES SIZE THREADS packed|striped");
        std::process::exit(2);
    }
    let (url, files, size, threads) = (a[1].clone(), a[2].parse::<usize>().unwrap(), a[3].parse::<usize>().unwrap(), a[4].parse::<usize>().unwrap());
    let packed = a[5] == "packed";
    let opts = Options { kernel_checks: true, packed, ..Default::default() };
    let fs = Arc::new(PosixFs::connect(&url, opts.clone()).await.unwrap());
    let c = Caller::root();
    let dir = fs.mkdir(&c, owfs_meta::fs::ROOT, &format!("{}-{files}-{size}-{}", a[5], std::process::id()), 0o755).await.unwrap().ino;
    let data: Arc<Vec<u8>> = Arc::new((0..size).map(|i| (i * 31 + 7) as u8).collect());

    // Warm-up, untimed: a fresh metadata leader grants no leases for its
    // grace period (10 s), and the first packed write opens the file log.
    let (_, h) = fs.create(&c, dir, "warmup", 0o644, libc::O_WRONLY, true).await.unwrap();
    fs.write(h, 0, &data).await.unwrap();
    fs.release(h).await.unwrap();

    let t = Instant::now();
    let mut tasks = Vec::new();
    for th in 0..threads {
        let (fs, data, c) = (fs.clone(), data.clone(), c.clone());
        tasks.push(tokio::spawn(async move {
            let mut inos = Vec::new();
            for i in (th..files).step_by(threads) {
                let (f, h) = fs.create(&c, dir, &format!("f{i}"), 0o644, libc::O_WRONLY, true).await.unwrap();
                fs.write(h, 0, &data).await.unwrap();
                fs.release(h).await.unwrap();
                inos.push(f.ino);
            }
            inos
        }));
    }
    let mut inos = Vec::new();
    for t in tasks {
        inos.extend(t.await.unwrap());
    }
    report("create+write+close", &a[5], files, size, threads, t.elapsed());
    fs.shutdown().await;

    let rd = Arc::new(PosixFs::connect(&url, opts).await.unwrap());
    let inos = Arc::new(inos);
    let t = Instant::now();
    let mut tasks = Vec::new();
    for th in 0..threads {
        let (rd, inos, c) = (rd.clone(), inos.clone(), c.clone());
        tasks.push(tokio::spawn(async move {
            for i in (th..inos.len()).step_by(threads) {
                let h = rd.open(&c, inos[i], libc::O_RDONLY).await.unwrap();
                let got = rd.read(h, 0, size as u32).await.unwrap();
                assert_eq!(got.len(), size);
                rd.release(h).await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    report("open+read+close", &a[5], files, size, threads, t.elapsed());
    rd.shutdown().await;
}

fn report(phase: &str, mode: &str, files: usize, size: usize, threads: usize, took: std::time::Duration) {
    let s = took.as_secs_f64();
    println!(
        "{mode:8} {phase:20} files={files} size={size} threads={threads}: {:.0} files/s, {:.1} MB/s, {:.0} µs/file/thread",
        files as f64 / s,
        (files * size) as f64 / s / 1e6,
        s * 1e6 * threads as f64 / files as f64
    );
}
