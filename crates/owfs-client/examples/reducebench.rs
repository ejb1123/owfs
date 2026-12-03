//! Compression ratio and CPU cost of segment-volume data reduction on real
//! files (docs/design-reduce.md, "Measurements").
//!
//!   cargo run --release -p owfs-client --example reducebench -- FILE...
//!
//! For each file: the share of all-zero 4 KiB blocks, duplicate blocks
//! (BLAKE3-128, within the file), and for lz4 / zstd levels × unit sizes the
//! stored size as the writer would lay it out (zero blocks as holes, units
//! aligned to `unit` blocks, kept compressed only when that saves >= 1/8,
//! byte-packed), plus single-core compress and decompress throughput in
//! MiB/s of logical data. Env: ALGS (e.g. "lz4,zstd1,zstd3"), UNITS
//! (e.g. "1,4,8,16"), MAX_MB (read at most this much of each file).

use owfs_client::reduce::{self, compress, decompress, is_zero};
use owfs_meta::fs::Compress;
use std::collections::HashSet;
use std::io::Read;
use std::time::Instant;

const B: usize = 4096;

fn main() {
    let files: Vec<String> = std::env::args().skip(1).collect();
    if files.is_empty() {
        eprintln!("usage: reducebench FILE...");
        std::process::exit(2);
    }
    let algs: Vec<(String, Compress)> = std::env::var("ALGS")
        .unwrap_or_else(|_| "lz4,zstd1,zstd3,zstd9".into())
        .split(',')
        .map(|a| {
            let c = match a {
                "lz4" => Compress::Lz4,
                z if z.starts_with("zstd") => Compress::Zstd { level: z[4..].parse().unwrap_or(3) },
                _ => panic!("unknown algorithm {a}"),
            };
            (a.to_string(), c)
        })
        .collect();
    let units: Vec<usize> =
        std::env::var("UNITS").unwrap_or_else(|_| "1,2,4,8,16".into()).split(',').map(|u| u.parse().unwrap()).collect();
    let max = std::env::var("MAX_MB").ok().and_then(|m| m.parse::<u64>().ok()).unwrap_or(4096) << 20;

    println!("file\tlogical_MiB\tzero%\tdup%(nonzero)\thash_MiB/s");
    println!("\talg\tunit\tstored_MiB\tratio\tratio+zero+dedup\tcompress_MiB/s\tdecompress_MiB/s");
    for f in files {
        let mut data = Vec::new();
        std::fs::File::open(&f).unwrap().take(max).read_to_end(&mut data).unwrap();
        data.truncate(data.len() / B * B);
        let n = data.len() / B;
        let block = |i: usize| &data[i * B..(i + 1) * B];
        let zero: Vec<bool> = (0..n).map(|i| is_zero(block(i))).collect();
        let nz = zero.iter().filter(|&&z| z).count();
        let t = Instant::now();
        let mut seen = HashSet::new();
        let mut dup = vec![false; n];
        for i in (0..n).filter(|&i| !zero[i]) {
            dup[i] = !seen.insert(reduce::hash(block(i)));
        }
        let hash_rate = ((n - nz) * B) as f64 / t.elapsed().as_secs_f64() / (1 << 20) as f64;
        let ndup = dup.iter().filter(|&&d| d).count();
        let mib = |b: usize| b as f64 / (1 << 20) as f64;
        println!(
            "{}\t{:.0}\t{:.1}\t{:.1}\t{:.0}",
            f,
            mib(n * B),
            100.0 * nz as f64 / n.max(1) as f64,
            100.0 * ndup as f64 / (n - nz).max(1) as f64,
            hash_rate
        );
        for (name, c) in &algs {
            for &u in &units {
                // Units: aligned groups of u blocks, minus zero blocks (holes).
                // `all` also drops duplicate blocks (references).
                let (mut stored, mut stored_all, mut raw_in) = (0usize, 0usize, 0usize);
                let mut ctime = 0f64;
                let mut packed: Vec<(u8, Vec<u8>, usize)> = Vec::new();
                let mut buf = Vec::with_capacity(u * B);
                for g in (0..n).step_by(u) {
                    for pass in 0..2 {
                        // pass 0: zeros only; pass 1: zeros + dedup
                        let mut i = g;
                        while i < (g + u).min(n) {
                            let skip = |i: usize| zero[i] || (pass == 1 && dup[i]);
                            if skip(i) {
                                i += 1;
                                continue;
                            }
                            let mut j = i + 1;
                            while j < (g + u).min(n) && !skip(j) {
                                j += 1;
                            }
                            buf.clear();
                            buf.extend_from_slice(&data[i * B..j * B]);
                            let t = Instant::now();
                            let z = compress(*c, &buf);
                            if pass == 0 {
                                ctime += t.elapsed().as_secs_f64();
                                raw_in += buf.len();
                            }
                            let sz = z.as_ref().map_or(buf.len(), |z| z.1.len());
                            if pass == 0 {
                                stored += sz;
                                if let Some((alg, z)) = z {
                                    if packed.len() < 20000 {
                                        packed.push((alg, z, buf.len()));
                                    }
                                }
                            } else {
                                stored_all += sz;
                            }
                            i = j;
                        }
                    }
                }
                let t = Instant::now();
                let mut out = vec![0u8; u * B];
                let mut dec_bytes = 0usize;
                for (alg, z, len) in &packed {
                    decompress(*alg, z, &mut out[..*len]).unwrap();
                    dec_bytes += len;
                }
                let dtime = t.elapsed().as_secs_f64();
                let logical = (n * B) as f64;
                println!(
                    "\t{}\t{}\t{:.1}\t{:.2}\t{:.2}\t{:.0}\t{:.0}",
                    name,
                    u,
                    mib(stored),
                    (raw_in as f64 / stored.max(1) as f64),
                    logical / stored_all.max(1) as f64,
                    mib(raw_in) / ctime.max(1e-9),
                    mib(dec_bytes) / dtime.max(1e-9),
                );
            }
        }
    }
}
