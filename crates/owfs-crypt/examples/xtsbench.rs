//! Single-core throughput of volume encryption: XTS-AES-256 over 1 MiB of
//! 4 KiB blocks (encrypt and decrypt), and WAL sealing of 64 KiB records.
//!
//!   cargo run --release -p owfs-crypt --example xtsbench

use owfs_crypt::{Family, VolumeCipher, FORMAT};
use std::time::Instant;

fn main() {
    let key = owfs_crypt::generate_key();
    let c = VolumeCipher::new(FORMAT, [(1, owfs_crypt::zeroize::Zeroizing::new(key.to_vec()))]).unwrap();
    let mut buf = vec![0x5au8; 1 << 20];
    let fam = Family { ino: 1, stripe: 2, version: 0x301 };
    let rounds = 4096; // 4 GiB
    for (name, enc) in [("xts encrypt", true), ("xts decrypt", false)] {
        let t = Instant::now();
        for _ in 0..rounds {
            if enc {
                c.encrypt_blocks(1, fam, 0, &mut buf).unwrap();
            } else {
                c.decrypt_blocks(1, fam, 0, &mut buf).unwrap();
            }
        }
        let s = t.elapsed().as_secs_f64();
        println!("{name}: {:.2} GiB/s per core ({:.3} CPU-s per GiB)", rounds as f64 / 1024.0 / s, s / (rounds as f64 / 1024.0));
    }
    let rec = vec![7u8; 64 << 10];
    let n = 16384; // 1 GiB
    let t = Instant::now();
    for i in 0..n {
        let s = c.seal(&(i as u64).to_le_bytes(), &rec);
        std::hint::black_box(s);
    }
    let s = t.elapsed().as_secs_f64();
    println!("wal seal (AES-256-GCM): {:.2} GiB/s per core", n as f64 * 64.0 / 1024.0 / 1024.0 / s);
}
