//! Data-path transport benchmark: one chunk server process, one client
//! process, PUT / GET / GET_RANGE at a fixed queue depth over TCP or RDMA.
//! Reports throughput and CPU-seconds per GiB for the client and the server
//! separately (utime + stime from /proc/<pid>/stat over the timed phase).
//!
//!   wirebench serve --listen 172.16.1.12:7700 [--rdma-listen 172.16.1.12:8700] [--store /path/img]
//!   wirebench run --addr 172.16.1.12:7700 --transport rdma --op get --size 1M --qd 64 --secs 10 --server-pid N
//!
//! `--store` serves a real chunk store on an image file (default: memory).
//! See scripts/bench-rdma.sh.

use clap::{Parser, Subcommand};
use owfs_chunkserver::store::ChunkStore;
use owfs_core::{ChunkId, StripeId};
use owfs_wire::rdma::{RdmaConfig, Server};
use owfs_wire::{Backend, RdmaEndpoint, RdmaPolicy, Status, Transport, WireClient, RANGE_BLOCK};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Serve {
        #[arg(long)]
        listen: String,
        #[arg(long)]
        rdma_listen: Option<String>,
        /// Image file for a real chunk store (created, 1M max chunk).
        #[arg(long)]
        store: Option<PathBuf>,
        #[arg(long, default_value = "64G", value_parser = size)]
        store_size: u64,
    },
    Run {
        #[arg(long)]
        addr: String,
        #[arg(long, default_value = "tcp")]
        transport: String,
        /// put, get, range (4 KiB GET_RANGE of a chunk)
        #[arg(long, default_value = "get")]
        op: String,
        #[arg(long, default_value = "1M", value_parser = size)]
        size: u64,
        #[arg(long, default_value_t = 64)]
        qd: usize,
        #[arg(long, default_value_t = 10)]
        secs: u64,
        /// Distinct chunks (written first for get/range).
        #[arg(long, default_value_t = 512)]
        keys: u64,
        #[arg(long)]
        server_pid: Option<u32>,
        #[arg(long, default_value = "")]
        label: String,
    },
}

fn size(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let (n, m) = match s.chars().last() {
        Some('K' | 'k') => (&s[..s.len() - 1], 1u64 << 10),
        Some('M' | 'm') => (&s[..s.len() - 1], 1 << 20),
        Some('G' | 'g') => (&s[..s.len() - 1], 1 << 30),
        _ => (s, 1),
    };
    n.parse::<u64>().map(|n| n * m).map_err(|e| e.to_string())
}

type Key = (u64, u64, u64, u8);

#[derive(Clone, Default)]
struct Mem(Arc<Mutex<HashMap<Key, Arc<Vec<u8>>>>>);

impl Backend for Mem {
    async fn put(&self, id: ChunkId, data: Vec<u8>) -> Status {
        self.0.lock().unwrap().insert((id.stripe.inode, id.stripe.stripe, id.version, id.index), Arc::new(data));
        Status::Ok
    }
    async fn get(&self, id: ChunkId) -> Result<Vec<u8>, Status> {
        let d = self.0.lock().unwrap().get(&(id.stripe.inode, id.stripe.stripe, id.version, id.index)).cloned();
        d.map(|d| d.to_vec()).ok_or(Status::NotFound) // one copy, like reading a store
    }
    async fn delete(&self, id: ChunkId) -> Status {
        self.0.lock().unwrap().remove(&(id.stripe.inode, id.stripe.stripe, id.version, id.index));
        Status::Ok
    }
}

/// CPU seconds (user + system) a process has used.
fn cpu_secs(pid: u32) -> f64 {
    let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let rest = s.rsplit_once(')').map_or("", |(_, r)| r);
    let f: Vec<&str> = rest.split_whitespace().collect();
    let ticks = |i: usize| f.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    // Fields after the command: state=0 ... utime=11, stime=12. CLK_TCK is 100.
    (ticks(11) + ticks(12)) / 100.0
}

fn cid(k: u64) -> ChunkId {
    ChunkId { stripe: StripeId { inode: 1, stripe: k }, version: 1, index: 0 }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into())).init();
    match Args::parse().cmd {
        Cmd::Serve { listen, rdma_listen, store, store_size } => {
            let l = tokio::net::TcpListener::bind(&listen).await?;
            let rdma = match rdma_listen {
                Some(a) => Some(Server::bind(a.parse()?, RdmaConfig::from_env())?),
                None => None,
            };
            eprintln!("serving tcp {listen} rdma {:?} pid {}", rdma.as_ref().map(|r| r.local_addr()), std::process::id());
            if let Some(path) = store {
                let _ = std::fs::remove_file(&path);
                let store = ChunkStore::create_image(&path, store_size, 1 << 20).await?;
                owfs_chunkserver::serve_with_rdma(l, store, None, rdma).await?;
            } else {
                let mem = Mem::default();
                let ep = rdma.as_ref().map(|r| RdmaEndpoint { host: r.local_addr().ip().to_string(), port: r.local_addr().port() });
                if let Some(r) = rdma {
                    tokio::spawn(r.serve(mem.clone(), None, 4 << 20));
                }
                loop {
                    let (s, _) = l.accept().await?;
                    tokio::spawn(owfs_wire::serve_conn_advertising(s, mem.clone(), None, 4 << 20, ep.clone()));
                }
            }
        }
        Cmd::Run { addr, transport, op, size, qd, secs, keys, server_pid, label } => {
            let size = size as usize;
            let policy = if transport == "rdma" { RdmaPolicy::Require } else { RdmaPolicy::Off };
            let c = Arc::new(WireClient::new(addr, None).with_rdma(policy, None));
            let t = c.transport().await?;
            assert_eq!(t == Transport::Rdma, transport == "rdma");
            let data = Arc::new((0..size).map(|i| (i * 31) as u8).collect::<Vec<u8>>());
            if op != "put" {
                let mut set = tokio::task::JoinSet::new();
                for k in 0..keys {
                    let (c, d) = (c.clone(), data.clone());
                    set.spawn(async move { assert_eq!(c.put(&cid(k), d.to_vec()).await.unwrap(), Status::Ok) });
                    if set.len() >= qd {
                        set.join_next().await.unwrap()?;
                    }
                }
                while let Some(r) = set.join_next().await {
                    r?;
                }
            }
            let stop = Arc::new(AtomicBool::new(false));
            let (bytes, ops) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
            let me = std::process::id();
            let (c0, s0, t0) = (cpu_secs(me), server_pid.map_or(0.0, cpu_secs), Instant::now());
            let mut set = tokio::task::JoinSet::new();
            for w in 0..qd as u64 {
                let (c, d, stop, bytes, ops, op) = (c.clone(), data.clone(), stop.clone(), bytes.clone(), ops.clone(), op.clone());
                set.spawn(async move {
                    let mut k = w;
                    while !stop.load(Ordering::Relaxed) {
                        let id = cid(k % keys);
                        let n = match op.as_str() {
                            "put" => {
                                assert_eq!(c.put(&id, d.to_vec()).await.unwrap(), Status::Ok);
                                d.len()
                            }
                            "get" => c.get_sized(&id, Some(d.len())).await.unwrap().unwrap().len(),
                            "range" => {
                                let blocks = (d.len() / RANGE_BLOCK).max(1) as u32;
                                c.get_range(&id, (k as u32 * 7) % blocks, 1).await.unwrap().unwrap().len()
                            }
                            o => panic!("unknown op {o}"),
                        };
                        bytes.fetch_add(n as u64, Ordering::Relaxed);
                        ops.fetch_add(1, Ordering::Relaxed);
                        k += qd as u64;
                    }
                });
            }
            tokio::time::sleep(Duration::from_secs(secs)).await;
            let (b, o, el) = (bytes.load(Ordering::Relaxed), ops.load(Ordering::Relaxed), t0.elapsed().as_secs_f64());
            let (c1, s1) = (cpu_secs(me), server_pid.map_or(0.0, cpu_secs));
            stop.store(true, Ordering::Relaxed);
            while set.join_next().await.is_some() {}
            let gib = b as f64 / (1u64 << 30) as f64;
            println!(
                "{label}{t:?} {op:>5} {:>5} qd{qd:<3} {:8.2} GiB/s {:9.0} IOPS | CPU-s/GiB client {:5.2} server {:5.2} | cores client {:4.1} server {:4.1}",
                if size >= 1 << 20 { format!("{}M", size >> 20) } else { format!("{}K", size >> 10) },
                gib / el,
                o as f64 / el,
                (c1 - c0) / gib,
                (s1 - s0) / gib,
                (c1 - c0) / el,
                (s1 - s0) / el,
            );
        }
    }
    Ok(())
}
