//! owfs-fsck: offline consistency check of an owfs cluster. Stop every
//! owfs service first (it refuses devices another process has open).
//!
//!   owfs-fsck --journal /dev/m0 --journal /dev/m1 --journal /dev/m2 \
//!             --chunk 0=/dev/d0 --chunk 1=/dev/d1 ... [--repair] [--lost lost.json]
//!
//! Exit status: 0 clean, 1 problems left, 2 usage or I/O error.

use clap::Parser;
use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_fsck::{Device, JournalInput, Report};
use owfs_meta::offline::OfflineJournal;
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Offline consistency check (and safe repair) of an owfs cluster's metadata and chunk stores", version)]
struct Args {
    /// A metadata server's journal device (give every replica you have).
    #[arg(long = "journal", required = true)]
    journals: Vec<PathBuf>,
    /// A chunk store: NODE=DEVICE, NODE being the node id or its URL.
    #[arg(long = "chunk")]
    chunks: Vec<String>,
    /// Fix what's safe: rebuild missing/corrupt shards in place from
    /// parity, complete WAL replicas, delete orphans. Never changes metadata.
    #[arg(long)]
    repair: bool,
    /// Write unrecoverable data here (JSON) for `owfsctl fsck mark-lost`.
    #[arg(long)]
    lost: Option<PathBuf>,
    /// Print the full report as JSON.
    #[arg(long)]
    json: bool,
    /// Also print notes (orphans, lagging replicas, segment tails...).
    #[arg(long, short)]
    verbose: bool,
}

fn main() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .init();
    let args = Args::parse();
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().expect("runtime");
    let code = match rt.block_on(run(&args)) {
        Ok(r) => {
            print_report(&r, &args);
            if let Some(p) = &args.lost {
                if let Err(e) = std::fs::write(p, serde_json::to_vec_pretty(&r.lost).unwrap()) {
                    eprintln!("owfs-fsck: writing {}: {e}", p.display());
                    std::process::exit(2);
                }
            }
            i32::from(r.unresolved() > 0)
        }
        Err(e) => {
            eprintln!("owfs-fsck: {e}");
            2
        }
    };
    std::process::exit(code);
}

fn open_engine(path: &PathBuf) -> Result<IoEngine, String> {
    // No waiting: a device that's locked belongs to a running server.
    let dev = FileDevice::open_with_wait(path, std::time::Duration::ZERO).map_err(|e| format!("{}: {e} (stop the owfs services first)", path.display()))?;
    IoEngine::start(dev, IoOptions::default()).map_err(|e| format!("{}: {e}", path.display()))
}

async fn run(args: &Args) -> Result<Report, String> {
    let mut journals = Vec::new();
    for p in &args.journals {
        let io = open_engine(p)?;
        let journal = OfflineJournal::read(io).await.map_err(|e| format!("{}: {e}", p.display()))?;
        journals.push(JournalInput { path: p.display().to_string(), journal });
    }
    let mut devices = Vec::new();
    for spec in &args.chunks {
        let (node, path) = spec.split_once('=').ok_or(format!("--chunk {spec:?}: expected NODE=DEVICE"))?;
        let path = PathBuf::from(path);
        let store = ChunkStore::open(open_engine(&path)?).await.map_err(|e| format!("{}: {e}", path.display()))?;
        devices.push(Device { node: node.to_string(), path: path.display().to_string(), store });
    }
    owfs_fsck::check(journals, &devices, args.repair).await
}

fn print_report(r: &Report, args: &Args) {
    if args.json {
        println!("{}", serde_json::to_string_pretty(r).unwrap());
        return;
    }
    for (i, j) in r.journals.iter().enumerate() {
        println!(
            "journal {}{}: v{}, snapshot at {}, last entry {} (term {}), commit hint {}",
            j.path,
            if i == r.authoritative { " (authoritative)" } else { "" },
            j.format_version,
            j.snapshot_index,
            j.last_index,
            j.last_term,
            j.commit_hint
        );
    }
    for d in &r.devices {
        println!("node {} {}: {} chunks, {} unreadable, {} bytes used", d.node, d.path, d.chunks, d.corrupt, d.used_bytes);
    }
    println!(
        "checked {} stripe versions, {} segments, {} write-ahead-log records",
        r.stripes_checked, r.segments_checked, r.wal_records_checked
    );
    for f in &r.findings {
        if f.error || args.verbose {
            let tag = match (f.error, f.repaired) {
                (_, true) => "FIXED",
                (true, false) => "ERROR",
                (false, false) => "note",
            };
            println!("{tag:>5} {:<10} {}", f.kind, f.detail);
        }
    }
    let mut counts: std::collections::BTreeMap<&str, (usize, usize)> = Default::default();
    for f in &r.findings {
        let c = counts.entry(f.kind.as_str()).or_default();
        c.0 += 1;
        c.1 += usize::from(f.repaired);
    }
    let summary: Vec<String> = counts.iter().map(|(k, (n, fixed))| if *fixed > 0 { format!("{k} {n} ({fixed} fixed)") } else { format!("{k} {n}") }).collect();
    println!("{}", if summary.is_empty() { "clean".to_string() } else { summary.join(", ") });
    match r.unresolved() {
        0 => println!("no unresolved problems"),
        n => println!("{n} unresolved problems{}", if args.repair { "" } else { " (--repair fixes what is safe)" }),
    }
}
