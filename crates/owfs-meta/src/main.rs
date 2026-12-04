use clap::Parser;
use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{Backend, IoEngine, IoOptions, PollMode};
use owfs_meta::fs::Layout;
use owfs_meta::raft::RaftConfig;
use owfs_meta::node::{node_router, MetaNode, NodeConfig};
use owfs_meta::MetaService;
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "owfs metadata service: namespace + journal on a raw block device")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:7000")]
    listen: String,
    /// Block device or image file holding the metadata journal.
    #[arg(long)]
    device: PathBuf,
    /// Create the image file with this size if it doesn't exist (e.g. 256M).
    #[arg(long, value_parser = parse_size)]
    create_size: Option<u64>,
    /// Write a fresh, empty journal. DESTROYS THE NAMESPACE.
    #[arg(long)]
    format: bool,
    /// Chunk server URL to register when formatting (repeat). Later nodes
    /// are added with `owfsctl node add`.
    #[arg(long = "chunkserver")]
    chunkservers: Vec<String>,
    /// Erasure coding for new files, as DATA+PARITY.
    #[arg(long, default_value = "4+2")]
    layout: String,
    #[arg(long, default_value = "64K", value_parser = parse_size)]
    chunk_size: u64,
    #[arg(long, default_value = "auto")]
    io_backend: String,
    /// Metadata server URLs for a replicated (Raft) cluster: every server,
    /// in the same order on each (repeat). Omit for a standalone server.
    #[arg(long = "peer")]
    peers: Vec<String>,
    /// This server's position in the --peer list (0-based).
    #[arg(long, default_value_t = 0)]
    id: u32,
    /// This server's own URL, as the other metadata servers reach it
    /// (default: its --peer entry). Needed with --join.
    #[arg(long)]
    url: Option<String>,
    /// Join an existing cluster instead of bootstrapping one: start with an
    /// empty configuration and wait to be added (`owfsctl meta add URL`).
    /// Keep passing it on restarts; the configuration comes from the journal.
    #[arg(long)]
    join: bool,
    /// Directory for the journals of the other metadata groups this server
    /// hosts (sharded metadata, `owfsctl meta group`).
    #[arg(long, default_value = "/var/lib/owfs/meta-groups")]
    group_dir: PathBuf,
    /// Size of each group journal image (sparse).
    #[arg(long, default_value = "1G", value_parser = parse_size)]
    group_size: u64,
    /// Snapshot the namespace and compact the journal every N applied changes.
    #[arg(long, default_value_t = 50_000)]
    compact_after: u64,
}

fn parse_size(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('K' | 'k') => (&s[..s.len() - 1], 1u64 << 10),
        Some('M' | 'm') => (&s[..s.len() - 1], 1 << 20),
        Some('G' | 'g') => (&s[..s.len() - 1], 1 << 30),
        _ => (s, 1),
    };
    num.parse::<u64>().map(|n| n * mult).map_err(|e| format!("bad size {s:?}: {e}"))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    owfs_core::cpus::init_process();
    let workers = owfs_core::worker_threads(4);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .on_thread_start(owfs_core::cpus::worker_hook(workers))
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();
    owfs_metrics::process::set_build(env!("CARGO_PKG_VERSION"), owfs_core::format::BUILD);
    owfs_auth::tls::init().await?; // OWFS_TLS: fail now on a bad configuration

    let (d, p) = args.layout.split_once('+').ok_or("layout must look like 4+2")?;
    let layout = Layout { data: d.parse()?, parity: p.parse()?, chunk_size: args.chunk_size as u32 };

    let backend = match args.io_backend.as_str() {
        "threads" => Backend::Threads,
        "uring" | "io_uring" => Backend::IoUring,
        _ => Backend::Auto,
    };
    let (dev, created) = if args.device.exists() {
        (FileDevice::open(&args.device)?, false)
    } else if let Some(size) = args.create_size {
        (FileDevice::create_image(&args.device, size)?, true)
    } else {
        return Err(format!("{} does not exist (pass --create-size)", args.device.display()).into());
    };
    let io_opts = IoOptions { backend, poll: PollMode::Adaptive };
    let io = IoEngine::start(dev, io_opts)?;
    let format = args.format || created;
    if format {
        tracing::warn!(device = %args.device.display(), "formatting metadata journal");
        if !args.join && (layout.data as usize + layout.parity as usize) > args.chunkservers.len() {
            return Err(format!("layout {} needs at least {} --chunkserver", args.layout, layout.data + layout.parity).into());
        }
    }
    if !args.peers.is_empty() && args.id as usize >= args.peers.len() {
        return Err("--id must index into the --peer list".into());
    }
    if args.join && args.url.is_none() {
        return Err("--join needs --url (this server's URL as the others reach it)".into());
    }
    let replicated = args.peers.len() > 1;
    let mut raft = RaftConfig::cluster(args.id, if args.join { vec![] } else { args.peers.iter().map(|p| owfs_auth::url(p)).collect() });
    raft.compact_after = args.compact_after;
    raft.url = args.url.as_deref().map(owfs_auth::url);
    raft.join = args.join;
    // A joining server's journal is filled by the leader: never seed it.
    let format_seed = format && !args.join;
    let svc = MetaService::start(io, layout, raft.clone(), format).await?;
    // This server's URL: what the other metadata servers call it.
    let my_url = raft.my_url();
    let my_url = if my_url.is_empty() { format!("http://{}", args.listen) } else { my_url };
    let node = MetaNode::start(
        svc.clone(),
        NodeConfig {
            url: my_url,
            group_dir: args.group_dir.clone(),
            group_size: args.group_size,
            layout,
            io: io_opts,
            raft,
            tick: std::time::Duration::from_millis(250),
        },
    );
    if format_seed && !args.chunkservers.is_empty() {
        // Register the initial chunk servers once a leader exists. Every
        // formatted server tries; duplicates are refused by the state machine.
        let svc = svc.clone();
        let seeds = args.chunkservers.clone();
        tokio::spawn(async move {
            loop {
                for url in &seeds {
                    match svc.add_node(url).await {
                        Ok(_) | Err(owfs_meta::MetaError::Fs(owfs_meta::fs::FsError::Exists)) => {}
                        Err(_) => break, // not leader (yet): retry below
                    }
                }
                if svc.config().await.is_ok_and(|c| c.nodes.len() >= seeds.len()) || !replicated {
                    return;
                }
                if svc.status().leader.is_some() && svc.status().role != owfs_meta::raft::Role::Leader {
                    return; // another server leads and registers them
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        });
    }

    if format_seed {
        // A new cluster starts with every feature this build has. Raising
        // needs a leader and every peer up, so keep trying for a while.
        let svc = svc.clone();
        tokio::spawn(async move {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(300);
            while svc.fs_level().await < owfs_meta::fs::MAX_LEVEL && std::time::Instant::now() < deadline {
                let _ = svc.raise_level(None).await;
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        });
    }

    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!(listen = %args.listen, replicated, "metadata service up");
    // Cluster token = cluster admin; tenant tokens (owfs1.*) are checked
    // against the replicated credentials (see `owfs_meta::app`).
    axum::serve(owfs_auth::listener(listener)?, owfs_meta::app_with(svc, node_router(node), owfs_auth::token()))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
