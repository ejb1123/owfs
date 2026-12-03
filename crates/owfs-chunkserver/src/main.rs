use clap::Parser;
use owfs_chunkserver::blockdev::FileDevice;
use owfs_chunkserver::ioq::{Backend, IoEngine, IoOptions, PollMode};
use owfs_chunkserver::store::ChunkStore;
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "owfs chunk server: owns a raw block device and serves erasure-coded chunks")]
struct Args {
    /// Address to listen on.
    #[arg(long, default_value = "127.0.0.1:7100")]
    listen: String,
    /// Block device (e.g. /dev/nvme0n1) or image file to own.
    #[arg(long)]
    device: PathBuf,
    /// Create the image file with this size if it doesn't exist (e.g. 1G, 512M).
    #[arg(long, value_parser = parse_size)]
    create_size: Option<u64>,
    /// Write a fresh owfs layout to the device. DESTROYS ALL DATA ON IT.
    #[arg(long)]
    format: bool,
    /// Slot size used when formatting: the largest chunk a slot can hold.
    #[arg(long, default_value = "1M", value_parser = parse_size)]
    slot_size: u64,
    /// I/O backend: auto (io_uring on Linux if allowed), threads, uring.
    #[arg(long, default_value = "auto", value_parser = parse_backend)]
    io_backend: Backend,
    /// Busy-poll a full core for completions (lowest latency, WEKA-style).
    #[arg(long)]
    spin: bool,
}

fn parse_backend(s: &str) -> Result<Backend, String> {
    match s {
        "auto" => Ok(Backend::Auto),
        "threads" => Ok(Backend::Threads),
        "uring" | "io_uring" => Ok(Backend::IoUring),
        _ => Err(format!("unknown backend {s:?} (auto, threads, uring)")),
    }
}

fn parse_size(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('K' | 'k') => (&s[..s.len() - 1], 1u64 << 10),
        Some('M' | 'm') => (&s[..s.len() - 1], 1 << 20),
        Some('G' | 'g') => (&s[..s.len() - 1], 1 << 30),
        Some('T' | 't') => (&s[..s.len() - 1], 1 << 40),
        _ => (s, 1),
    };
    num.parse::<u64>().map(|n| n * mult).map_err(|e| format!("bad size {s:?}: {e}"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();

    let (dev, created) = if args.device.exists() {
        (FileDevice::open(&args.device)?, false)
    } else if let Some(size) = args.create_size {
        (FileDevice::create_image(&args.device, size)?, true)
    } else {
        return Err(format!("{} does not exist (pass --create-size to create an image)", args.device.display()).into());
    };

    let io = IoEngine::start(
        dev,
        IoOptions { backend: args.io_backend, poll: if args.spin { PollMode::Spin } else { PollMode::Adaptive } },
    )?;

    // Never format implicitly unless we just created the image ourselves.
    let store = if args.format || created {
        tracing::warn!(device = %args.device.display(), "formatting device");
        ChunkStore::format(io, args.slot_size as usize).await?
    } else {
        ChunkStore::open(io).await?
    };

    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!(listen = %args.listen, device = %args.device.display(), "chunk server up");
    tokio::select! {
        r = owfs_chunkserver::serve(listener, store, owfs_auth::token()) => r?,
        _ = tokio::signal::ctrl_c() => {}
    }
    Ok(())
}
