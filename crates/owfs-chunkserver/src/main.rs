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
    /// Block device (e.g. /dev/nvme0n1) or image file to own, or an NVMe
    /// namespace driven by SPDK (builds with the `spdk` feature):
    /// `spdk:trtype=PCIe,traddr=0000:5e:00.0[,ns=1]` for a drive bound to
    /// vfio-pci, `spdk:trtype=TCP,adrfam=IPv4,traddr=...,trsvcid=...,subnqn=...`
    /// for NVMe/TCP. Env: OWFS_SPDK_MEM_MB (DMA memory, 256), OWFS_SPDK_NO_HUGE.
    #[arg(long)]
    device: PathBuf,
    /// Create the image file with this size if it doesn't exist (e.g. 1G, 512M).
    #[arg(long, value_parser = parse_size)]
    create_size: Option<u64>,
    /// Write a fresh owfs layout to the device. DESTROYS ALL DATA ON IT.
    #[arg(long)]
    format: bool,
    /// Largest chunk accepted, set when formatting (a multiple of 4K, at most
    /// ~3.9M). `--slot-size` is the old name.
    #[arg(long, alias = "slot-size", default_value = "1M", value_parser = parse_size)]
    max_chunk: u64,
    /// I/O backend: auto (io_uring on Linux if allowed), threads, uring.
    #[arg(long, default_value = "auto", value_parser = parse_backend)]
    io_backend: Backend,
    /// Busy-poll a full core for completions (lowest latency, WEKA-style).
    #[arg(long)]
    spin: bool,
    /// Spin up to this many microseconds for requests and completions after
    /// the last I/O before sleeping (0 = never spin, the default; env
    /// OWFS_IO_SPIN_US). A CPU budget per idle period instead of --spin's
    /// full core.
    #[arg(long)]
    spin_us: Option<u64>,
    /// RDMA (RoCE/InfiniBand) listen address for the data protocol: `auto`
    /// (the TCP address's IP, port + 1000, if an RDMA device serves it;
    /// never on loopback), `off`, or `ip:port`. Clients use it when they can
    /// and fall back to TCP otherwise. Needs a locked-memory limit of at
    /// least OWFS_RDMA_POOL_MB (default 32) MiB per client connection.
    #[arg(long, default_value = "auto")]
    rdma_listen: String,
    /// owx (AF_XDP over UDP) listener for the data protocol: `IFACE` or
    /// `IFACE:PORT` (default port: the TCP port + 2000), on the interface's
    /// IPv4 address. Needs the `xdp` build feature and root. Clients built
    /// with `xdp` use it when they can, TCP otherwise. Off by default.
    #[arg(long)]
    xdp_listen: Option<String>,
    /// Allow --xdp-listen on loopback or an interface carrying the default
    /// route (the host's uplink). Never set this in scripts.
    #[arg(long)]
    xdp_force: bool,
    /// owx on a DPDK port instead of AF_XDP: the ethdev by name (a VF's PCI
    /// address, or a vdev such as net_af_packet0). Needs the `dpdk` build
    /// feature. Only on a dedicated port or VF, never the host's routed ports.
    #[arg(long, requires = "dpdk_ip", conflicts_with = "xdp_listen")]
    dpdk_device: Option<String>,
    /// The DPDK port's own IPv4 address [:PORT] (default port: the TCP port
    /// + 2000). The kernel must not use this address; the port answers ARP.
    #[arg(long, requires = "dpdk_device")]
    dpdk_ip: Option<String>,
    /// DPDK EAL arguments, space-separated (e.g. "-a 0000:41:00.2", or
    /// "--no-pci --no-huge -m 512 --vdev=net_af_packet0,iface=veth1").
    #[arg(long, default_value = "", requires = "dpdk_device")]
    dpdk_eal: String,
    /// Print the device's on-disk format and usage as JSON, then exit
    /// (the chunk server for that device must be stopped).
    #[arg(long, conflicts_with = "format")]
    inspect: bool,
    /// Print the drive's identity and health (SMART, classified error log)
    /// as JSON, then exit. Read-only: the device is not opened as a chunk
    /// store, so it works on any drive, including ones owfs doesn't use.
    #[arg(long, conflicts_with_all = ["format", "inspect"])]
    drive_info: bool,
    /// Seconds between drive health readings (SMART, error log).
    #[arg(long, default_value_t = 60)]
    drive_poll_secs: u64,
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

/// --spin wins; else a spin budget from --spin-us or OWFS_IO_SPIN_US.
fn poll_mode(spin: bool, spin_us: Option<u64>) -> PollMode {
    let us = spin_us.or_else(|| std::env::var("OWFS_IO_SPIN_US").ok().and_then(|v| v.trim().parse().ok())).unwrap_or(0);
    match (spin, us) {
        (true, _) => PollMode::Spin,
        (false, 0) => PollMode::Adaptive,
        (false, us) => PollMode::Budget(std::time::Duration::from_micros(us)),
    }
}

fn rdma_listener(spec: &str, tcp: std::net::SocketAddr) -> Result<Option<owfs_wire::rdma::Server>, String> {
    use owfs_wire::rdma::{device_count, RdmaConfig, Server};
    let cfg = RdmaConfig::from_env();
    match spec {
        "off" | "none" => Ok(None),
        "auto" => {
            if tcp.ip().is_loopback() || device_count() == 0 {
                return Ok(None);
            }
            let Some(port) = tcp.port().checked_add(1000) else { return Ok(None) };
            match Server::bind(std::net::SocketAddr::new(tcp.ip(), port), cfg) {
                Ok(s) => Ok(Some(s)),
                Err(e) => {
                    tracing::info!(error = %e, "no RDMA listener (pass --rdma-listen ip:port to require one)");
                    Ok(None)
                }
            }
        }
        addr => {
            let a: std::net::SocketAddr = addr.parse().map_err(|e| format!("--rdma-listen {addr:?}: {e}"))?;
            Server::bind(a, cfg).map(Some).map_err(|e| format!("RDMA listener on {a}: {e}"))
        }
    }
}

#[cfg(all(target_os = "linux", feature = "xdp"))]
fn xdp_listener(spec: &str, force: bool, tcp: std::net::SocketAddr) -> Result<owfs_chunkserver::XdpServer, String> {
    use owfs_wire::xdp::endpoint::{check_interface, if_ipv4, EndpointConfig};
    let (ifname, port) = match spec.rsplit_once(':') {
        Some((i, p)) => (i, p.parse::<u16>().map_err(|e| format!("--xdp-listen {spec:?}: {e}"))?),
        None => (spec, tcp.port().checked_add(2000).ok_or("--xdp-listen: TCP port + 2000 overflows; give IFACE:PORT")?),
    };
    check_interface(ifname, force).map_err(|e| format!("--xdp-listen: {e}"))?;
    let ip = if_ipv4(ifname).map_err(|e| format!("--xdp-listen {ifname}: no IPv4 address: {e}"))?;
    let token = owfs_auth::token();
    owfs_chunkserver::XdpServer::bind(EndpointConfig::new(ifname, ip, port), token.as_deref()).map_err(|e| format!("owx listener on {ifname} {ip}:{port}: {e}"))
}

#[cfg(all(target_os = "linux", feature = "dpdk"))]
fn dpdk_listener(device: &str, ip: &str, eal: &str, tcp: std::net::SocketAddr) -> Result<owfs_chunkserver::XdpServer, String> {
    use owfs_wire::xdp::dpdk::DpdkConfig;
    use owfs_wire::xdp::endpoint::EndpointConfig;
    let (ip, port) = match ip.rsplit_once(':') {
        Some((i, p)) => (i, p.parse::<u16>().map_err(|e| format!("--dpdk-ip {ip:?}: {e}"))?),
        None => (ip, tcp.port().checked_add(2000).ok_or("--dpdk-ip: TCP port + 2000 overflows; give IP:PORT")?),
    };
    let ip: std::net::Ipv4Addr = ip.parse().map_err(|e| format!("--dpdk-ip {ip:?}: {e}"))?;
    let eal: Vec<String> = eal.split_whitespace().map(String::from).collect();
    let token = owfs_auth::token();
    owfs_chunkserver::XdpServer::bind_dpdk(EndpointConfig::new(device, ip, port), &DpdkConfig::new(eal, device), token.as_deref())
        .map_err(|e| format!("owx on DPDK {device} {ip}:{port}: {e}"))
}

#[cfg(not(all(target_os = "linux", feature = "dpdk")))]
fn dpdk_listener(_: &str, _: &str, _: &str, _: std::net::SocketAddr) -> Result<owfs_chunkserver::XdpServer, String> {
    Err("--dpdk-device: this build has no DPDK support (Linux, cargo feature `dpdk`)".into())
}

#[cfg(not(all(target_os = "linux", feature = "xdp")))]
fn xdp_listener(_: &str, _: bool, _: std::net::SocketAddr) -> Result<owfs_chunkserver::XdpServer, String> {
    Err("--xdp-listen: this build has no AF_XDP support (Linux, cargo feature `xdp`)".into())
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
    if args.drive_info {
        let d = owfs_chunkserver::drive::DriveState::open(Default::default(), &args.device);
        let h = d.poll();
        println!("{}", serde_json::to_string_pretty(&serde_json::json!({ "drive": d.info, "health": h }))?);
        return Ok(());
    }
    owfs_auth::tls::init().await?; // OWFS_TLS: fail now on a bad configuration

    owfs_chunkserver::ioq::on_driver_start(|| {
        owfs_core::cpus::pin_thread();
    });
    let opts = IoOptions { backend: args.io_backend, poll: poll_mode(args.spin, args.spin_us) };
    let dev_name = args.device.to_string_lossy().into_owned();
    let (io, created) = if owfs_spdk::Spec::is_spdk(&dev_name) {
        // SPDK user-space NVMe driver (feature `spdk`): the drive must be
        // bound to vfio-pci (scripts/spdk-drive.sh), or an NVMe-oF target.
        if args.create_size.is_some() {
            return Err("--create-size is for image files, not spdk: devices".into());
        }
        (owfs_spdk::engine(&owfs_spdk::Spec::parse(&dev_name)?, opts)?, false)
    } else {
        if args.inspect && !args.device.exists() {
            return Err(format!("{} does not exist", args.device.display()).into());
        }
        let (dev, created) = if args.device.exists() {
            (FileDevice::open(&args.device)?, false)
        } else if let Some(size) = args.create_size {
            (FileDevice::create_image(&args.device, size)?, true)
        } else {
            return Err(format!("{} does not exist (pass --create-size to create an image)", args.device.display()).into());
        };
        (IoEngine::start(dev, opts)?, created)
    };

    // Never format implicitly unless we just created the image ourselves.
    let store = if args.format || created {
        tracing::warn!(device = %args.device.display(), "formatting device");
        ChunkStore::format(io, args.max_chunk as usize).await?
    } else {
        ChunkStore::open(io).await?
    };

    if args.inspect {
        let (used, total) = store.usage();
        let out = serde_json::json!({
            "device": args.device,
            "format": store.format_info(),
            "supports": { "oldest": owfs_chunkserver::store::SUPPORT.oldest, "current": owfs_chunkserver::store::SUPPORT.current },
            "build": owfs_core::format::BUILD,
            "max_chunk": store.max_chunk(),
            "chunks": store.chunks(),
            "used_bytes": used,
            "total_bytes": total,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }

    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    let mut rdma = rdma_listener(&args.rdma_listen, listener.local_addr()?)?;
    if rdma.is_some() && !owfs_auth::tls::global().rdma_ok() {
        tracing::warn!("RDMA disabled: data-path TLS is on and RDMA isn't encrypted (OWFS_TLS_RDMA=allow to use it on a trusted fabric)");
        rdma = None;
    }
    let xdp = match (&args.xdp_listen, &args.dpdk_device) {
        (None, None) => None,
        _ if !owfs_auth::tls::global().rdma_ok() => {
            tracing::warn!("owx disabled: data-path TLS is on and owx isn't encrypted (OWFS_TLS_RDMA=allow to use it on a trusted fabric)");
            None
        }
        (Some(spec), _) => Some(xdp_listener(spec, args.xdp_force, listener.local_addr()?)?),
        (None, Some(dev)) => Some(dpdk_listener(dev, args.dpdk_ip.as_deref().unwrap_or_default(), &args.dpdk_eal, listener.local_addr()?)?),
    };
    #[cfg(all(target_os = "linux", feature = "xdp"))]
    let xdp_at = xdp.as_ref().map_or("off".to_string(), |x| x.endpoint.local.to_string());
    #[cfg(not(all(target_os = "linux", feature = "xdp")))]
    let xdp_at = "off";
    tracing::info!(
        listen = %args.listen,
        xdp = %xdp_at,
        rdma = %rdma.as_ref().map_or("off".to_string(), |r| r.local_addr().to_string()),
        device = %args.device.display(),
        "chunk server up"
    );
    owfs_chunkserver::accept_capabilities(owfs_auth::token());
    let drive = owfs_chunkserver::drive::DriveState::open(Default::default(), &args.device);
    // Device latency, I/O errors and checksum mismatches for the drive
    // health policy, over the last minute.
    let io_window = owfs_chunkserver::store::IoWindow::new(store.clone(), std::time::Duration::from_secs(60));
    drive.set_io_source(move || io_window.sample());
    tracing::info!(kind = %drive.info.kind, model = ?drive.info.model, serial = ?drive.info.serial, slot = ?drive.info.slot, led = drive.info.locate_led, "drive");
    // Store-side signals (device latency, I/O errors, checksum mismatches)
    // over a 60 s window, read fresh on every /drive/health.
    let window = owfs_chunkserver::drive::StoreWindow::new(std::time::Duration::from_secs(60));
    let s = store.clone();
    drive.set_io_source(move || window.sample(std::time::Instant::now(), s.health()));
    drive.spawn_poller(std::time::Duration::from_secs(args.drive_poll_secs.max(1)));
    tokio::select! {
        r = owfs_chunkserver::serve_all(listener, store, owfs_auth::token(), rdma, xdp, Some(drive)) => r?,
        _ = tokio::signal::ctrl_c() => {}
    }
    Ok(())
}
