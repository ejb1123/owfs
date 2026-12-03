//! owfsctl: manage an owfs cluster from the command line. This is the
//! interface the Proxmox storage plugin calls (like Ceph's plugin calls `rbd`),
//! so every command can emit JSON.

use clap::{Parser, Subcommand};
use owfs_volume::nodeadmin;
use owfs_volume::volume::{VolumeError, Volumes};

#[derive(Parser)]
#[command(about = "Manage owfs volumes", version)]
struct Cli {
    /// Metadata service URL.
    #[arg(long, global = true, default_value_t = owfs_client::meta::default_meta_url())]
    meta: String,
    /// Machine-readable output.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Block volumes (VM disks).
    #[command(subcommand)]
    Volume(VolCmd),
    /// Chunk servers.
    #[command(subcommand)]
    Node(NodeCmd),
    /// Cluster capacity.
    Status,
    /// Versions and upgrades.
    #[command(subcommand)]
    Cluster(ClusterCmd),
    /// After an offline `owfs-fsck`.
    #[command(subcommand)]
    Fsck(FsckCmd),
    /// Data protection: how many stripes are degraded (a shard on a node
    /// that isn't Up, or not placed). The manager repairs them.
    Health,
    /// Cluster event log: node up/down, rebuilds, leader changes...
    Events {
        /// Only events after this sequence number.
        #[arg(long, default_value_t = 0)]
        since: u64,
        /// Show at most this many (the newest), or with --since the oldest.
        #[arg(long, short = 'n', default_value_t = 50)]
        limit: usize,
        /// Keep printing new events as they arrive.
        #[arg(long, short = 'f')]
        follow: bool,
        /// Record an event instead (kind, e.g. "maintenance"), with --message.
        #[arg(long)]
        post: Option<String>,
        #[arg(long, default_value = "")]
        message: String,
        /// Severity of a posted event: info, warning, critical.
        #[arg(long, default_value = "info")]
        severity: String,
    },
}

#[derive(Subcommand)]
enum ClusterCmd {
    /// Show the cluster feature level and what each metadata server supports.
    Level,
    /// After every metadata server runs the new release: enable its
    /// features (raise the cluster feature level). Not reversible.
    Upgrade {
        /// Target level (default: the highest every server supports).
        #[arg(long)]
        level: Option<u32>,
    },
}

#[derive(Subcommand)]
enum FsckCmd {
    /// Turn the stripes `owfs-fsck --lost FILE` found unrecoverable into
    /// holes (zeros) in the files that still use them, so reads stop
    /// failing. Run with the cluster up; files in use are skipped.
    MarkLost { file: std::path::PathBuf },
}

#[derive(Subcommand)]
enum NodeCmd {
    /// List chunk servers and their states.
    List,
    /// Register a new chunk server (the manager rebalances onto it). Checks
    /// first that it is reachable and its device and protocol are usable.
    Add {
        url: String,
        /// Failure domain (e.g. the server's hostname or a rack).
        #[arg(long)]
        domain: Option<String>,
        /// Register without probing the server first.
        #[arg(long)]
        force: bool,
        /// Wait, showing progress, until rebalance has moved data onto it.
        #[arg(long)]
        wait: bool,
    },
    /// Move everything off a node while it stays readable (protection
    /// never drops), e.g. to retire or replace a drive. The manager does
    /// the moves; new data avoids the node at once.
    Drain {
        id: u32,
        /// Skip the free-space check (never the protection check).
        #[arg(long)]
        force: bool,
        /// Wait, showing progress, until nothing is left on it.
        #[arg(long)]
        wait: bool,
        /// After waiting, unregister it (implies --wait).
        #[arg(long)]
        remove: bool,
        /// With --wait: give up after this many seconds without progress.
        #[arg(long, default_value_t = 600)]
        stall_secs: u64,
    },
    /// Stop draining a node: it takes new data again (rebalance evens out).
    Undrain { id: u32 },
    /// Unregister a drained node, or an Out node whose data repair has
    /// rebuilt elsewhere. Refused while anything still references it.
    Remove { id: u32 },
    /// What metadata still places on each node (drain progress).
    Refs,
    /// Put a node in a failure domain ("" = its own). Stripes are spread
    /// so no domain holds more of a stripe than needed; the manager moves
    /// existing data to match.
    Domain { id: u32, domain: String },
    /// Take a node out: the manager rebuilds its shards elsewhere.
    Out { id: u32 },
    /// Bring a node back in.
    In { id: u32 },
}

#[derive(Subcommand)]
enum VolCmd {
    /// Create a sparse volume.
    Create {
        name: String,
        #[arg(long, value_parser = parse_size)]
        size: u64,
        /// Data layout: stripes (default) or segments (4 KiB
        /// redirect-on-write: much faster random writes; no linked clones
        /// or shrinking yet).
        #[arg(long, default_value = "stripes")]
        layout: owfs_volume::volume::VolumeLayout,
    },
    /// Delete a volume and free its data.
    Delete { name: String },
    /// List volumes.
    List,
    /// Show one volume.
    Info { name: String },
    /// Grow a volume.
    Resize {
        name: String,
        #[arg(long, value_parser = parse_size)]
        size: u64,
    },
    /// Snapshots (instant, copy-on-write).
    #[command(subcommand)]
    Snapshot(SnapCmd),
    /// Instant linked clone of SRC@SNAPSHOT as DST.
    Clone { src: String, snapshot: String, dst: String },
    /// Rename a volume.
    Rename { from: String, to: String },
    /// Write a volume's (or `volume@snapshot`'s) contents to stdout, raw.
    Export { name: String },
    /// Read raw contents from stdin into a volume: created with `--size` if
    /// it doesn't exist (all-zero chunks are skipped, so it stays sparse).
    Import {
        name: String,
        #[arg(long, value_parser = parse_size)]
        size: Option<u64>,
        #[arg(long, default_value = "stripes")]
        layout: owfs_volume::volume::VolumeLayout,
    },
}

#[derive(Subcommand)]
enum SnapCmd {
    Create { volume: String, snapshot: String },
    Delete { volume: String, snapshot: String },
    /// Revert the volume to the snapshot (volume must not be in use).
    Rollback { volume: String, snapshot: String },
    List { volume: String },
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

fn human(b: u64) -> String {
    let units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut v = b as f64;
    let mut u = 0;
    while v >= 1024.0 && u < units.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    format!("{v:.1} {}", units[u])
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cli = Cli::parse();
    if let Err(e) = run(cli).await {
        eprintln!("owfsctl: {e}");
        std::process::exit(match e {
            VolumeError::NotFound(_) => 2,
            VolumeError::Exists(_) => 3,
            _ => 1,
        });
    }
}

async fn run(cli: Cli) -> Result<(), VolumeError> {
    let meta = owfs_client::meta::MetaClient::new(&cli.meta)?;
    if let Cmd::Node(cmd) = &cli.cmd {
        use owfs_meta::fs::NodeState;
        match cmd {
            NodeCmd::List => {
                let nodes = meta.config().await?.nodes;
                if cli.json {
                    println!("{}", serde_json::to_string(&nodes).unwrap());
                } else {
                    for n in nodes {
                        let d = if n.domain.is_empty() { "-" } else { n.domain.as_str() };
                        let state = format!("{:?}{}", n.state, if n.draining { ",draining" } else { "" }).to_lowercase();
                        println!("{:>4}  {:<14}  {:<16} {}", n.id, state, d, n.url);
                    }
                }
            }
            NodeCmd::Domain { id, domain } => meta.set_node_domain(*id, domain).await?,
            NodeCmd::Add { url, domain, force, wait } => {
                if !force {
                    let p = nodeadmin::probe(url).await.map_err(|e| VolumeError::Invalid(format!("{e} (--force registers anyway)")))?;
                    if p.chunks > 0 {
                        eprintln!(
                            "warning: {} already holds {} chunks ({} used); if the device comes from another cluster, reformat it",
                            p.url,
                            p.chunks,
                            nodeadmin::human(p.used_bytes)
                        );
                    }
                    if !cli.json {
                        eprintln!("{}: owfs device v{}, {} of {} used, build {}", p.url, p.device_version, nodeadmin::human(p.used_bytes), nodeadmin::human(p.total_bytes), p.build);
                    }
                }
                let mut n = meta.add_node(url).await?;
                if let Some(d) = domain {
                    meta.set_node_domain(n.id, d).await?;
                    n.domain = d.clone();
                }
                if cli.json { println!("{}", serde_json::to_string(&n).unwrap()) } else { println!("added node {} ({})", n.id, n.url) }
                if *wait {
                    nodeadmin::wait_rebalanced(&meta, n.id, std::time::Duration::from_secs(120), cli.json).await.map_err(VolumeError::Invalid)?;
                }
            }
            NodeCmd::Drain { id, force, wait, remove, stall_secs } => {
                let check = nodeadmin::drain_check(&meta, *id).await?;
                for w in &check.warnings {
                    eprintln!("warning: {w}");
                }
                if !check.errors.is_empty() && !force {
                    return Err(VolumeError::Invalid(format!("not draining node {id}: {}", check.errors.join("; "))));
                }
                meta.set_node_drain(*id, true).await.map_err(|e| match e {
                    owfs_client::ClientError::Fs(owfs_meta::fs::FsError::Busy) => VolumeError::Invalid(format!(
                        "not draining node {id}: too few other nodes would be left to hold a full stripe"
                    )),
                    e => e.into(),
                })?;
                if !cli.json {
                    eprintln!("node {id} draining: new data avoids it; owfs-manager moves its shards off");
                }
                if *wait || *remove {
                    nodeadmin::wait_drained(&meta, *id, std::time::Duration::from_secs(*stall_secs), cli.json).await.map_err(VolumeError::Invalid)?;
                }
                if *remove {
                    meta.remove_node(*id).await?;
                    if !cli.json {
                        println!("node {id} removed");
                    }
                }
            }
            NodeCmd::Undrain { id } => meta.set_node_drain(*id, false).await?,
            NodeCmd::Remove { id } => meta.remove_node(*id).await.map_err(|e| match e {
                owfs_client::ClientError::Fs(owfs_meta::fs::FsError::Busy) => VolumeError::Invalid(format!(
                    "node {id} still holds data (drain it first, or wait for it to finish: `owfsctl node refs`)"
                )),
                e => e.into(),
            })?,
            NodeCmd::Refs => {
                let refs = meta.node_refs().await?;
                if cli.json {
                    println!("{}", serde_json::to_string(&refs).unwrap());
                } else {
                    println!("{:>4}  {:>12}  {:>12}  {:>5}", "node", "stripe", "seg-epoch", "wal");
                    for (id, r) in refs {
                        println!("{id:>4}  {:>12}  {:>12}  {:>5}", r.stripe_shards, r.epoch_shards, r.wals);
                    }
                }
            }
            NodeCmd::Out { id } => meta.set_node_state(*id, NodeState::Out).await?,
            NodeCmd::In { id } => meta.set_node_state(*id, NodeState::Up).await?,
        }
        return Ok(());
    }
    if let Cmd::Fsck(FsckCmd::MarkLost { file }) = &cli.cmd {
        let text = std::fs::read(file).map_err(|e| VolumeError::Invalid(format!("{}: {e}", file.display())))?;
        let lost: owfs_meta::offline::LostData =
            serde_json::from_slice(&text).map_err(|e| VolumeError::Invalid(format!("{}: {e}", file.display())))?;
        let done = nodeadmin::mark_lost(&meta, &lost).await?;
        if cli.json {
            println!("{}", serde_json::to_string(&done).unwrap());
        } else {
            for d in &done {
                println!("{} stripe {}: {}", d.path, d.stripe, d.outcome);
            }
            for s in &lost.segments {
                println!("{} segment {}/{}: lost (segment volumes: restore from a backup)", s.path, s.epoch, s.seg);
            }
        }
        return Ok(());
    }
    if let Cmd::Cluster(cmd) = &cli.cmd {
        let info = match cmd {
            ClusterCmd::Level => meta.level().await?,
            ClusterCmd::Upgrade { level } => meta.raise_level(*level).await?,
        };
        if cli.json {
            println!("{}", serde_json::to_string(&info).unwrap());
        } else {
            let common = info.servers.iter().map(|s| s.max_level.unwrap_or(0)).min().unwrap_or(0);
            println!("cluster feature level {}", info.level);
            for s in &info.servers {
                let sup = s.max_level.map_or("unreachable".to_string(), |m| format!("supports up to {m}"));
                let build = s.build.as_deref().map(|b| format!(" (owfs {b})")).unwrap_or_default();
                println!("  meta {:>2}  {:<28} {sup}{build}", s.id, s.url.as_deref().unwrap_or("standalone"));
            }
            if matches!(cmd, ClusterCmd::Level) && common > info.level {
                println!("all servers support level {common}: run `owfsctl cluster upgrade` to enable it");
            }
        }
        return Ok(());
    }
    if let Cmd::Events { since, limit, follow, post, message, severity } = &cli.cmd {
        use owfs_meta::events::{NewEvent, Severity};
        if let Some(kind) = post {
            let sev: Severity = severity.parse().map_err(VolumeError::Invalid)?;
            let who = format!("owfsctl@{}", std::env::var("HOSTNAME").unwrap_or_else(|_| "?".into()));
            let seq = meta.post_event(&NewEvent::new(sev, kind, &who, message.clone())).await?;
            if cli.json { println!("{}", serde_json::json!({ "seq": seq })) } else { println!("recorded event {seq}") }
            return Ok(());
        }
        // Without --since: the newest `limit` events.
        let mut since = *since;
        if since == 0 {
            let last = meta.events(u64::MAX, 0).await?.last_seq;
            since = last.saturating_sub(*limit as u64);
        }
        loop {
            let page = meta.events(since, *limit).await?;
            if !page.enabled && !cli.json {
                eprintln!("the event log needs cluster feature level {}: run `owfsctl cluster upgrade`", owfs_meta::events::LEVEL_EVENTS);
                return Ok(());
            }
            for e in &page.events {
                if cli.json {
                    println!("{}", serde_json::to_string(e).unwrap());
                } else {
                    println!("{}", format_event(e));
                }
            }
            since = page.events.last().map_or(since, |e| e.seq);
            if !*follow {
                return Ok(());
            }
            if page.events.len() < *limit {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }
    if let Cmd::Health = cli.cmd {
        use owfs_meta::fs::{NodeState, NO_NODE};
        let cfg = meta.config().await?;
        let state: std::collections::HashMap<u32, NodeState> = cfg.nodes.iter().map(|n| (n.id, n.state)).collect();
        let stripes = meta.all_stripes().await?;
        let degraded = stripes
            .iter()
            .filter(|(_, _, l)| l.nodes.iter().any(|n| *n == NO_NODE || state.get(n) != Some(&NodeState::Up)))
            .count();
        let up = cfg.nodes.iter().filter(|n| n.state == NodeState::Up).count();
        // Failure domains: a stripe survives losing any one domain only if
        // the shards it has already lost (on nodes that aren't Up) plus the
        // most it has in any one domain don't exceed its parity.
        let dom: std::collections::HashMap<u32, String> = cfg.nodes.iter().map(|n| (n.id, n.domain_key())).collect();
        let domains: std::collections::HashSet<&String> =
            cfg.nodes.iter().filter(|n| n.state == NodeState::Up).map(|n| &dom[&n.id]).collect();
        let parity = cfg.layout.parity as usize;
        let exposed = stripes
            .iter()
            .filter(|(_, _, l)| {
                let live: Vec<u32> = l.nodes.iter().copied().filter(|n| state.get(n) == Some(&NodeState::Up)).collect();
                let lost = l.nodes.len() - live.len();
                lost + owfs_core::placement::max_per_domain(live, |n| dom[&n].clone()) > parity
            })
            .count();
        // Data transport per chunk server (its /rdma counters; older
        // servers without the endpoint show as unknown).
        let http = owfs_auth::http_builder().timeout(std::time::Duration::from_secs(2)).build().ok();
        let mut transports = Vec::new();
        for n in cfg.nodes.iter().filter(|n| n.state == NodeState::Up) {
            let Some(http) = &http else { break };
            let r = http.get(format!("{}/rdma", n.url.trim_end_matches('/'))).send().await;
            let v = match r {
                Ok(r) if r.status().is_success() => r.json::<serde_json::Value>().await.ok(),
                _ => None,
            };
            transports.push((n.id, n.url.clone(), v));
        }
        if cli.json {
            let t: Vec<serde_json::Value> =
                transports.iter().map(|(id, url, v)| serde_json::json!({"id": id, "url": url, "rdma": v})).collect();
            println!(
                "{}",
                serde_json::json!({"stripes": stripes.len(), "degraded": degraded, "nodes_up": up, "nodes": cfg.nodes.len(),
                    "domains": domains.len(), "domain_exposed": exposed, "transport": t})
            );
        } else {
            for (id, url, v) in &transports {
                let g = |k: &str| v.as_ref().and_then(|v| v.get(k)).and_then(|x| x.as_u64()).unwrap_or(0);
                let ep = v.as_ref().and_then(|v| v.get("endpoint")).and_then(|e| e.as_str()).map(str::to_string);
                match (v, ep) {
                    (None, _) => println!("node {id:>3} {url}: transport unknown (no /rdma: older server)"),
                    (Some(_), None) => println!("node {id:>3} {url}: TCP only (no RDMA listener)"),
                    (Some(_), Some(ep)) => println!(
                        "node {id:>3} {url}: RDMA {ep}, {} conns open, {} requests, {} read / {} written, pool {} of {} in use",
                        g("conns_open"),
                        g("requests"),
                        human(g("bytes_read")),
                        human(g("bytes_written")),
                        human(g("pool_in_use")),
                        human(g("pool_bytes")),
                    ),
                }
            }
            println!("{} stripes, {degraded} degraded; {up}/{} nodes up", stripes.len(), cfg.nodes.len());
            match exposed {
                0 => println!("{} failure domains; every stripe survives losing any one domain", domains.len()),
                n => println!(
                    "{} failure domains; {n} stripes would become unreadable if one domain failed{}",
                    domains.len(),
                    if domains.len() as u64 * cfg.layout.parity as u64 >= (cfg.layout.data + cfg.layout.parity) as u64 {
                        " (the manager is spreading them)"
                    } else {
                        " (too few domains for this layout)"
                    }
                ),
            }
        }
        return Ok(());
    }
    let vols = Volumes::connect(&cli.meta).await?;
    let json = |v: &dyn erased::Json| println!("{}", v.to_json());
    match cli.cmd {
        Cmd::Volume(VolCmd::Create { name, size, layout }) => {
            let v = vols.create_with(&name, size, layout).await?;
            if cli.json { json(&v) } else { println!("created {} ({})", v.name, human(v.size)) }
        }
        Cmd::Volume(VolCmd::Delete { name }) => {
            vols.delete(&name).await?;
            if !cli.json {
                println!("deleted {name}");
            }
        }
        Cmd::Volume(VolCmd::List) => {
            let list = vols.list().await?;
            if cli.json {
                json(&list)
            } else {
                for v in list {
                    println!("{:<40} {:>12}", v.name, human(v.size));
                }
            }
        }
        Cmd::Volume(VolCmd::Info { name }) => {
            let v = vols.info(&name).await?;
            if cli.json { json(&v) } else { println!("{}  {} ({} bytes)", v.name, human(v.size), v.size) }
        }
        Cmd::Volume(VolCmd::Resize { name, size }) => {
            let v = vols.resize(&name, size).await?;
            if cli.json { json(&v) } else { println!("resized {} to {}", v.name, human(v.size)) }
        }
        Cmd::Volume(VolCmd::Snapshot(cmd)) => match cmd {
            SnapCmd::Create { volume, snapshot } => vols.snapshot(&volume, &snapshot).await?,
            SnapCmd::Delete { volume, snapshot } => vols.delete_snapshot(&volume, &snapshot).await?,
            SnapCmd::Rollback { volume, snapshot } => vols.rollback(&volume, &snapshot).await?,
            SnapCmd::List { volume } => {
                let snaps = vols.snapshots(&volume).await?;
                if cli.json {
                    json(&snaps)
                } else {
                    for s in snaps {
                        println!("{:<30} {:>12}", s.name, human(s.size));
                    }
                }
            }
        },
        Cmd::Volume(VolCmd::Clone { src, snapshot, dst }) => {
            let v = vols.clone_volume(&src, &snapshot, &dst).await?;
            if cli.json { json(&v) } else { println!("cloned {src}@{snapshot} -> {} ({})", v.name, human(v.size)) }
        }
        Cmd::Volume(VolCmd::Rename { from, to }) => vols.rename(&from, &to).await?,
        Cmd::Volume(VolCmd::Export { name }) => export(&vols, &name).await?,
        Cmd::Volume(VolCmd::Import { name, size, layout }) => import(&vols, &name, size, layout).await?,
        Cmd::Node(_) | Cmd::Health | Cmd::Cluster(_) | Cmd::Fsck(_) | Cmd::Events { .. } => unreachable!(),
        Cmd::Status => {
            let c = vols.capacity().await?;
            if cli.json {
                json(&c)
            } else {
                println!(
                    "{} used of {} ({} available), {}/{} chunk servers up",
                    human(c.used),
                    human(c.total),
                    human(c.available),
                    c.nodes_up,
                    c.nodes_total
                );
            }
        }
    }
    Ok(())
}

mod erased {
    pub trait Json {
        fn to_json(&self) -> String;
    }
    impl<T: serde::Serialize> Json for T {
        fn to_json(&self) -> String {
            serde_json::to_string(self).expect("serializable")
        }
    }
}

/// Chunk size for export/import streaming.
const STREAM_CHUNK: u64 = 4 << 20;

async fn open_session(vols: &Volumes, export: &str) -> Result<owfs_volume::session::Session, VolumeError> {
    owfs_volume::session::Session::open(vols, export, 64).await.map_err(|e| match e {
        owfs_volume::session::OpenError::Unknown(m) => VolumeError::NotFound(m),
        owfs_volume::session::OpenError::Invalid(m) => VolumeError::Invalid(m),
    })
}

async fn export(vols: &Volumes, name: &str) -> Result<(), VolumeError> {
    use tokio::io::AsyncWriteExt;
    let s = open_session(vols, name).await?;
    let size = s.size().await;
    let mut out = tokio::io::stdout();
    let mut off = 0;
    while off < size {
        let n = STREAM_CHUNK.min(size - off);
        let data = s.read(off, n).await?;
        out.write_all(&data).await.map_err(|e| VolumeError::Invalid(format!("stdout: {e}")))?;
        off += n;
    }
    out.flush().await.map_err(|e| VolumeError::Invalid(format!("stdout: {e}")))?;
    s.close().await;
    Ok(())
}

async fn import(vols: &Volumes, name: &str, size: Option<u64>, layout: owfs_volume::volume::VolumeLayout) -> Result<(), VolumeError> {
    use tokio::io::AsyncReadExt;
    if vols.info(name).await.is_err() {
        let size = size.ok_or_else(|| VolumeError::Invalid(format!("{name} doesn't exist: give --size to create it")))?;
        vols.create_with(name, size, layout).await?;
    }
    let s = open_session(vols, name).await?;
    let size = s.size().await;
    let mut inp = tokio::io::stdin();
    let mut buf = vec![0u8; STREAM_CHUNK as usize];
    let mut off = 0u64;
    loop {
        // Fill a whole chunk (stdin may deliver less per read).
        let mut got = 0;
        while got < buf.len() {
            let n = inp.read(&mut buf[got..]).await.map_err(|e| VolumeError::Invalid(format!("stdin: {e}")))?;
            if n == 0 {
                break;
            }
            got += n;
        }
        if got == 0 {
            break;
        }
        if off + got as u64 > size {
            s.close().await;
            return Err(VolumeError::Invalid(format!("input is larger than {name} ({size} bytes)")));
        }
        if buf[..got].iter().any(|&b| b != 0) {
            s.write(off, &buf[..got], false).await?;
        }
        off += got as u64;
        if got < buf.len() {
            break;
        }
    }
    s.flush().await?;
    s.close().await;
    Ok(())
}

/// One line: `seq  2026-12-03 14:10:00Z  WARN  node_down  node=3  meta-0: node 3 is down (was up)`.
fn format_event(e: &owfs_meta::events::Event) -> String {
    let (d, t) = utc(e.ev.time);
    let mut subject = String::new();
    if let Some(n) = e.ev.node {
        subject.push_str(&format!(" node={n}"));
    }
    if let Some(i) = e.ev.ino {
        subject.push_str(&format!(" ino={i}"));
    }
    let sev = match e.ev.severity {
        owfs_meta::events::Severity::Info => "INFO",
        owfs_meta::events::Severity::Warning => "WARN",
        owfs_meta::events::Severity::Critical => "CRIT",
    };
    format!("{:>6}  {d} {t}Z  {sev:<4}  {:<16}{subject}  {}: {}", e.seq, e.ev.kind, e.ev.source, e.ev.message)
}

/// Unix seconds as ("YYYY-MM-DD", "HH:MM:SS") in UTC (civil-from-days).
fn utc(secs: i64) -> (String, String) {
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + (month <= 2) as i64;
    (format!("{year:04}-{month:02}-{day:02}"), format!("{:02}:{:02}:{:02}", rem / 3600, rem % 3600 / 60, rem % 60))
}

#[cfg(test)]
mod tests {
    #[test]
    fn utc_dates() {
        assert_eq!(super::utc(0), ("1970-01-01".into(), "00:00:00".into()));
        assert_eq!(super::utc(1_796_310_000), ("2026-12-03".into(), "15:00:00".into()));
        assert_eq!(super::utc(951_782_400), ("2000-02-29".into(), "00:00:00".into()));
    }
}
