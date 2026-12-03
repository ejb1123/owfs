//! owfsctl: manage an owfs cluster from the command line. This is the
//! interface the Proxmox storage plugin calls (like Ceph's plugin calls `rbd`),
//! so every command can emit JSON.

use clap::{Parser, Subcommand};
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
    /// Metadata servers: membership of the Raft group.
    #[command(subcommand)]
    Meta(MetaCmd),
    /// Data protection: how many stripes are degraded (a shard on a node
    /// that isn't Up, or not placed). The manager repairs them.
    Health,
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
enum MetaCmd {
    /// List metadata servers: id, voter or learner, replication progress
    /// (of the root group, or of `--group`).
    Members {
        #[arg(long, default_value_t = 0)]
        group: u32,
    },
    /// Metadata groups, where their buckets are, and moves in progress.
    Map,
    /// Create a metadata group hosted on these servers (each must be a
    /// member of the root group, e.g. added with `meta add URL --learner`).
    GroupCreate {
        #[arg(required = true)]
        servers: Vec<String>,
    },
    /// Add a server to a metadata group.
    GroupAdd { group: u32, url: String },
    /// Remove a server from a metadata group.
    GroupRemove { group: u32, url: String },
    /// Move buckets of a filesystem to another group ("all", or ranges
    /// like 0-2047,4000). Clone families are moved whole.
    Move {
        #[arg(long, default_value_t = 0)]
        fs: u32,
        buckets: String,
        to: u32,
        /// Wait until the move has finished.
        #[arg(long)]
        wait: bool,
    },
    /// Add a metadata server (start it first with `owfs-meta --join --url URL`).
    /// It catches up as a learner, then becomes a voter.
    Add {
        url: String,
        /// Keep it a learner (a non-voting replica).
        #[arg(long)]
        learner: bool,
    },
    /// Remove a metadata server by id or URL (one at a time; the leader may
    /// remove itself, it steps down afterwards).
    Remove { member: String },
    /// Hand leadership to another server (default: the most up-to-date one).
    Transfer { id: Option<u32> },
}

#[derive(Subcommand)]
enum NodeCmd {
    /// List chunk servers and their states.
    List,
    /// Register a new chunk server (the manager rebalances onto it).
    Add {
        url: String,
        /// Failure domain (e.g. the server's hostname or a rack).
        #[arg(long)]
        domain: Option<String>,
    },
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
                        println!("{:>4}  {:<5}  {:<16} {}", n.id, format!("{:?}", n.state).to_lowercase(), d, n.url);
                    }
                }
            }
            NodeCmd::Domain { id, domain } => meta.set_node_domain(*id, domain).await?,
            NodeCmd::Add { url, domain } => {
                let mut n = meta.add_node(url).await?;
                if let Some(d) = domain {
                    meta.set_node_domain(n.id, d).await?;
                    n.domain = d.clone();
                }
                if cli.json { println!("{}", serde_json::to_string(&n).unwrap()) } else { println!("added node {} ({})", n.id, n.url) }
            }
            NodeCmd::Out { id } => meta.set_node_state(*id, NodeState::Out).await?,
            NodeCmd::In { id } => meta.set_node_state(*id, NodeState::Up).await?,
        }
        return Ok(());
    }
    if let Cmd::Meta(cmd) = &cli.cmd {
        let info = match cmd {
            MetaCmd::Members { group } => meta.group_members_of(*group).await?,
            MetaCmd::Map => {
                let map = meta.routing().await?;
                if cli.json {
                    println!("{}", serde_json::to_string(&map).unwrap());
                    return Ok(());
                }
                println!("shard map epoch {}", map.epoch);
                println!("  group 0 (root)");
                for (g, i) in &map.groups {
                    println!("  group {g}: {}", i.members.join(", "));
                }
                for (fs, g) in &map.homes {
                    println!("  fs {fs}: group {g}");
                }
                for (fs, t) in &map.splits {
                    let mut by: std::collections::BTreeMap<u32, std::collections::BTreeSet<u16>> = Default::default();
                    for (b, g) in t.iter().enumerate() {
                        by.entry(*g).or_default().insert(b as u16);
                    }
                    for (g, set) in by {
                        println!("  fs {fs} buckets {}: group {g}", owfs_meta::shard::Buckets::Some(set).describe());
                    }
                }
                for m in &map.moves {
                    let state = if m.committed { "finishing" } else { "copying" };
                    println!("  move {}: fs {} buckets {} group {} -> {} ({state})", m.id, m.fs, m.buckets.describe(), m.from, m.to);
                }
                return Ok(());
            }
            MetaCmd::GroupCreate { servers } => {
                let g = meta.group_create(servers).await?;
                if cli.json { println!("{g}") } else { println!("created metadata group {g}") }
                return Ok(());
            }
            MetaCmd::GroupAdd { group, url } => meta.group_add(*group, url).await?,
            MetaCmd::GroupRemove { group, url } => {
                meta.group_remove(*group, url).await?;
                return Ok(());
            }
            MetaCmd::Move { fs, buckets, to, wait } => {
                let b = owfs_meta::shard::Buckets::parse(buckets)
                    .ok_or_else(|| VolumeError::Invalid(format!("bad bucket list {buckets:?}")))?;
                let ids = meta.move_buckets(*fs, b, *to).await?;
                if !cli.json {
                    println!("started moves {ids:?}");
                }
                while *wait && meta.routing().await?.moves.iter().any(|m| ids.contains(&m.id)) {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }
                if cli.json {
                    println!("{}", serde_json::to_string(&ids).unwrap());
                }
                return Ok(());
            }
            MetaCmd::Add { url, learner } => meta.add_member(url, *learner).await?,
            MetaCmd::Remove { member } => {
                let id = match member.parse::<u32>() {
                    Ok(id) => id,
                    Err(_) => {
                        let m = meta.members().await?;
                        let url = member.trim_end_matches('/');
                        m.members.iter().find(|x| x.url == url).map(|x| x.id).ok_or_else(|| VolumeError::NotFound(member.clone()))?
                    }
                };
                meta.remove_member(id).await?
            }
            MetaCmd::Transfer { id } => meta.transfer_leadership(*id).await?,
        };
        if cli.json {
            println!("{}", serde_json::to_string(&info).unwrap());
        } else {
            let pending = if info.committed { "" } else { "  (change not committed yet)" };
            println!("term {}  commit {}{pending}", info.term, info.commit);
            for m in &info.members {
                let role = if info.leader == Some(m.id) { "leader" } else if m.voter { "voter" } else { "learner" };
                let contact = m.last_contact_ms.map_or("-".to_string(), |ms| format!("{ms} ms"));
                println!("  {:>3}  {:<7}  {:<28}  match {:>8}  contact {contact}", m.id, role, m.url, m.match_index);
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
        Cmd::Node(_) | Cmd::Health | Cmd::Cluster(_) | Cmd::Meta(_) => unreachable!(),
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
