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
        if cli.json {
            println!(
                "{}",
                serde_json::json!({"stripes": stripes.len(), "degraded": degraded, "nodes_up": up, "nodes": cfg.nodes.len(),
                    "domains": domains.len(), "domain_exposed": exposed})
            );
        } else {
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
        Cmd::Node(_) | Cmd::Health | Cmd::Cluster(_) => unreachable!(),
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
