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
    /// TLS certificates: cluster CA, node certificates, trust bundle.
    #[command(subcommand)]
    Tls(TlsCmd),
    /// Key providers for encryption at rest.
    #[command(subcommand)]
    Kms(KmsCmd),
}

#[derive(Subcommand)]
enum KmsCmd {
    /// Create a new master key (KEK) in a file key directory and make it
    /// current (OWFS_KMS=file:<dir>). Then `owfsctl volume rekey --kek`
    /// re-wraps volume keys with it.
    NewKey {
        #[arg(long, default_value = "/etc/owfs/kek")]
        dir: std::path::PathBuf,
    },
}

#[derive(Subcommand)]
enum TlsCmd {
    /// Create a cluster CA (ca.crt, ca.key) in --dir. Keep ca.key off the nodes.
    InitCa {
        #[arg(long)]
        dir: std::path::PathBuf,
        #[arg(long, default_value = "owfs cluster CA")]
        name: String,
        #[arg(long, default_value_t = 3650)]
        days: u32,
    },
    /// Issue a node certificate (server + client) signed by the CA in --ca:
    /// writes node.crt, node.key and ca.crt into --out (default /etc/owfs/tls).
    Issue {
        #[arg(long)]
        ca: std::path::PathBuf,
        #[arg(long, default_value = owfs_auth::tls::DEFAULT_DIR)]
        out: std::path::PathBuf,
        /// Certificate name (also a DNS SAN): usually the host name.
        #[arg(long)]
        name: String,
        /// More names peers dial this node by: host names or IP addresses.
        #[arg(long = "san")]
        sans: Vec<String>,
        #[arg(long, default_value_t = 397)]
        days: u32,
    },
    /// Show the certificates in a TLS directory (or one PEM file).
    Show {
        #[arg(long, default_value = owfs_auth::tls::DEFAULT_DIR)]
        dir: std::path::PathBuf,
    },
    /// Add a CA certificate to the trust bundle (CA rotation, step 1).
    TrustAdd {
        pem: std::path::PathBuf,
        #[arg(long, default_value = owfs_auth::tls::DEFAULT_DIR)]
        dir: std::path::PathBuf,
    },
    /// Remove a CA from the trust bundle by fingerprint prefix (CA rotation, last step).
    TrustRemove {
        fingerprint: String,
        #[arg(long, default_value = owfs_auth::tls::DEFAULT_DIR)]
        dir: std::path::PathBuf,
    },
}

fn tls_cmd(cmd: &TlsCmd, json: bool) -> Result<(), String> {
    use owfs_auth::tls::certs::{self, CertInfo};
    let when = |t: i64| {
        let days = (t - std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64) / 86400;
        if days >= 0 { format!("in {days} days") } else { format!("EXPIRED {} days ago", -days) }
    };
    let print = |label: &str, i: &CertInfo| {
        if json {
            println!(
                "{}",
                serde_json::json!({"file": label, "subject": i.subject, "issuer": i.issuer, "sans": i.sans,
                    "not_before": i.not_before, "not_after": i.not_after, "ca": i.is_ca, "sha256": i.fingerprint})
            );
        } else {
            println!("{label}: {}{}", i.subject, if i.is_ca { " (CA)" } else { "" });
            println!("  issuer   {}", i.issuer);
            if !i.sans.is_empty() {
                println!("  names    {}", i.sans.join(", "));
            }
            println!("  expires  {}", when(i.not_after));
            println!("  sha256   {}", i.fingerprint);
        }
    };
    let e = |e: owfs_auth::tls::Error| e.to_string();
    match cmd {
        TlsCmd::InitCa { dir, name, days } => print(&dir.join("ca.crt").display().to_string(), &certs::init_ca(dir, name, *days).map_err(e)?),
        TlsCmd::Issue { ca, out, name, sans, days } => {
            print(&out.join("node.crt").display().to_string(), &certs::issue(ca, out, name, sans, *days).map_err(e)?)
        }
        TlsCmd::Show { dir } => {
            let files = if dir.is_file() { vec![dir.clone()] } else { vec![dir.join("node.crt"), dir.join("ca.crt")] };
            for f in files.iter().filter(|f| f.exists()) {
                for c in certs::read_pem(f).map_err(e)? {
                    print(&f.display().to_string(), &certs::info(&c).map_err(e)?);
                }
            }
            if !dir.is_file() {
                // Same checks a daemon does at startup (chain, key match).
                let s = owfs_auth::tls::Settings::in_dir(owfs_auth::tls::Mode::On, dir);
                match owfs_auth::tls::Context::new(s) {
                    Ok(_) if !json => println!("ok: certificate, key and trust bundle load"),
                    Ok(_) => {}
                    Err(err) => return Err(err.to_string()),
                }
            }
        }
        TlsCmd::TrustAdd { pem, dir } => {
            for f in certs::trust_add(&dir.join("ca.crt"), pem).map_err(e)? {
                println!("{f}");
            }
        }
        TlsCmd::TrustRemove { fingerprint, dir } => {
            for f in certs::trust_remove(&dir.join("ca.crt"), fingerprint).map_err(e)? {
                println!("{f}");
            }
        }
    }
    Ok(())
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
        /// Encrypt at rest with a new per-volume key wrapped by OWFS_KMS's
        /// master key (data is encrypted in the client before erasure coding).
        #[arg(long)]
        encrypt: bool,
    },
    /// Rotate an encrypted volume's keys: a new key generation for new data,
    /// or with --kek re-wrap its keys with the current master key (all
    /// encrypted volumes when no name is given).
    Rekey {
        name: Option<String>,
        #[arg(long)]
        kek: bool,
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
    if let Cmd::Kms(KmsCmd::NewKey { dir }) = &cli.cmd {
        match owfs_client::crypt::new_file_kek(dir) {
            Ok(id) => println!("{id}"),
            Err(e) => {
                eprintln!("owfsctl: {e}");
                std::process::exit(1);
            }
        }
        return;
    }
    if let Cmd::Tls(t) = &cli.cmd {
        if let Err(e) = tls_cmd(t, cli.json) {
            eprintln!("owfsctl: {e}");
            std::process::exit(1);
        }
        return;
    }
    if let Err(e) = owfs_auth::tls::init().await {
        eprintln!("owfsctl: {e}");
        std::process::exit(1);
    }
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
        // Data transport per chunk server (its /rdma counters; older
        // servers without the endpoint show as unknown).
        let http = owfs_auth::http_builder().timeout(std::time::Duration::from_secs(2)).build().ok();
        let mut transports = Vec::new();
        for n in cfg.nodes.iter().filter(|n| n.state == NodeState::Up) {
            let Some(http) = &http else { break };
            let r = http.get(format!("{}/rdma", owfs_auth::url(n.url.trim_end_matches('/')))).send().await;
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
        Cmd::Volume(VolCmd::Create { name, size, layout, encrypt }) => {
            let v = vols.create_opts(&name, size, layout, encrypt).await?;
            if cli.json {
                json(&v)
            } else {
                println!("created {} ({}{})", v.name, human(v.size), if encrypt { ", encrypted" } else { "" })
            }
        }
        Cmd::Volume(VolCmd::Rekey { name, kek }) => {
            let names = match name {
                Some(n) => vec![n],
                None if kek => vols.list().await?.into_iter().filter(|v| !v.key_gens.is_empty()).map(|v| v.name).collect(),
                None => return Err(VolumeError::Invalid("give a volume name (only --kek rekeys every volume)".into())),
            };
            for n in names {
                let v = vols.rekey(&n, kek).await?;
                if cli.json {
                    json(&v)
                } else {
                    println!("{}: {} (key generations {:?})", v.name, if kek { "re-wrapped" } else { "new key generation" }, v.key_gens);
                }
            }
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
            if cli.json {
                json(&v)
            } else {
                let enc = if v.key_gens.is_empty() { String::new() } else { format!("  encrypted (key generations {:?})", v.key_gens) };
                println!("{}  {} ({} bytes){enc}", v.name, human(v.size), v.size)
            }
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
        Cmd::Node(_) | Cmd::Health | Cmd::Cluster(_) | Cmd::Tls(_) | Cmd::Kms(_) => unreachable!(),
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
