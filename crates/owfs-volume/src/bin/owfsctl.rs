//! owfsctl: manage an owfs cluster from the command line. This is the
//! interface the Proxmox storage plugin calls (like Ceph's plugin calls `rbd`),
//! so every command can emit JSON.

use clap::{Parser, Subcommand};

#[path = "../owfsctl_tier.rs"]
mod tiercmd;
use owfs_volume::nodeadmin;
use owfs_client::meta::MetaClient;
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
    /// Filesystem volume commands work in (`name`, or `tenant/name` with
    /// the cluster token). Volume names may also be written `fs/vol`.
    #[arg(long, global = true, env = "OWFS_FS")]
    fs: Option<String>,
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
    /// After an offline `owfs-fsck`.
    #[command(subcommand)]
    Fsck(FsckCmd),
    /// Physical drives: identity, health, locate LED.
    #[command(subcommand)]
    Drive(DriveCmd),
    /// Data protection: how many stripes are degraded (a shard on a node
    /// that isn't Up, or not placed). The manager repairs them.
    Health,
    /// Tiering cold data to object storage.
    #[command(subcommand)]
    Tier(tiercmd::TierCmd),
    /// Snapshot-to-object backups (push, restore, prune).
    Backup {
        #[command(flatten)]
        to: tiercmd::Where,
        #[command(subcommand)]
        cmd: tiercmd::BackupCmd,
    },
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
    /// TLS certificates: cluster CA, node certificates, trust bundle.
    #[command(subcommand)]
    Tls(TlsCmd),
    /// Key providers for encryption at rest.
    #[command(subcommand)]
    Kms(KmsCmd),
    /// Filesystems: separate namespaces with their own layout and quota.
    #[command(subcommand, name = "fs")]
    Filesystem(FsCmd),
    /// Tenants (organizations owning filesystems). Cluster token only.
    #[command(subcommand)]
    Tenant(TenantCmd),
    /// Tenant credentials (tokens).
    #[command(subcommand)]
    Token(TokenCmd),
    /// Show who the configured token authenticates as.
    Whoami,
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
enum FsCmd {
    /// Create a filesystem.
    Create {
        name: String,
        /// Owning tenant (cluster token only; default: your own).
        #[arg(long)]
        tenant: Option<String>,
        /// EC layout for new files, e.g. 4+2 (default: the cluster's).
        #[arg(long)]
        ec: Option<String>,
        /// Chunk size with --ec (default: the cluster's).
        #[arg(long, value_parser = parse_size)]
        chunk_size: Option<u64>,
        /// Default layout of new volumes: stripes or segments.
        #[arg(long)]
        volume_layout: Option<owfs_meta::tenancy::VolumeLayout>,
        /// Capacity quota (sum of volume/file sizes), e.g. 10T.
        #[arg(long, value_parser = parse_limit)]
        max_bytes: Option<Limit>,
        /// Object quota (files + directories).
        #[arg(long, value_parser = parse_limit)]
        max_inodes: Option<Limit>,
        /// Encrypt every volume and file in it: a filesystem key wrapped by
        /// the KMS master key ($OWFS_KMS), wrapping their keys.
        #[arg(long)]
        encrypt: bool,
    },
    /// List filesystems you can see.
    List,
    /// Show one filesystem.
    Info { name: String },
    /// Usage against quotas.
    Usage { name: String },
    /// Change a filesystem.
    Set {
        name: String,
        #[arg(long)]
        rename: Option<String>,
        /// EC layout for new files (e.g. 4+2), or "default".
        #[arg(long)]
        ec: Option<String>,
        #[arg(long, value_parser = parse_size)]
        chunk_size: Option<u64>,
        #[arg(long)]
        volume_layout: Option<owfs_meta::tenancy::VolumeLayout>,
        /// Capacity quota, or "none".
        #[arg(long, value_parser = parse_limit)]
        max_bytes: Option<Limit>,
        /// Object quota, or "none".
        #[arg(long, value_parser = parse_limit)]
        max_inodes: Option<Limit>,
    },
    /// Delete an empty filesystem (and its keys: crypto-erase).
    Delete { name: String },
    /// Rotate a filesystem's keys. `--kek`: rewrap them with the KMS's
    /// current master key (nothing else changes). `--new-gen`: a new
    /// filesystem key for new volumes. `--retire N`: stop using generation N.
    /// Without a flag: turn encryption on for an unencrypted filesystem.
    Rekey {
        name: String,
        #[arg(long)]
        kek: bool,
        #[arg(long)]
        new_gen: bool,
        #[arg(long)]
        retire: Option<u8>,
    },
}

#[derive(Subcommand)]
enum TenantCmd {
    Create {
        name: String,
        #[arg(long, value_parser = parse_limit)]
        max_bytes: Option<Limit>,
        #[arg(long, value_parser = parse_limit)]
        max_inodes: Option<Limit>,
    },
    List,
    Info { name: String },
    Set {
        name: String,
        #[arg(long)]
        rename: Option<String>,
        #[arg(long, value_parser = parse_limit)]
        max_bytes: Option<Limit>,
        #[arg(long, value_parser = parse_limit)]
        max_inodes: Option<Limit>,
    },
    /// Delete a tenant without filesystems (and its tokens).
    Delete { name: String },
}

#[derive(Subcommand)]
enum TokenCmd {
    /// Create a token; it's printed once (put it in /etc/owfs/token on the
    /// tenant's hosts, or $OWFS_TOKEN).
    Create {
        name: String,
        /// admin, user or readonly.
        #[arg(long, default_value = "user")]
        role: owfs_auth::Role,
        /// Tenant (cluster token only; default: your own).
        #[arg(long)]
        tenant: Option<String>,
    },
    List,
    /// Revoke a token by id (takes effect immediately).
    Revoke { id: u32 },
}

#[derive(Subcommand)]
enum ClusterCmd {
    /// Show the cluster feature level and what each metadata server supports.
    Level,
    /// Show or set auto-eject: drain drives that are failing (faulty) or
    /// persistently slower than their peers (slow). owfs-manager also needs
    /// --auto-eject to act.
    EjectPolicy {
        #[arg(long, value_parser = ["on", "off"])]
        faulty: Option<String>,
        #[arg(long, value_parser = ["on", "off"])]
        slow: Option<String>,
    },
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
    /// Even out write load across metadata groups: sample each group's
    /// writes per bucket for `--window` seconds, then move whole filesystems
    /// (or, failing that, buckets) from the busiest group to the idlest.
    Rebalance {
        /// Seconds of load to sample.
        #[arg(long, default_value_t = 10)]
        window: u64,
        /// At most this many planning rounds (each moves load from one
        /// group to another).
        #[arg(long, default_value_t = 8)]
        max_rounds: usize,
        /// Done when the busiest and idlest group are this close (fraction
        /// of the mean group load).
        #[arg(long, default_value_t = 0.1)]
        tolerance: f64,
        /// Don't plan on fewer writes than this in the window (too little
        /// signal).
        #[arg(long, default_value_t = 1000)]
        min_writes: u64,
        /// Print the plan only.
        #[arg(long)]
        dry_run: bool,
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
enum DriveCmd {
    /// A node's drive: model, serial, slot, SMART, error counts, latency.
    Info {
        /// Node id or drive serial.
        target: String,
    },
    /// Blink (on) or stop (off) the drive bay's locate LED.
    Locate {
        /// Node id or drive serial.
        target: String,
        #[arg(value_parser = ["on", "off"])]
        state: String,
    },
}

#[derive(Subcommand)]
enum FsckCmd {
    /// Turn the stripes `owfs-fsck --lost FILE` found unrecoverable into
    /// holes (zeros) in the files that still use them, so reads stop
    /// failing. Run with the cluster up; files in use are skipped.
    MarkLost { file: std::path::PathBuf },
    /// Online, read-only: count stripes, segments and write-ahead-log
    /// records that are fully protected, degraded, or unreadable (fewer
    /// than k shards on Up nodes), from metadata and every Up chunk
    /// server's inventory. Run after a scrub (it drops corrupt chunks).
    /// Exits 2 if anything is unreadable.
    Online,
}

#[derive(Subcommand)]
enum NodeCmd {
    /// List chunk servers and their states.
    List {
        /// Also show each drive (model, serial, slot) and eject/hold state.
        #[arg(long)]
        drives: bool,
    },
    /// Take a drive out for good: drain it (protection never drops), then
    /// owfs-manager removes it and lights its locate LED.
    Eject {
        id: u32,
        #[arg(long, default_value = "operator")]
        reason: String,
    },
    /// Stop ejecting a node (it takes new data again).
    Uneject { id: u32 },
    /// Never auto-eject this node.
    Hold { id: u32 },
    /// Let the auto-eject policy consider this node again.
    Unhold { id: u32 },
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
        /// Data layout: stripes or segments (4 KiB redirect-on-write: much
        /// faster random writes). Default: the filesystem's volume layout.
        #[arg(long)]
        layout: Option<owfs_volume::volume::VolumeLayout>,
        #[command(flatten)]
        ec: EcArgs,
        #[command(flatten)]
        reduce: ReduceArgs,
        /// Encrypt at rest with a new per-volume key wrapped by OWFS_KMS's
        /// master key (data is encrypted in the client before erasure coding).
        #[arg(long)]
        encrypt: bool,
        /// Write-through: every write is durable before it's acknowledged
        /// (no volatile write cache; slower small writes). Default:
        /// write-back, durable at flush/FUA like a disk.
        #[arg(long)]
        write_through: bool,
    },
    /// Turn a volume's write-through mode on or off (takes effect when it's
    /// next attached).
    WriteThrough {
        name: String,
        #[arg(value_parser = ["on", "off"])]
        mode: String,
    },
    /// Set a segment volume's data reduction for new writes (no flags =
    /// off). Existing data keeps its form until rewritten or cleaned.
    Reduce {
        name: String,
        #[command(flatten)]
        reduce: ReduceArgs,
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
        /// Data layout when creating it. Default: the filesystem's.
        #[arg(long)]
        layout: Option<owfs_volume::volume::VolumeLayout>,
        #[command(flatten)]
        ec: EcArgs,
    },
}

/// Erasure coding of a new volume.
#[derive(clap::Args, Clone, Copy)]
struct EcArgs {
    /// Erasure coding DATA+PARITY of its own, e.g. 16+2 or 16+4 (1..=16
    /// data, 1..=4 parity shards; needs at least DATA+PARITY chunk
    /// servers). Default: the cluster's layout.
    #[arg(long)]
    ec: Option<owfs_meta::fs::Layout>,
    /// Shard size for --ec (multiple of 4K, up to 1M). Default: the
    /// cluster's chunk size. 16+2 with 16K keeps 256 KiB stripes.
    #[arg(long, value_parser = parse_size, requires = "ec")]
    chunk_size: Option<u64>,
}

impl EcArgs {
    fn options(&self, layout: owfs_volume::volume::VolumeLayout, encrypt: bool) -> owfs_volume::volume::VolumeOptions {
        let ec = self.ec.map(|mut l| {
            if let Some(cs) = self.chunk_size {
                l.chunk_size = cs.min(u32::MAX as u64) as u32;
            }
            l
        });
        owfs_volume::volume::VolumeOptions { layout, ec, encrypt }
    }
}

/// Data reduction of segment volumes (docs/design-reduce.md).
#[derive(clap::Args, Debug, Default)]
struct ReduceArgs {
    /// Compression: none, lz4, zstd or zstd:LEVEL (1-19, default 3).
    #[arg(long, value_parser = parse_compress)]
    compress: Option<owfs_meta::fs::Compress>,
    /// 4 KiB blocks per compression unit, 1-16 (default 8). Bigger
    /// compresses better; smaller reads less on random 4 KiB reads.
    #[arg(long)]
    unit: Option<u8>,
    /// Store all-zero blocks as holes.
    #[arg(long)]
    zeros: bool,
    /// Store identical 4 KiB blocks once (within the volume).
    #[arg(long)]
    dedup: bool,
}

impl ReduceArgs {
    fn given(&self) -> bool {
        self.compress.is_some() || self.unit.is_some() || self.zeros || self.dedup
    }
    fn to_reduce(&self) -> owfs_meta::fs::Reduce {
        let d = owfs_meta::fs::Reduce::default();
        owfs_meta::fs::Reduce { compress: self.compress.unwrap_or(d.compress), unit: self.unit.unwrap_or(d.unit), zeros: self.zeros, dedup: self.dedup }
    }
}

fn parse_compress(s: &str) -> Result<owfs_meta::fs::Compress, String> {
    use owfs_meta::fs::Compress;
    match s {
        "none" | "off" => Ok(Compress::None),
        "lz4" => Ok(Compress::Lz4),
        "zstd" => Ok(Compress::Zstd { level: 3 }),
        _ => match s.strip_prefix("zstd:").map(str::parse::<i32>) {
            Some(Ok(level)) if (1..=19).contains(&level) => Ok(Compress::Zstd { level }),
            _ => Err(format!("{s:?}: expected none, lz4, zstd or zstd:1..19")),
        },
    }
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

/// A quota limit: a size, or "none" (unlimited).
#[derive(Debug, Clone, Copy)]
struct Limit(Option<u64>);

fn parse_limit(s: &str) -> Result<Limit, String> {
    if matches!(s, "none" | "unlimited") {
        Ok(Limit(None))
    } else {
        parse_size(s).map(|n| Limit(Some(n)))
    }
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
    match cli.cmd {
        Cmd::Tier(cmd) => return tiercmd::tier(cmd, &meta, &cli.meta, cli.json).await,
        Cmd::Backup { to, cmd } => return tiercmd::backup(cmd, &to, &meta, &cli.meta, cli.json).await,
        _ => {}
    }
    if let Cmd::Node(cmd) = &cli.cmd {
        use owfs_meta::fs::NodeState;
        match cmd {
            NodeCmd::List { drives } => {
                let nodes = meta.config().await?.nodes;
                if cli.json {
                    println!("{}", serde_json::to_string(&nodes).unwrap());
                } else {
                    for n in nodes {
                        let d = if n.domain.is_empty() { "-" } else { n.domain.as_str() };
                        let flags = [(n.eject.is_some(), ",ejecting"), (n.draining && n.eject.is_none(), ",draining"), (n.hold, ",hold")];
                        let extra: String = flags.iter().filter(|(on, _)| *on).map(|(_, s)| *s).collect();
                        let state = format!("{:?}{extra}", n.state).to_lowercase();
                        println!("{:>4}  {:<18}  {:<16} {}", n.id, state, d, n.url);
                        if *drives {
                            let dr = n.drive.clone().unwrap_or_default();
                            let o = |v: &Option<String>| v.clone().unwrap_or_else(|| "-".into());
                            println!("      drive {} serial {} slot {}", o(&dr.model), o(&dr.serial), o(&dr.slot));
                            if let Some(e) = &n.eject {
                                println!("      eject: {}", e.reason);
                            }
                        }
                    }
                }
            }
            NodeCmd::Eject { id, reason } => meta.eject_node(*id, Some(reason.clone())).await.map_err(|e| match e {
                owfs_client::ClientError::Fs(owfs_meta::fs::FsError::Busy) => VolumeError::Invalid(format!(
                    "not ejecting node {id}: too few other nodes would be left to hold a full stripe"
                )),
                e => e.into(),
            })?,
            NodeCmd::Uneject { id } => meta.eject_node(*id, None).await?,
            NodeCmd::Hold { id } => meta.set_node_hold(*id, true).await?,
            NodeCmd::Unhold { id } => meta.set_node_hold(*id, false).await?,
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
            MetaCmd::Rebalance { window, max_rounds, tolerance, min_writes, dry_run } => {
                let (plan, writes) = meta.rebalance_plan(std::time::Duration::from_secs(*window), *max_rounds, *tolerance).await?;
                let plan = if writes < *min_writes { vec![] } else { plan };
                let mut ids = Vec::new();
                if !dry_run {
                    for p in &plan {
                        ids.extend(meta.move_buckets(p.fs, p.buckets.clone(), p.to).await?);
                    }
                    while meta.routing().await?.moves.iter().any(|m| ids.contains(&m.id)) {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                }
                if cli.json {
                    println!("{}", serde_json::json!({"writes": writes, "plan": plan, "moves": ids, "dry_run": dry_run}));
                } else if writes < *min_writes {
                    println!("{writes} writes in {window} s: too few to judge (--min-writes {min_writes}); nothing moved");
                } else if plan.is_empty() {
                    println!("{writes} writes in {window} s: balanced, nothing to move");
                } else {
                    println!("{writes} writes in {window} s:");
                    for p in &plan {
                        println!("  fs {} buckets {}: group {} -> {} ({} writes)", p.fs, p.buckets.describe(), p.from, p.to, p.load);
                    }
                    println!("{}", if *dry_run { "dry run: nothing moved" } else { "moved" });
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
            for r in &lost.file_runs {
                println!(
                    "{} blocks {}..{}: lost (file log #{} segment {}/{}); left as is: rewrite or delete the file, or restore it from a backup",
                    r.path,
                    r.blk,
                    r.blk + r.len as u64,
                    r.log,
                    r.epoch,
                    r.seg
                );
            }
        }
        return Ok(());
    }
    if let Cmd::Fsck(FsckCmd::Online) = &cli.cmd {
        let r = nodeadmin::online_check(&meta).await?;
        if cli.json {
            println!("{}", serde_json::to_string(&r).unwrap());
        } else {
            println!("nodes scanned: {:?}{}", r.scanned, if r.unreachable.is_empty() { String::new() } else { format!(", UNREACHABLE: {:?} (counted as missing)", r.unreachable) });
            println!("stripes:     {:>10} total, {:>8} degraded, {:>6} unreadable", r.stripes, r.stripes_degraded, r.stripes_unreadable);
            println!("segments:    {:>10} total, {:>8} degraded, {:>6} unreadable", r.segments, r.segments_degraded, r.segments_unreadable);
            println!("wal records: {:>10} total, {:>8} degraded, {:>6} unreadable", r.wal_records, r.wal_records_degraded, r.wal_records_unreadable);
            for e in &r.examples {
                println!("UNREADABLE {e}");
            }
        }
        if r.unreadable() > 0 {
            std::process::exit(2);
        }
        return Ok(());
    }
    if let Cmd::Drive(cmd) = &cli.cmd {
        match cmd {
            DriveCmd::Info { target } => {
                let (_, url) = nodeadmin::find_node(&meta, target).await.map_err(VolumeError::Invalid)?;
                let (info, health) = nodeadmin::drive_info(&url).await.map_err(VolumeError::Invalid)?;
                println!("{}", serde_json::to_string_pretty(&serde_json::json!({ "drive": info, "health": health })).unwrap());
            }
            DriveCmd::Locate { target, state } => {
                let (id, url) = nodeadmin::find_node(&meta, target).await.map_err(VolumeError::Invalid)?;
                nodeadmin::locate(&url, state == "on").await.map_err(|e| VolumeError::Invalid(format!("node {id}: {e}")))?;
                if !cli.json {
                    println!("node {id}: locate LED {state}");
                }
            }
        }
        return Ok(());
    }
    if let Cmd::Cluster(ClusterCmd::EjectPolicy { faulty, slow }) = &cli.cmd {
        let mut p = meta.eject_policy().await?;
        if faulty.is_some() || slow.is_some() {
            if let Some(f) = faulty {
                p.faulty = f == "on";
            }
            if let Some(s) = slow {
                p.slow = s == "on";
            }
            p = meta.set_eject_policy(p).await?;
        }
        if cli.json {
            println!("{}", serde_json::to_string(&p).unwrap());
        } else {
            let o = |b: bool| if b { "on" } else { "off" };
            println!("auto-eject: faulty {}, slow {} (owfs-manager acts only with --auto-eject)", o(p.faulty), o(p.slow));
        }
        return Ok(());
    }
    if let Cmd::Cluster(cmd) = &cli.cmd {
        let info = match cmd {
            ClusterCmd::EjectPolicy { .. } => unreachable!(),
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
        use owfs_meta::fs::NodeState;
        let cfg = meta.config().await?;
        let ex = owfs_client::health::exposure(&meta).await?;
        let up = cfg.nodes.iter().filter(|n| n.state == NodeState::Up).count();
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
                serde_json::json!({"stripes": ex.stripes, "epochs": ex.epochs, "degraded": ex.degraded, "nodes_up": up,
                    "nodes": cfg.nodes.len(), "domains": ex.domains, "domain_exposed": ex.domain_exposed,
                    "too_few_domains": ex.too_few_domains, "too_wide": ex.too_wide, "transport": t})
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
            println!(
                "{} stripes, {} segment epochs; {} degraded; {up}/{} nodes up",
                ex.stripes,
                ex.epochs,
                ex.degraded,
                cfg.nodes.len()
            );
            match ex.domain_exposed {
                0 => println!("{} failure domains; everything survives losing any one domain", ex.domains),
                n => println!(
                    "{} failure domains; {n} stripes/epochs would become unreadable if one domain failed{}",
                    ex.domains,
                    if ex.too_wide.is_empty() {
                        " (the manager is spreading them)".to_string()
                    } else {
                        format!(" (too few domains: {})", ex.too_wide.join(", "))
                    }
                ),
            }
        }
        return Ok(());
    }
    if matches!(cli.cmd, Cmd::Filesystem(_) | Cmd::Tenant(_) | Cmd::Token(_) | Cmd::Whoami) {
        return tenancy_cmd(&meta, cli).await;
    }
    let vols = Volumes::connect_fs(&cli.meta, cli.fs.as_deref()).await?;
    let json = |v: &dyn erased::Json| println!("{}", v.to_json());
    match cli.cmd {
        Cmd::Volume(VolCmd::Create { name, size, layout, ec, reduce, encrypt, write_through }) => {
            let layout = match layout {
                Some(l) => l,
                None => vols.default_volume_layout(&name).await?,
            };
            if reduce.given() && layout != owfs_volume::volume::VolumeLayout::Segments {
                return Err(VolumeError::Invalid("--compress/--unit/--zeros/--dedup need --layout segments".into()));
            }
            let mut v = vols.create_opts(&name, size, ec.options(layout, encrypt)).await?;
            if reduce.given() {
                if let Err(e) = vols.set_reduce(&name, reduce.to_reduce()).await {
                    let _ = vols.delete(&name).await;
                    return Err(e);
                }
                v.reduce = Some(reduce.to_reduce());
            }
            if write_through {
                if let Err(e) = vols.set_write_through(&name, true).await {
                    let _ = vols.delete(&name).await;
                    return Err(e);
                }
                v.write_through = true;
            }
            if cli.json {
                json(&v)
            } else {
                println!("created {} ({}, {}{})", v.name, human(v.size), ec_text(&v), if encrypt { ", encrypted" } else { "" })
            }
        }
        Cmd::Volume(VolCmd::WriteThrough { name, mode }) => {
            vols.set_write_through(&name, mode == "on").await?;
            if !cli.json {
                println!("{name}: write-through {mode} (takes effect when next attached)");
            }
        }
        Cmd::Volume(VolCmd::Reduce { name, reduce }) => {
            vols.set_reduce(&name, reduce.to_reduce()).await?;
            if !cli.json {
                println!("{name}: data reduction {:?} (for new writes)", reduce.to_reduce());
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
                    println!("{:<40} {:>12}  {}", v.name, human(v.size), ec_text(&v));
                }
            }
        }
        Cmd::Volume(VolCmd::Info { name }) => {
            let v = vols.info(&name).await?;
            if cli.json {
                json(&v)
            } else {
                println!("{}  {} ({} bytes)  {}", v.name, human(v.size), v.size, ec_text(&v));
                if !v.key_gens.is_empty() {
                    println!("  encrypted: key generations {:?}", v.key_gens);
                }
                if v.write_through {
                    println!("  write-through: every write durable before it's acknowledged");
                }
                if let Some(r) = v.reduce {
                    println!("  reduction: compress {:?}, unit {} blocks, zeros {}, dedup {}", r.compress, r.unit, r.zeros, r.dedup);
                }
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
        Cmd::Volume(VolCmd::Import { name, size, layout, ec }) => {
            let layout = match layout {
                Some(l) => l,
                None => vols.default_volume_layout(&name).await?,
            };
            import(&vols, &name, size, ec.options(layout, false)).await?
        }
        Cmd::Node(_) | Cmd::Health | Cmd::Cluster(_) | Cmd::Fsck(_) | Cmd::Drive(_) | Cmd::Filesystem(_) | Cmd::Tenant(_) | Cmd::Token(_) | Cmd::Whoami
        | Cmd::Tls(_) | Cmd::Kms(_) | Cmd::Tier(_) | Cmd::Backup { .. } | Cmd::Events { .. } | Cmd::Meta(_) => {
            unreachable!()
        }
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

fn opt(v: Option<u64>) -> String {
    v.map_or("-".into(), human)
}

fn count(v: Option<u64>) -> String {
    v.map_or("-".into(), |n| n.to_string())
}

/// `--max-bytes`/`--max-inodes` onto an existing quota.
fn quota(base: owfs_meta::tenancy::Quota, bytes: Option<Limit>, inodes: Option<Limit>) -> owfs_meta::tenancy::Quota {
    owfs_meta::tenancy::Quota { bytes: bytes.map_or(base.bytes, |l| l.0), inodes: inodes.map_or(base.inodes, |l| l.0) }
}

/// `--ec D+P [--chunk-size N]` -> a layout (chunk size defaults to the cluster's).
async fn ec_layout(meta: &MetaClient, ec: &str, chunk: Option<u64>) -> Result<owfs_meta::fs::Layout, VolumeError> {
    let bad = || VolumeError::Invalid(format!("bad --ec {ec:?} (want DATA+PARITY, e.g. 4+2)"));
    let (d, p) = ec.split_once('+').ok_or_else(bad)?;
    let (data, parity) = (d.parse().map_err(|_| bad())?, p.parse().map_err(|_| bad())?);
    let chunk_size = match chunk {
        Some(c) => u32::try_from(c).map_err(|_| VolumeError::Invalid("chunk size too large".into()))?,
        None => meta.config().await?.layout.chunk_size,
    };
    Ok(owfs_meta::fs::Layout { data, parity, chunk_size })
}

async fn tenant_id(meta: &MetaClient, name: &str) -> Result<u32, VolumeError> {
    meta.tenants()
        .await?
        .into_iter()
        .find(|t| t.tenant.name == name)
        .map(|t| t.tenant.id)
        .ok_or_else(|| VolumeError::NotFound(format!("tenant {name}")))
}

async fn fs_id(meta: &MetaClient, spec: &str) -> Result<u32, VolumeError> {
    match meta.filesystem_by_name(spec).await {
        Ok(f) => Ok(f.fs.id),
        Err(owfs_client::ClientError::Fs(owfs_meta::fs::FsError::NotFound)) => Err(VolumeError::NoFilesystem(spec.into())),
        Err(e) => Err(e.into()),
    }
}

fn keys_text(c: &Option<owfs_meta::tenancy::FsCrypt>) -> String {
    match c {
        None => "not encrypted".into(),
        Some(c) => {
            let gens: Vec<String> = c
                .keys
                .iter()
                .map(|k| format!("gen {} ({}:{}{})", k.gen, k.provider, k.kek, if k.retired { ", retired" } else { "" }))
                .collect();
            format!("encrypted{}: {}", if c.encrypt_new { ", new volumes encrypted (files not yet)" } else { "" }, gens.join(", "))
        }
    }
}

fn layout_text(l: Option<owfs_meta::fs::Layout>) -> String {
    l.map_or("cluster default".into(), |l| format!("{}+{} {}", l.data, l.parity, human(l.chunk_size as u64)))
}

/// `owfsctl fs|tenant|token|whoami`.
async fn tenancy_cmd(meta: &MetaClient, cli: Cli) -> Result<(), VolumeError> {
    use owfs_meta::access::{CredCreateReq, FsCreateReq, FsUpdateReq, TenantCreateReq, TenantUpdateReq};
    use owfs_meta::tenancy::Quota;
    let json = |v: &dyn erased::Json| println!("{}", v.to_json());
    match cli.cmd {
        Cmd::Whoami => {
            let p = meta.whoami().await?;
            if cli.json {
                json(&p)
            } else {
                match p {
                    owfs_auth::Principal::Cluster => println!("cluster admin (cluster token)"),
                    owfs_auth::Principal::Tenant { tenant, cred, role } => {
                        let t = meta.tenant(tenant).await?;
                        println!("tenant {} (id {tenant}), token {cred}, role {}", t.tenant.name, format!("{role:?}").to_lowercase())
                    }
                }
            }
        }
        Cmd::Filesystem(FsCmd::Create { name, tenant, ec, chunk_size, volume_layout, max_bytes, max_inodes, encrypt }) => {
            let kms = if encrypt { Some(owfs_client::crypt::kms()?) } else { None }; // fail before creating anything
            let tenant = match tenant {
                Some(t) => Some(tenant_id(meta, &t).await?),
                None => None,
            };
            let layout = match ec {
                Some(e) => Some(ec_layout(meta, &e, chunk_size).await?),
                None => None,
            };
            let req = FsCreateReq { tenant, name, layout, volume_layout, quota: quota(Quota::default(), max_bytes, max_inodes) };
            let mut f = meta.fs_create(&req).await.map_err(|e| fs_err(&req.name, e))?;
            if let Some(kms) = kms {
                f = owfs_volume::fskeys::enable(meta, kms, f.fs.id).await.map_err(|e| fs_err(&req.name, e))?;
            }
            let enc = if f.fs.crypt.is_some() { ", encrypted" } else { "" };
            if cli.json { json(&f) } else { println!("created filesystem {}/{} (id {}{enc})", f.tenant_name, f.fs.name, f.fs.id) }
        }
        Cmd::Filesystem(FsCmd::Rekey { name, kek, new_gen, retire }) => {
            let id = fs_id(meta, &name).await?;
            let f = match (kek, new_gen, retire) {
                (true, false, None) => owfs_volume::fskeys::rewrap(meta, owfs_client::crypt::kms()?, id).await,
                (false, true, None) => owfs_volume::fskeys::new_generation(meta, owfs_client::crypt::kms()?, id).await,
                (false, false, Some(g)) => owfs_volume::fskeys::retire(meta, id, g).await,
                (false, false, None) => owfs_volume::fskeys::enable(meta, owfs_client::crypt::kms()?, id).await,
                _ => return Err(VolumeError::Invalid("give one of --kek, --new-gen, --retire".into())),
            }
            .map_err(|e| fs_err(&name, e))?;
            if cli.json {
                json(&f)
            } else {
                println!("filesystem {}/{}: {}", f.tenant_name, f.fs.name, keys_text(&f.fs.crypt));
            }
        }
        Cmd::Filesystem(FsCmd::List) => {
            let list = meta.filesystems().await?;
            if cli.json {
                json(&list)
            } else {
                println!("{:>5}  {:<20} {:<16} {:>10} {:>10} {:>10} {:>10}  layout", "id", "name", "tenant", "used", "quota", "inodes", "max");
                for f in list {
                    println!(
                        "{:>5}  {:<20} {:<16} {:>10} {:>10} {:>10} {:>10}  {} / {}",
                        f.fs.id,
                        f.fs.name,
                        f.tenant_name,
                        human(f.usage.bytes),
                        opt(f.fs.quota.bytes),
                        f.usage.inodes,
                        count(f.fs.quota.inodes),
                        layout_text(f.fs.layout),
                        format!("{:?}", f.fs.volume_layout).to_lowercase()
                    );
                }
            }
        }
        Cmd::Filesystem(FsCmd::Info { name }) => {
            let f = meta.filesystem(fs_id(meta, &name).await?).await?;
            if cli.json {
                json(&f)
            } else {
                println!("filesystem {}/{} (id {}), root inode {}", f.tenant_name, f.fs.name, f.fs.id, f.root);
                println!("  layout {}, new volumes: {}", layout_text(f.fs.layout), format!("{:?}", f.fs.volume_layout).to_lowercase());
                println!("  {} in {} inodes; quota {} / {} inodes", human(f.usage.bytes), f.usage.inodes, opt(f.fs.quota.bytes), count(f.fs.quota.inodes));
                println!("  {}", keys_text(&f.fs.crypt));
            }
        }
        Cmd::Filesystem(FsCmd::Usage { name }) => {
            let u = meta.fs_usage(fs_id(meta, &name).await?).await?;
            if cli.json {
                json(&u)
            } else {
                println!("filesystem: {} of {}, {} of {} inodes", human(u.usage.bytes), opt(u.quota.bytes), u.usage.inodes, count(u.quota.inodes));
                println!(
                    "tenant:     {} of {}, {} of {} inodes",
                    human(u.tenant_usage.bytes),
                    opt(u.tenant_quota.bytes),
                    u.tenant_usage.inodes,
                    count(u.tenant_quota.inodes)
                );
                println!("stripe data referenced (before EC, incl. snapshots): {}", human(u.stripe_bytes));
            }
        }
        Cmd::Filesystem(FsCmd::Set { name, rename, ec, chunk_size, volume_layout, max_bytes, max_inodes }) => {
            let id = fs_id(meta, &name).await?;
            let cur = meta.filesystem(id).await?;
            let (layout, clear_layout) = match ec.as_deref() {
                Some("default") => (None, true),
                Some(e) => (Some(ec_layout(meta, e, chunk_size).await?), false),
                None => (None, false),
            };
            let quota = (max_bytes.is_some() || max_inodes.is_some()).then(|| quota(cur.fs.quota, max_bytes, max_inodes));
            let req = FsUpdateReq { name: rename, layout, clear_layout, volume_layout, quota };
            let f = meta.fs_update(id, &req).await.map_err(|e| fs_err(&name, e))?;
            if cli.json { json(&f) } else { println!("updated filesystem {}/{}", f.tenant_name, f.fs.name) }
        }
        Cmd::Filesystem(FsCmd::Delete { name }) => {
            let id = fs_id(meta, &name).await?;
            meta.fs_delete(id).await.map_err(|e| match e {
                owfs_client::ClientError::Fs(owfs_meta::fs::FsError::NotEmpty) => {
                    VolumeError::Invalid(format!("filesystem {name} isn't empty (delete its volumes and files first)"))
                }
                e => fs_err(&name, e),
            })?;
            if !cli.json {
                println!("deleted filesystem {name}");
            }
        }
        Cmd::Tenant(TenantCmd::Create { name, max_bytes, max_inodes }) => {
            let t = meta
                .tenant_create(&TenantCreateReq { name: name.clone(), quota: quota(Quota::default(), max_bytes, max_inodes) })
                .await
                .map_err(|e| fs_err(&name, e))?;
            if cli.json { json(&t) } else { println!("created tenant {} (id {})", t.tenant.name, t.tenant.id) }
        }
        Cmd::Tenant(TenantCmd::List) => {
            let list = meta.tenants().await?;
            if cli.json {
                json(&list)
            } else {
                println!("{:>5}  {:<20} {:>4} {:>10} {:>10} {:>10} {:>10}", "id", "name", "fs", "used", "quota", "inodes", "max");
                for t in list {
                    println!(
                        "{:>5}  {:<20} {:>4} {:>10} {:>10} {:>10} {:>10}",
                        t.tenant.id,
                        t.tenant.name,
                        t.filesystems,
                        human(t.usage.bytes),
                        opt(t.tenant.quota.bytes),
                        t.usage.inodes,
                        count(t.tenant.quota.inodes)
                    );
                }
            }
        }
        Cmd::Tenant(TenantCmd::Info { name }) => {
            let t = meta.tenant(tenant_id(meta, &name).await?).await?;
            if cli.json {
                json(&t)
            } else {
                println!("tenant {} (id {}): {} filesystems", t.tenant.name, t.tenant.id, t.filesystems);
                println!("  {} in {} inodes; quota {} / {} inodes", human(t.usage.bytes), t.usage.inodes, opt(t.tenant.quota.bytes), count(t.tenant.quota.inodes));
            }
        }
        Cmd::Tenant(TenantCmd::Set { name, rename, max_bytes, max_inodes }) => {
            let id = tenant_id(meta, &name).await?;
            let cur = meta.tenant(id).await?;
            let quota = (max_bytes.is_some() || max_inodes.is_some()).then(|| quota(cur.tenant.quota, max_bytes, max_inodes));
            let t = meta.tenant_update(id, &TenantUpdateReq { name: rename, quota }).await.map_err(|e| fs_err(&name, e))?;
            if cli.json { json(&t) } else { println!("updated tenant {}", t.tenant.name) }
        }
        Cmd::Tenant(TenantCmd::Delete { name }) => {
            let id = tenant_id(meta, &name).await?;
            meta.tenant_delete(id).await.map_err(|e| match e {
                owfs_client::ClientError::Fs(owfs_meta::fs::FsError::NotEmpty) => {
                    VolumeError::Invalid(format!("tenant {name} still has filesystems"))
                }
                e => fs_err(&name, e),
            })?;
            if !cli.json {
                println!("deleted tenant {name}");
            }
        }
        Cmd::Token(TokenCmd::Create { name, role, tenant }) => {
            let tenant = match tenant {
                Some(t) => Some(tenant_id(meta, &t).await?),
                None => None,
            };
            let c = meta.cred_create(&CredCreateReq { tenant, name: name.clone(), role }).await.map_err(|e| fs_err(&name, e))?;
            if cli.json {
                json(&c)
            } else {
                eprintln!("token {} (id {}, tenant {}): shown once, store it now", c.cred.name, c.cred.id, c.cred.tenant);
                println!("{}", c.token);
            }
        }
        Cmd::Token(TokenCmd::List) => {
            let list = meta.credentials().await?;
            if cli.json {
                json(&list)
            } else {
                println!("{:>5}  {:<20} {:>6}  role", "id", "name", "tenant");
                for c in list {
                    println!("{:>5}  {:<20} {:>6}  {}", c.id, c.name, c.tenant, format!("{:?}", c.role).to_lowercase());
                }
            }
        }
        Cmd::Token(TokenCmd::Revoke { id }) => {
            meta.cred_delete(id).await.map_err(|e| fs_err(&format!("token {id}"), e))?;
            if !cli.json {
                println!("revoked token {id}");
            }
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Readable errors for tenancy commands.
fn fs_err(what: &str, e: owfs_client::ClientError) -> VolumeError {
    use owfs_meta::fs::FsError;
    match e {
        owfs_client::ClientError::Fs(FsError::NotFound) => VolumeError::NotFound(what.into()),
        owfs_client::ClientError::Fs(FsError::Exists) => VolumeError::Exists(what.into()),
        owfs_client::ClientError::Fs(FsError::Invalid) => {
            VolumeError::Invalid(format!("{what}: invalid (names: lowercase letters, digits, '.', '_', '-'; at most 63)"))
        }
        owfs_client::ClientError::Fs(FsError::Access) => VolumeError::Invalid(format!("{what}: permission denied for this token")),
        owfs_client::ClientError::Fs(FsError::NotSupported) => VolumeError::Invalid(
            "filesystems and tenants need a newer cluster feature level: upgrade every metadata server, then `owfsctl cluster upgrade`".into(),
        ),
        e => e.into(),
    }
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

/// "stripes, 16+2, 64 KiB chunks"
fn ec_text(v: &owfs_volume::volume::VolumeInfo) -> String {
    let kind = match v.layout {
        owfs_volume::volume::VolumeLayout::Stripes => "stripes",
        owfs_volume::volume::VolumeLayout::Segments => "segments",
    };
    match (&v.ec, v.chunk_size) {
        (Some(ec), Some(cs)) => format!("{kind}, {ec}, {} chunks", human(cs as u64)),
        _ => kind.to_string(),
    }
}

async fn import(vols: &Volumes, name: &str, size: Option<u64>, opts: owfs_volume::volume::VolumeOptions) -> Result<(), VolumeError> {
    use tokio::io::AsyncReadExt;
    if vols.info(name).await.is_err() {
        let size = size.ok_or_else(|| VolumeError::Invalid(format!("{name} doesn't exist: give --size to create it")))?;
        vols.create_opts(name, size, opts).await?;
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
