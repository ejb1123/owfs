//! owfs client: turns file bytes into erasure-coded stripes spread across
//! chunk servers, and back.
//!
//! Write path, per stripe:
//!   bytes -> encode (N data + P parity shards) -> place (rendezvous) ->
//!   PUT every shard in parallel -> succeed if the write quorum acked.
//!
//! Read path, per stripe:
//!   GET all N+P shards in parallel -> stop as soon as any N valid shards
//!   arrive -> decode.
//!
//! Stripes are copy-on-write: every write stores a new version and the
//! metadata service's stripe map says which version is current. A stripe
//! missing from the map is a hole and reads as zeros (sparse files).
//!
//! `meta::MetaClient` talks to the metadata service.

pub mod cache;
pub mod crypt;
pub mod flog;
mod degraded;
pub mod health;
pub mod layouts;
pub mod load;
pub mod meta;
pub mod obs;
pub mod pace;
pub mod reduce;
pub mod seglog;
pub mod tier;

pub use layouts::FileClients;

use futures::stream::{FuturesUnordered, StreamExt};
use owfs_core::layout::StripeLayout;
use owfs_core::placement::{rank_nodes, rank_weighted, spread_domains, PlacementError};
use owfs_core::{ChunkId, NodeId, StripeId};
use owfs_ec::{decode_stripe, encode_stripe, encode_stripe_with, reconstruct_all, EcError};
use owfs_meta::fs::{FreedStripe, NodeInfo, NodeState, StripeLoc, StripeWrite, NO_NODE};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error(transparent)]
    Placement(#[from] PlacementError),
    #[error(transparent)]
    Ec(#[from] EcError),
    #[error("invalid write quorum: {0}")]
    BadQuorum(String),
    #[error("stripe {stripe}: only {acked} of {needed} required shards were written")]
    WriteQuorum { stripe: u64, acked: usize, needed: usize },
    #[error("stripe {stripe}: only {got} of {needed} shards readable; data unavailable")]
    Unreadable { stripe: u64, got: usize, needed: usize },
    #[error("http client: {0}")]
    Http(#[from] reqwest::Error),
    #[error("metadata: {0}")]
    Fs(#[from] owfs_meta::fs::FsError),
    #[error("metadata service: {0}")]
    Meta(String),
    #[error("range {off}+{len} is outside a volume of {size} bytes")]
    OutOfRange { off: u64, len: u64, size: u64 },
    #[error("snapshot {0:?} is read-only")]
    ReadOnly(String),
    #[error("{0}: written by a newer owfs; upgrade this client")]
    TooNew(String),
    #[error("encryption: {0}")]
    Crypt(String),
    /// A passive reader's view is older than it may serve (its refreshes
    /// keep failing): `owfs_volume::session::READER_STALE_MAX`.
    #[error("reader view is {age_ms} ms old (refreshes failing)")]
    Stale { age_ms: u64 },
}

/// How many shards of a stripe must be durably stored before a write is
/// acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteQuorum {
    /// Every shard (N+P). Writes stall or fail if any target node is down,
    /// but an acked stripe always has full protection. This is the default,
    /// and matches WEKA's rule of only acking fully protected data.
    All,
    /// N + k shards, for 1 <= k <= P. Writes keep working with up to P-k nodes
    /// down, but an acked stripe may start out degraded (it survives only k
    /// more failures until rebuild repairs it).
    DataPlus(u8),
}

impl WriteQuorum {
    fn required(&self, l: &StripeLayout) -> usize {
        match *self {
            WriteQuorum::All => l.width(),
            WriteQuorum::DataPlus(k) => l.data_shards() + k as usize,
        }
    }

    fn validate(&self, l: &StripeLayout) -> Result<(), ClientError> {
        if let WriteQuorum::DataPlus(k) = *self {
            // k = 0 would ack a stripe with zero redundancy, so a single later
            // failure loses data. Refuse it.
            if k == 0 || k as usize > l.parity_shards() {
                return Err(ClientError::BadQuorum(format!(
                    "DataPlus({k}) needs 1..={} for a {}+{} layout",
                    l.parity_shards(),
                    l.data_shards(),
                    l.parity_shards()
                )));
            }
        }
        Ok(())
    }
}

/// A chunk server the client can talk to.
#[derive(Debug, Clone)]
pub struct Node {
    pub id: NodeId,
    /// Base URL, e.g. `http://10.0.0.5:7100`.
    pub url: String,
}

/// Known chunk servers and their states. Shared by clones of a `Client` and
/// refreshed from the metadata service as membership changes.
#[derive(Default)]
struct NodeTable {
    urls: HashMap<u32, String>,
    state: HashMap<u32, NodeState>,
    /// Failure domain per node (absent/empty = its own).
    domain: HashMap<u32, String>,
    /// Nodes being drained: readable, but never chosen for new data.
    draining: std::collections::HashSet<u32>,
}

impl NodeTable {
    fn domain_key(&self, id: u32) -> String {
        owfs_meta::fs::domain_key(id, self.domain.get(&id).map_or("", |d| d.as_str()))
    }
}

#[derive(Clone)]
pub struct Client {
    nodes: Arc<RwLock<NodeTable>>,
    /// Binary data-protocol connection pools, per node (keyed with its URL
    /// so a node that moves gets a fresh pool).
    wire: Arc<RwLock<HashMap<u32, (String, Arc<owfs_wire::WireClient>)>>>,
    /// Free space and write load per node, for placement (load.rs).
    load: Arc<load::LoadTable>,
    layout: StripeLayout,
    quorum: WriteQuorum,
    http: reqwest::Client,
    /// Shard bytes received from chunk servers (reads), for metrics/tests.
    shard_bytes: Arc<std::sync::atomic::AtomicU64>,
    /// Shards that failed their recorded CRC (W1).
    mismatches: Arc<std::sync::atomic::AtomicU64>,
    /// Reads tiered data back from object storage (installed by the first
    /// volume opened with this client; shared by its clones).
    tier: Arc<RwLock<Option<Arc<tier::TierReader>>>>,
    /// Keys of the encrypted volumes this client has open, by file inode
    /// (docs/design-security.md). Shared by clones of the client.
    ciphers: Arc<RwLock<HashMap<u64, Arc<owfs_crypt::VolumeCipher>>>>,
    /// Data-path handshake token, if not the cluster token (a tenant's
    /// refreshed capability; see `MetaClient::capability_source`).
    wire_token: Arc<RwLock<Option<owfs_wire::TokenSource>>>,
    /// Nodes whose stripe shard puts straggled recently, and since when:
    /// placed last for `SLOW_AVOID` (see `write_stripe_once`).
    slow: Arc<std::sync::Mutex<HashMap<u32, std::time::Instant>>>,
}

/// Least time a stripe write waits for its remaining shards once k + 1 are
/// durable (see `straggler_grace`).
const GRACE_FLOOR: Duration = Duration::from_millis(5);
/// A shard put still out this long after its stripe write started marks
/// its node slow.
pub(crate) const STRAGGLER_SUSPECT: Duration = Duration::from_millis(500);
/// How long a slow node is placed after every other Up node.
const SLOW_AVOID: Duration = Duration::from_secs(30);

/// How long a stripe write waits for the rest of its shards after k + 1
/// landed `to_quorum` after the start: twice that, at least `GRACE_FLOOR`
/// (as seglog's segment writes do). A busy node usually finishes within it;
/// a silent one no longer holds the write for the whole put timeout.
pub(crate) fn straggler_grace(to_quorum: Duration) -> Duration {
    (to_quorum * 2).max(GRACE_FLOOR)
}

/// A shard put that owns everything it needs, so a straggler can outlive
/// the write that started it.
pub(crate) async fn put_owned(w: Option<Arc<owfs_wire::WireClient>>, load: Arc<load::LoadTable>, node: u32, c: ChunkId, data: Vec<u8>) -> bool {
    let Some(w) = w else { return false };
    let _busy = load.start_write(node);
    matches!(w.put(&c, data).await, Ok(owfs_wire::Status::Ok))
}

impl Client {
    /// Total shard bytes this client (and its clones) has read.
    pub fn shard_bytes_read(&self) -> u64 {
        self.shard_bytes.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn count(&self, n: usize) {
        self.shard_bytes.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn new(nodes: Vec<Node>, layout: StripeLayout) -> Result<Self, ClientError> {
        // Short timeouts: a dead node should look like a missing shard
        // quickly, not hang the whole stripe.
        let http = owfs_auth::http_builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(10))
            .build()?;
        let mut t = NodeTable::default();
        for n in nodes {
            t.urls.insert(n.id.0, owfs_auth::url(n.url.trim_end_matches('/')));
            t.state.insert(n.id.0, NodeState::Up);
        }
        Ok(Self {
            nodes: Arc::new(RwLock::new(t)),
            wire: Arc::default(),
            load: Arc::default(),
            layout,
            quorum: WriteQuorum::All,
            http,
            shard_bytes: Arc::default(),
            mismatches: Arc::default(),
            ciphers: Arc::default(),
            wire_token: Arc::default(),
            slow: Arc::default(),
            tier: Arc::default(),
        })
    }

    /// The tier reader, if one is installed.
    pub fn tier(&self) -> Option<Arc<tier::TierReader>> {
        self.tier.read().unwrap().clone()
    }

    /// Install a tier reader (replacing any).
    pub fn set_tier(&self, t: Arc<tier::TierReader>) {
        *self.tier.write().unwrap() = Some(t);
    }

    /// Install a tier reader backed by this metadata service, unless one is
    /// already there.
    pub fn ensure_tier(&self, meta: &meta::MetaClient) {
        let mut t = self.tier.write().unwrap();
        if t.is_none() {
            *t = Some(Arc::new(tier::TierReader::new(meta.clone())));
        }
    }

    // ------------------------------------------------ encryption at rest

    /// Encrypt (and decrypt) the stripes of file `ino` with `c` (None: plain).
    pub fn set_cipher(&self, ino: u64, c: Option<Arc<owfs_crypt::VolumeCipher>>) {
        let mut m = self.ciphers.write().unwrap();
        match c {
            Some(c) => m.insert(ino, c),
            None => m.remove(&ino),
        };
    }

    pub fn cipher(&self, ino: u64) -> Option<Arc<owfs_crypt::VolumeCipher>> {
        self.ciphers.read().unwrap().get(&ino).cloned()
    }

    /// A fresh stripe version for file `ino`: for an encrypted volume its
    /// low byte names the key generation new data is written with.
    pub fn new_version_for(&self, ino: u64) -> u64 {
        match self.cipher(ino) {
            Some(c) => owfs_crypt::version_with_gen(new_version(), c.current()),
            None => new_version(),
        }
    }

    /// 4 KiB blocks per data shard.
    fn shard_blocks(&self) -> u32 {
        (self.layout.chunk_size() / owfs_crypt::UNIT) as u32
    }

    /// Decrypt, in place, blocks `first..` of data shard `c` (stored under
    /// its owner inode `c.stripe.inode`) read for file `ino`. No-op for
    /// plain volumes.
    pub fn decrypt_shard(&self, ino: u64, c: &ChunkId, first_block: u32, buf: &mut [u8]) -> Result<(), ClientError> {
        let Some(cipher) = self.cipher(ino) else { return Ok(()) };
        let fam = owfs_crypt::Family { ino: c.stripe.inode, stripe: c.stripe.stripe, version: c.version };
        let block = c.index as u32 * self.shard_blocks() + first_block;
        cipher
            .decrypt_blocks(owfs_crypt::gen_of_version(c.version), fam, block, buf)
            .map_err(|e| ClientError::Crypt(e.to_string()))
    }

    /// Encode a stripe of file `ino`, encrypting its data shards first when
    /// the volume is encrypted (the version carries the key generation).
    fn encode(&self, ino: u64, stripe: u64, version: u64, bytes: &[u8]) -> Result<Vec<Vec<u8>>, ClientError> {
        let Some(cipher) = self.cipher(ino) else { return Ok(encode_stripe(&self.layout, bytes)?) };
        let fam = owfs_crypt::Family { ino, stripe, version };
        let gen = owfs_crypt::gen_of_version(version);
        let per = self.shard_blocks();
        Ok(encode_stripe_with(&self.layout, bytes, |i, shard| cipher.encrypt_blocks(gen, fam, i as u32 * per, shard))?)
    }

    /// Replace the node table (from the metadata service's cluster config).
    pub fn update_nodes(&self, infos: &[NodeInfo]) {
        let mut t = self.nodes.write().unwrap();
        t.urls = infos.iter().map(|n| (n.id, owfs_auth::url(n.url.trim_end_matches('/')))).collect();
        t.state = infos.iter().map(|n| (n.id, n.state)).collect();
        t.domain = infos.iter().map(|n| (n.id, n.domain.clone())).collect();
        t.draining = infos.iter().filter(|n| n.draining).map(|n| n.id).collect();
    }

    /// Is this node being drained (readable, but takes no new data)?
    pub fn is_draining(&self, id: u32) -> bool {
        self.nodes.read().unwrap().draining.contains(&id)
    }

    /// Failure domain key of a node (see `NodeInfo::domain_key`).
    pub fn domain_key(&self, id: u32) -> String {
        self.nodes.read().unwrap().domain_key(id)
    }

    pub fn with_quorum(mut self, q: WriteQuorum) -> Result<Self, ClientError> {
        q.validate(&self.layout)?;
        self.quorum = q;
        Ok(self)
    }

    /// Replace the HTTP client (e.g. custom timeouts or connection pooling).
    /// Use `source` instead of the cluster token for data-path connections
    /// (shared with clones of this client; existing connections are dropped).
    pub fn set_wire_token_source(&self, source: owfs_wire::TokenSource) {
        *self.wire_token.write().unwrap() = Some(source);
        self.wire.write().unwrap().clear();
    }

    pub fn with_http(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    pub fn layout(&self) -> &StripeLayout {
        &self.layout
    }

    /// Placement candidates for a stripe: rendezvous order over nodes that
    /// aren't Out or draining, with Up nodes before Down ones, each group spread over
    /// failure domains (every domain's best node first, then the
    /// second-best...). The first `width` are the preferred placement; the
    /// rest are fallbacks.
    pub fn candidates(&self, sid: StripeId) -> Vec<u32> {
        let t = self.nodes.read().unwrap();
        let ids: Vec<NodeId> =
            t.state.iter().filter(|(id, s)| **s != NodeState::Out && !t.draining.contains(id)).map(|(&id, _)| NodeId(id)).collect();
        // By free space and write load when they differ (load.rs), else
        // plain rendezvous.
        self.maybe_refresh_load();
        let ranked: Vec<u32> = match self.load.weights(&ids) {
            Some(w) => rank_weighted(sid.key(), &ids, |n| w[&n.0]),
            None => rank_nodes(sid.key(), &ids),
        }
        .into_iter()
        .map(|n| n.0)
        .collect();
        let (mut up, down): (Vec<u32>, Vec<u32>) = ranked.into_iter().partition(|id| t.state[id] == NodeState::Up);
        // Nodes that straggled lately go last among the Up ones (still
        // used when needed: never fewer candidates).
        {
            let mut slow = self.slow.lock().unwrap();
            if !slow.is_empty() {
                slow.retain(|_, since| since.elapsed() < SLOW_AVOID);
                let (fast, lagging): (Vec<u32>, Vec<u32>) = up.iter().partition(|n| !slow.contains_key(n));
                up = fast;
                up.extend(lagging);
            }
        }
        let mut out = spread_domains(&up, |n| t.domain_key(n));
        out.extend(spread_domains(&down, |n| t.domain_key(n)));
        out
    }

    // ---------------------------------------------------------- shard ops

    /// The binary-protocol client for a node.
    fn wire(&self, node: u32) -> Option<Arc<owfs_wire::WireClient>> {
        // Every shard request comes through here: shared locks only, no
        // allocation, unless the node is new or moved.
        let url = {
            let t = self.nodes.read().unwrap();
            let url = t.urls.get(&node)?;
            if let Some((u, w)) = self.wire.read().unwrap().get(&node) {
                if u == url {
                    return Some(w.clone());
                }
            }
            url.clone()
        };
        let mut pools = self.wire.write().unwrap();
        match pools.get(&node) {
            Some((u, w)) if *u == url => Some(w.clone()),
            _ => {
                let mut w = owfs_wire::WireClient::from_url(&url, owfs_auth::token());
                if let Some(src) = self.wire_token.read().unwrap().clone() {
                    w = w.with_token_source(src);
                }
                let w = Arc::new(w);
                pools.insert(node, (url, w.clone()));
                Some(w)
            }
        }
    }

    /// The data-path transport to a node (connecting if needed): RDMA when
    /// both sides can, else TCP. None if the node is unknown or unreachable.
    pub async fn shard_transport(&self, node: u32) -> Option<owfs_wire::Transport> {
        self.wire(node)?.transport().await.ok()
    }

    /// `put_shard` as a future that borrows nothing (see `put_owned`).
    pub(crate) fn put_shard_owned(&self, node: u32, c: ChunkId, data: Vec<u8>) -> impl std::future::Future<Output = bool> + Send + 'static {
        put_owned(self.wire(node), self.load.clone(), node, c, data)
    }

    pub async fn put_shard(&self, node: u32, c: &ChunkId, data: Vec<u8>) -> bool {
        // Not via put_shard_status: one more async layer here deepens every
        // write path's future type past the compiler's recursion limit.
        let Some(w) = self.wire(node) else { return false };
        let _busy = self.load.start_write(node);
        matches!(w.put(c, data).await, Ok(owfs_wire::Status::Ok))
    }

    /// `put_shard` with the reason when it fails (an unknown node is an
    /// `io::ErrorKind::NotFound` error).
    pub async fn put_shard_status(&self, node: u32, c: &ChunkId, data: Vec<u8>) -> std::io::Result<owfs_wire::Status> {
        let w = self.wire(node).ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, format!("node {node} unknown")))?;
        let _busy = self.load.start_write(node);
        w.put(c, data).await
    }

    /// A shard's bytes, or None if the node is down, lacks it, or it's corrupt.
    pub async fn get_shard(&self, node: u32, c: &ChunkId) -> Option<Vec<u8>> {
        let w = self.wire(node)?;
        match w.get_sized(c, Some(self.layout.chunk_size())).await {
            Ok(Ok(body)) if body.len() == self.layout.chunk_size() => {
                self.count(body.len());
                Some(body)
            }
            _ => None,
        }
    }

    /// `count` 4 KiB blocks of a shard from block `first`, each verified
    /// end to end against the CRC stored with it. None if unavailable.
    pub async fn get_shard_range(&self, node: u32, c: &ChunkId, first: u32, count: u32) -> Option<owfs_wire::RangeData> {
        match self.wire(node)?.get_range(c, first, count).await {
            Ok(Ok(body)) => {
                self.count(body.len());
                Some(body)
            }
            _ => None,
        }
    }

    /// `get_shard_range` that tells why it failed: `Err(Some(status))` is
    /// the server's answer (`BadRequest`: the range runs past the chunk's
    /// end, e.g. a short segment's trimmed data shard), `Err(None)` means
    /// unknown/unreachable node or a broken connection.
    pub async fn get_shard_range_status(&self, node: u32, c: &ChunkId, first: u32, count: u32) -> Result<owfs_wire::RangeData, Option<owfs_wire::Status>> {
        match self.wire(node).ok_or(None)?.get_range(c, first, count).await {
            Ok(Ok(body)) => {
                self.count(body.len());
                Ok(body)
            }
            Ok(Err(s)) => Err(Some(s)),
            Err(_) => Err(None),
        }
    }

    /// A chunk's bytes regardless of size (write-ahead-log records).
    pub async fn get_raw(&self, node: u32, c: &ChunkId) -> Option<Vec<u8>> {
        match self.wire(node)?.get(c).await {
            Ok(Ok(body)) => Some(body),
            _ => None,
        }
    }

    /// `get_raw` telling "the node answered: not there / corrupt / I/O
    /// error" (inner `Err(status)`) apart from "couldn't ask" (outer `Err`:
    /// unknown node, timeout, connection refused, circuit breaker open).
    pub async fn get_raw_status(&self, node: u32, c: &ChunkId) -> std::io::Result<Result<Vec<u8>, owfs_wire::Status>> {
        let w = self.wire(node).ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, format!("node {node} unknown")))?;
        w.get(c).await
    }

    /// Up nodes in rendezvous order for a key (first is preferred).
    pub fn up_candidates(&self, sid: StripeId) -> Vec<u32> {
        let ranked = self.candidates(sid); // takes the read lock itself
        let t = self.nodes.read().unwrap();
        ranked.into_iter().filter(|n| t.state.get(n) == Some(&NodeState::Up)).collect()
    }

    /// Nodes currently up.
    pub fn up_nodes(&self) -> Vec<u32> {
        let t = self.nodes.read().unwrap();
        let mut v: Vec<u32> = t.state.iter().filter(|(_, s)| **s == NodeState::Up).map(|(n, _)| *n).collect();
        v.sort_unstable();
        v
    }

    /// A chunk server's (bytes used, bytes total) for chunk data, from its
    /// `/usage` endpoint (None if unreachable).
    pub async fn node_usage(&self, node: u32) -> Option<(u64, u64)> {
        let url = self.nodes.read().unwrap().urls.get(&node)?.clone();
        let r = self.http.get(format!("{url}/usage")).timeout(Duration::from_secs(2)).send().await.ok()?;
        #[derive(serde::Deserialize)]
        struct Usage {
            used_bytes: u64,
            total_bytes: u64,
        }
        let u: Usage = r.error_for_status().ok()?.json().await.ok()?;
        Some((u.used_bytes, u.total_bytes))
    }

    pub async fn delete_shard(&self, node: u32, c: &ChunkId) {
        if let Some(w) = self.wire(node) {
            let _ = w.delete(c).await;
        }
    }

    // ------------------------------------------------------- stripe ops

    /// Write all of `data` as fresh stripe versions of `inode`. Returns what
    /// to commit to the metadata service.
    pub async fn write(&self, inode: u64, data: &[u8]) -> Result<Vec<StripeWrite>, ClientError> {
        let mut out = Vec::new();
        for (stripe, chunk) in data.chunks(self.layout.stripe_bytes()).enumerate() {
            let version = self.new_version_for(inode);
            let (nodes, crcs) = self.write_stripe_crc(inode, stripe as u64, version, chunk).await?;
            out.push(StripeWrite { stripe: stripe as u64, version, nodes, crcs });
        }
        Ok(out)
    }

    /// Store one version of one stripe (up to `stripe_bytes()`; shorter is
    /// zero-padded) and return where each shard went (`NO_NODE` if a shard
    /// couldn't be placed, allowed under a relaxed quorum). Nothing
    /// references it until the metadata commit, so a failed write leaves the
    /// current version untouched.
    ///
    /// A shard whose preferred node fails goes to the next candidate, so
    /// writes stay fully protected whenever enough nodes are alive.
    ///
    /// Once k + 1 shards are durable the rest get `straggler_grace`, not the
    /// whole put timeout: a put still out then is recorded at its node and
    /// finishes in the background (if it fails, scrub or repair rebuilds
    /// the shard from the k + 1 or more that landed), and its node is placed
    /// last for `SLOW_AVOID`. Never with fewer than k + 1 durable, nor below
    /// the write quorum counting those stragglers.
    ///
    /// Below the quorum it retries with a backoff for up to
    /// `write_patience()` (default 60 s): a chunk server restarting during a
    /// rolling upgrade stalls writes briefly instead of failing them.
    pub async fn write_stripe(&self, inode: u64, stripe: u64, version: u64, bytes: &[u8]) -> Result<Vec<u32>, ClientError> {
        Ok(self.write_stripe_crc(inode, stripe, version, bytes).await?.0)
    }

    /// `write_stripe`, also returning each shard's CRC32C (by shard index)
    /// for the metadata commit (`StripeWrite::crcs`, W1).
    pub async fn write_stripe_crc(&self, inode: u64, stripe: u64, version: u64, bytes: &[u8]) -> Result<(Vec<u32>, Vec<u32>), ClientError> {
        let deadline = std::time::Instant::now() + write_patience();
        let mut wait = Duration::from_millis(100);
        loop {
            match self.write_stripe_once(inode, stripe, version, bytes).await {
                Err(e @ ClientError::WriteQuorum { .. }) => {
                    if std::time::Instant::now() + wait > deadline {
                        return Err(e);
                    }
                    tracing::warn!(inode, stripe, error = %e, "stripe write below quorum; retrying");
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(Duration::from_secs(2));
                }
                r => return r,
            }
        }
    }

    async fn write_stripe_once(&self, inode: u64, stripe: u64, version: u64, bytes: &[u8]) -> Result<(Vec<u32>, Vec<u32>), ClientError> {
        assert_ne!(version, 0, "version 0 means hole");
        let sid = StripeId { inode, stripe };
        let width = self.layout.width();
        let shards = self.encode(inode, stripe, version, bytes)?;
        // Kept in metadata, apart from the data (verified on whole-shard
        // reads). Hardware CRC32C: a few % of encoding's cost.
        let crcs: Vec<u32> = shards.iter().map(|s| crc32c::crc32c(s)).collect();
        let cands = self.candidates(sid);
        let mut placement = vec![NO_NODE; width];

        // First round, in parallel: shard i -> i-th candidate (each shard
        // moves into its put; a fallback re-encodes, which is rare).
        let start = std::time::Instant::now();
        let mut puts: FuturesUnordered<_> = shards
            .into_iter()
            .enumerate()
            .filter_map(|(i, shard)| cands.get(i).map(|&n| (i, n, shard)))
            .map(|(i, node, shard)| {
                let c = ChunkId { stripe: sid, version, index: i as u8 };
                let put = put_owned(self.wire(node), self.load.clone(), node, c, shard);
                async move { (i, node, put.await) }
            })
            .collect();
        let quorum = (self.layout.data_shards() + 1).min(width);
        // First-round puts not answered yet, as (shard, node).
        let mut out: Vec<(usize, u32)> = (0..width.min(cands.len())).map(|i| (i, cands[i])).collect();
        let mut failed = Vec::new();
        // Once k + 1 shards are durable the rest get a grace period, not the
        // whole put timeout (W4: a silent node held every write 10 s).
        let mut landed = 0;
        let mut deadline: Option<tokio::time::Instant> = None;
        loop {
            let next = match deadline {
                None => puts.next().await,
                Some(d) => match tokio::time::timeout_at(d, puts.next()).await {
                    Ok(n) => n,
                    Err(_) => break,
                },
            };
            let Some((i, node, ok)) = next else { break };
            out.retain(|&(j, _)| j != i);
            if ok {
                placement[i] = node;
                landed += 1;
                if landed == quorum {
                    deadline = Some(tokio::time::Instant::now() + straggler_grace(start.elapsed()));
                }
            } else {
                failed.push(i);
            }
        }
        failed.extend(cands.len()..width); // not enough candidates at all

        // Fallbacks: retry each failed shard on the remaining candidates.
        let mut next = width.min(cands.len());
        let mut fallback_shards = None;
        for i in failed {
            if fallback_shards.is_none() {
                fallback_shards = Some(self.encode(inode, stripe, version, bytes)?);
            }
            let shards = fallback_shards.as_ref().unwrap();
            while next < cands.len() {
                let node = cands[next];
                next += 1;
                let c = ChunkId { stripe: sid, version, index: i as u8 };
                if self.put_shard(node, &c, shards[i].clone()).await {
                    placement[i] = node;
                    break;
                }
            }
        }

        // Stragglers: still out after the grace.
        if !puts.is_empty() {
            let durable = placement.iter().filter(|&&n| n != NO_NODE).count();
            if durable >= quorum && durable + puts.len() >= self.quorum.required(&self.layout) {
                // Recorded where they're going and left to finish. One that
                // lands leaves the stripe whole; one that fails leaves a
                // shard missing that scrub (node Up) or repair (node Down)
                // rebuilds, from k + 1 or more durable ones. Either way, a
                // node that fails or is still out after STRAGGLER_SUSPECT
                // is placed last for a while, so later writes go around it.
                let mut waiting = out;
                for &(i, node) in &waiting {
                    placement[i] = node;
                }
                tracing::debug!(inode, stripe, stragglers = ?waiting, durable, "stripe at k + 1; not waiting for the stragglers");
                let slow = self.slow.clone();
                let suspect_at = tokio::time::Instant::from_std(start) + STRAGGLER_SUSPECT;
                tokio::spawn(async move {
                    let mut pending = puts;
                    let mut suspected = false;
                    loop {
                        let next = if suspected {
                            pending.next().await
                        } else {
                            match tokio::time::timeout_at(suspect_at, pending.next()).await {
                                Ok(n) => n,
                                Err(_) => {
                                    suspected = true;
                                    let mut s = slow.lock().unwrap();
                                    for &(_, node) in &waiting {
                                        s.insert(node, std::time::Instant::now());
                                    }
                                    continue;
                                }
                            }
                        };
                        let Some((i, node, ok)) = next else { break };
                        waiting.retain(|&(j, _)| j != i);
                        if ok {
                            slow.lock().unwrap().remove(&node);
                        } else {
                            tracing::warn!(inode, stripe, version, shard = i, node, "straggling stripe shard put failed; scrub/repair rebuilds it");
                            slow.lock().unwrap().insert(node, std::time::Instant::now());
                        }
                    }
                });
            } else {
                // Not enough without them: wait them out as before.
                while let Some((i, node, ok)) = puts.next().await {
                    if ok {
                        placement[i] = node;
                        continue;
                    }
                    if fallback_shards.is_none() {
                        fallback_shards = Some(self.encode(inode, stripe, version, bytes)?);
                    }
                    let shards = fallback_shards.as_ref().unwrap();
                    while next < cands.len() {
                        let node = cands[next];
                        next += 1;
                        let c = ChunkId { stripe: sid, version, index: i as u8 };
                        if self.put_shard(node, &c, shards[i].clone()).await {
                            placement[i] = node;
                            break;
                        }
                    }
                }
            }
        }

        let acked = placement.iter().filter(|&&n| n != NO_NODE).count();
        let needed = self.quorum.required(&self.layout);
        if acked < needed {
            // Clean up the partial version; it was never committed.
            let _ = self.delete_stripe(inode, stripe, version, &placement).await;
            return Err(ClientError::WriteQuorum { stripe, acked, needed });
        }
        Ok((placement, crcs))
    }

    /// Read `len` bytes of a file given its stripe map.
    pub async fn read(&self, inode: u64, map: &[(u64, StripeLoc)], len: usize) -> Result<Vec<u8>, ClientError> {
        let locs: HashMap<u64, &StripeLoc> = map.iter().map(|(s, l)| (*s, l)).collect();
        let hole = StripeLoc { ino: inode, version: 0, nodes: vec![], tier: None, crcs: vec![] };
        let sb = self.layout.stripe_bytes();
        let mut out = Vec::with_capacity(len);
        let mut stripe = 0u64;
        while out.len() < len {
            let this_len = (len - out.len()).min(sb);
            out.extend(self.read_stripe(inode, stripe, locs.get(&stripe).copied().unwrap_or(&hole), this_len).await?);
            stripe += 1;
        }
        Ok(out)
    }

    /// A shard's bytes match the CRC recorded for it at commit (W1), or no
    /// CRC was recorded. A mismatch (a lost, stale or misdirected write or
    /// read on the chunk server) makes the shard count as missing: the
    /// stripe is decoded from the others and the mismatch is logged and
    /// counted (`integrity_mismatches`) for repair.
    fn shard_intact(&self, sid: StripeId, loc: &StripeLoc, i: usize, node: u32, shard: &[u8]) -> bool {
        let Some(&want) = loc.crcs.get(i) else { return true };
        let got = crc32c::crc32c(shard);
        if got == want {
            return true;
        }
        self.mismatches.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::error!(ino = sid.inode, stripe = sid.stripe, version = loc.version, shard = i, node, want, got, "shard checksum mismatch: reading it from parity");
        false
    }

    /// Shards whose bytes didn't match their recorded CRC (W1), since start.
    pub fn integrity_mismatches(&self) -> u64 {
        self.mismatches.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Fetch shards of a stripe version, stopping once `want` have arrived.
    async fn fetch_shards(&self, sid: StripeId, loc: &StripeLoc, want: usize) -> Vec<Option<Vec<u8>>> {
        // A placement of another width belongs to a file with another
        // layout: this client can't decode it (callers see too few shards).
        if loc.nodes.len() != self.layout.width() {
            tracing::warn!(ino = sid.inode, stripe = sid.stripe, shards = loc.nodes.len(), layout_width = self.layout.width(), "stripe read with a client of another layout");
            return vec![None; self.layout.width()];
        }
        let mut gets: FuturesUnordered<_> = loc
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, &n)| n != NO_NODE)
            .map(|(i, &node)| async move {
                let c = ChunkId { stripe: sid, version: loc.version, index: i as u8 };
                let shard = self.get_shard(node, &c).await;
                (i, shard.filter(|s| self.shard_intact(sid, loc, i, node, s)))
            })
            .collect();
        // Tail latency is set by the `want`-th fastest node, not the slowest.
        // Every shard has the same version, so decoding never mixes versions.
        let mut shards: Vec<Option<Vec<u8>>> = vec![None; self.layout.width()];
        let mut got = 0;
        while let Some((i, shard)) = gets.next().await {
            if let Some(s) = shard {
                shards[i] = Some(s);
                got += 1;
                if got == want {
                    break;
                }
            }
        }
        shards
    }

    /// Read the first `len` bytes of one stripe version. Version 0 is a hole
    /// and reads as zeros without touching the network.
    pub async fn read_stripe(&self, inode: u64, stripe: u64, loc: &StripeLoc, len: usize) -> Result<Vec<u8>, ClientError> {
        if loc.version == 0 {
            return Ok(vec![0; len]);
        }
        let need = self.layout.data_shards();
        let _ = inode; // chunks live under the owner inode (differs for clones)
        // Encrypted: decode (or fetch) whole blocks, decrypt in one pass, cut.
        let cipher = self.cipher(inode);
        let whole = match &cipher {
            Some(_) => len.next_multiple_of(owfs_crypt::UNIT).min(self.layout.stripe_bytes()),
            None => len,
        };
        let mut out = if let (true, Some(r)) = (loc.nodes.is_empty(), &loc.tier) {
            // Released to an object store: only the object has it (as stored:
            // ciphertext for an encrypted volume).
            self.read_tiered_stripe(stripe, r, whole).await?
        } else {
            let shards = self.fetch_shards(StripeId { inode: loc.ino, stripe }, loc, need).await;
            let got = shards.iter().filter(|s| s.is_some()).count();
            if got >= need {
                decode_stripe(&self.layout, shards, whole)?
            } else if let Some(r) = &loc.tier {
                // Copied to an object store as well: read it from there.
                self.read_tiered_stripe(stripe, r, whole).await?
            } else {
                return Err(ClientError::Unreadable { stripe, got, needed: need });
            }
        };
        let Some(cipher) = cipher else { return Ok(out) };
        let fam = owfs_crypt::Family { ino: loc.ino, stripe, version: loc.version };
        cipher
            .decrypt_blocks(owfs_crypt::gen_of_version(loc.version), fam, 0, &mut out)
            .map_err(|e| ClientError::Crypt(e.to_string()))?;
        out.truncate(len);
        Ok(out)
    }

    async fn read_tiered_stripe(&self, stripe: u64, r: &owfs_meta::fs::TierRef, len: usize) -> Result<Vec<u8>, ClientError> {
        let Some(t) = self.tier() else {
            tracing::warn!(stripe, key = %r.key, "stripe is tiered but this client has no tier reader");
            return Err(ClientError::Unreadable { stripe, got: 0, needed: self.layout.data_shards() });
        };
        t.read_stripe(r, len).await
    }

    /// All `width` shards of a stripe version, regenerating missing ones from
    /// the survivors (repair). Also returns which indexes were readable.
    pub async fn reconstruct(&self, inode: u64, stripe: u64, loc: &StripeLoc) -> Result<(Vec<Vec<u8>>, Vec<bool>), ClientError> {
        let need = self.layout.data_shards();
        let _ = inode;
        let shards = self.fetch_shards(StripeId { inode: loc.ino, stripe }, loc, usize::MAX).await;
        let present: Vec<bool> = shards.iter().map(|s| s.is_some()).collect();
        let got = present.iter().filter(|&&p| p).count();
        if got < need {
            return Err(ClientError::Unreadable { stripe, got, needed: need });
        }
        Ok((reconstruct_all(&self.layout, shards)?, present))
    }
}

/// A fresh, non-zero, practically unique stripe version. Uniqueness is all
/// that matters: ordering between versions is decided by metadata commits.
pub fn new_version() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64;
    let c = COUNTER.fetch_add(1, Ordering::Relaxed);
    let v = owfs_core::mix64(t ^ owfs_core::mix64(c) ^ ((std::process::id() as u64) << 40));
    v.max(1)
}

impl Client {
    /// Best-effort removal of one stripe version's shards. Unreachable nodes
    /// keep orphans until scrub collects them.
    pub async fn delete_stripe(&self, inode: u64, stripe: u64, version: u64, nodes: &[u32]) -> Result<(), ClientError> {
        if version == 0 {
            return Ok(());
        }
        let sid = StripeId { inode, stripe };
        let dels: FuturesUnordered<_> = nodes
            .iter()
            .enumerate()
            .filter(|(_, &n)| n != NO_NODE)
            .map(|(i, &node)| async move {
                self.delete_shard(node, &ChunkId { stripe: sid, version, index: i as u8 }).await;
            })
            .collect();
        dels.collect::<Vec<()>>().await;
        Ok(())
    }

    /// Delete stripe versions the metadata service reported as freed.
    pub async fn delete_freed(&self, freed: &[FreedStripe]) -> Result<(), ClientError> {
        for batch in freed.chunks(8) {
            let dels: FuturesUnordered<_> =
                batch.iter().map(|f| self.delete_stripe(f.ino, f.stripe, f.version, &f.nodes)).collect();
            let _ = dels.collect::<Vec<_>>().await;
        }
        Ok(())
    }
}

/// How long writes ride out unavailable nodes (a chunk server or metadata
/// server restarting during a rolling upgrade, a brief network blip) before
/// the error reaches the guest, like a SAN path timeout.
/// `OWFS_WRITE_PATIENCE` (seconds) overrides the default of 60.
pub fn write_patience() -> Duration {
    use std::sync::atomic::Ordering;
    let ms = PATIENCE_MS.load(Ordering::Relaxed);
    if ms != u64::MAX {
        return Duration::from_millis(ms);
    }
    let d = std::env::var("OWFS_WRITE_PATIENCE").ok().and_then(|v| v.parse().ok()).map(Duration::from_secs).unwrap_or(Duration::from_secs(60));
    PATIENCE_MS.store(d.as_millis() as u64, Ordering::Relaxed);
    d
}

/// Change the write patience for this process (tests that want failures
/// fast; daemons use `OWFS_WRITE_PATIENCE`).
pub fn set_write_patience(d: Duration) {
    PATIENCE_MS.store(d.as_millis() as u64, std::sync::atomic::Ordering::Relaxed);
}

static PATIENCE_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(u64::MAX);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quorum_validation() {
        let l = StripeLayout::new(4, 2, 4096).unwrap();
        assert_eq!(WriteQuorum::All.required(&l), 6);
        assert_eq!(WriteQuorum::DataPlus(1).required(&l), 5);
        assert!(WriteQuorum::DataPlus(0).validate(&l).is_err());
        assert!(WriteQuorum::DataPlus(3).validate(&l).is_err());
        assert!(WriteQuorum::DataPlus(2).validate(&l).is_ok());
    }
}
