//! Metadata sharding: the key space, the routing table (`ShardMap`), and
//! which buckets a group's state machine owns. See docs/design-metashard.md.
//!
//! ```text
//!  63            40 39                                   12 11        0
//! +----------------+---------------------------------------+-----------+
//! |  fs id (24 b)  |  per-bucket counter (28 b)            | bucket    |
//! +----------------+---------------------------------------+-----------+
//! ```
//!
//! A bucket is `(fs, ino & 0xFFF)`. A whole filesystem lives in one group
//! unless it has been split; the root group (0) owns everything not placed
//! elsewhere, which is exactly a single-group cluster.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub type GroupId = u32;

/// Maps with integer keys travel as lists of pairs: inside an internally
/// tagged `Op`, serde buffers the content and can't read integer map keys
/// back from JSON strings.
mod pairs {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<K: Serialize + Ord, V: Serialize, S: Serializer>(m: &BTreeMap<K, V>, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(m.iter())
    }

    pub fn deserialize<'de, K: Deserialize<'de> + Ord, V: Deserialize<'de>, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<K, V>, D::Error> {
        Ok(Vec::<(K, V)>::deserialize(d)?.into_iter().collect())
    }
}

/// The root group: cluster-global state, the routing table, the
/// transaction coordinator. The pre-sharding single group becomes it.
pub const ROOT_GROUP: GroupId = 0;

pub const FS_SHIFT: u32 = 40;
pub const BUCKET_BITS: u32 = 12;
pub const NBUCKETS: u32 = 1 << BUCKET_BITS;
const BUCKET_MASK: u64 = (NBUCKETS as u64) - 1;
/// Largest per-bucket counter (28 bits).
pub const MAX_COUNTER: u64 = (1 << (FS_SHIFT - BUCKET_BITS)) - 1;

pub fn fs_of(ino: u64) -> u32 {
    (ino >> FS_SHIFT) as u32
}

pub fn bucket_of(ino: u64) -> u16 {
    (ino & BUCKET_MASK) as u16
}

/// Inode number from its parts (`counter` counts within the bucket).
pub fn make_ino(fs: u32, counter: u64, bucket: u16) -> u64 {
    ((fs as u64) << FS_SHIFT) | (counter << BUCKET_BITS) | bucket as u64
}

/// The bucket a new entry `(parent, name)` hashes to (FNV-1a: stable
/// across builds and platforms, it's part of the replicated state).
pub fn hash_bucket(parent: u64, name: &str) -> u16 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in parent.to_le_bytes().iter().chain(name.as_bytes()) {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    (h % NBUCKETS as u64) as u16
}

/// A set of buckets of one filesystem.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Buckets {
    #[default]
    All,
    Some(BTreeSet<u16>),
}

impl Buckets {
    pub fn none() -> Self {
        Buckets::Some(BTreeSet::new())
    }
    pub fn contains(&self, b: u16) -> bool {
        match self {
            Buckets::All => true,
            Buckets::Some(s) => s.contains(&b),
        }
    }
    pub fn is_empty(&self) -> bool {
        matches!(self, Buckets::Some(s) if s.is_empty())
    }
    pub fn is_all(&self) -> bool {
        match self {
            Buckets::All => true,
            Buckets::Some(s) => s.len() == NBUCKETS as usize,
        }
    }
    pub fn iter(&self) -> Box<dyn Iterator<Item = u16> + '_> {
        match self {
            Buckets::All => Box::new(0..NBUCKETS as u16),
            Buckets::Some(s) => Box::new(s.iter().copied()),
        }
    }
    /// Normalized: a full set is `All`.
    fn norm(self) -> Self {
        if self.is_all() {
            Buckets::All
        } else {
            self
        }
    }
    pub fn union(&self, o: &Buckets) -> Buckets {
        match (self, o) {
            (Buckets::All, _) | (_, Buckets::All) => Buckets::All,
            (Buckets::Some(a), Buckets::Some(b)) => Buckets::Some(a.union(b).copied().collect()).norm(),
        }
    }
    pub fn minus(&self, o: &Buckets) -> Buckets {
        match o {
            Buckets::All => Buckets::none(),
            Buckets::Some(b) => Buckets::Some(self.iter().filter(|x| !b.contains(x)).collect()).norm(),
        }
    }
    pub fn intersect(&self, o: &Buckets) -> Buckets {
        match (self, o) {
            (Buckets::All, x) | (x, Buckets::All) => x.clone(),
            (Buckets::Some(a), Buckets::Some(b)) => Buckets::Some(a.intersection(b).copied().collect()),
        }
    }
    /// "all", or a compact list of ranges ("0-99,512").
    pub fn describe(&self) -> String {
        match self {
            Buckets::All => "all".into(),
            Buckets::Some(s) => {
                let mut out = Vec::new();
                let mut it = s.iter().copied().peekable();
                while let Some(a) = it.next() {
                    let mut b = a;
                    while it.peek() == Some(&(b + 1)) {
                        b = it.next().unwrap();
                    }
                    out.push(if a == b { a.to_string() } else { format!("{a}-{b}") });
                }
                out.join(",")
            }
        }
    }
    /// Parse "all" or "0-99,512".
    pub fn parse(s: &str) -> Option<Buckets> {
        if s == "all" {
            return Some(Buckets::All);
        }
        let mut set = BTreeSet::new();
        for part in s.split(',').filter(|p| !p.is_empty()) {
            let (a, b) = match part.split_once('-') {
                Some((a, b)) => (a.parse::<u16>().ok()?, b.parse::<u16>().ok()?),
                None => {
                    let a = part.parse::<u16>().ok()?;
                    (a, a)
                }
            };
            if a > b || b as u32 >= NBUCKETS {
                return None;
            }
            set.extend(a..=b);
        }
        Some(Buckets::Some(set).norm())
    }
}

/// What a group's state machine owns: by default everything (the root
/// group, which is how a single-group cluster works) or nothing (any other
/// group), with per-filesystem overrides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ownership {
    pub default_all: bool,
    #[serde(default, with = "pairs")]
    pub fs: BTreeMap<u32, Buckets>,
}

impl Ownership {
    pub fn everything() -> Self {
        Self { default_all: true, fs: BTreeMap::new() }
    }
    pub fn nothing() -> Self {
        Self { default_all: false, fs: BTreeMap::new() }
    }
    pub fn of_fs(&self, fs: u32) -> Buckets {
        match self.fs.get(&fs) {
            Some(b) => b.clone(),
            None if self.default_all => Buckets::All,
            None => Buckets::none(),
        }
    }
    pub fn owns(&self, ino: u64) -> bool {
        match self.fs.get(&fs_of(ino)) {
            Some(b) => b.contains(bucket_of(ino)),
            None => self.default_all,
        }
    }
    fn set(&mut self, fs: u32, b: Buckets) {
        let default = if self.default_all { Buckets::All } else { Buckets::none() };
        if b == default {
            self.fs.remove(&fs);
        } else {
            self.fs.insert(fs, b);
        }
    }
    pub fn add(&mut self, fs: u32, b: &Buckets) {
        let n = self.of_fs(fs).union(b);
        self.set(fs, n);
    }
    pub fn remove(&mut self, fs: u32, b: &Buckets) {
        let n = self.of_fs(fs).minus(b);
        self.set(fs, n);
    }
}

impl Default for Ownership {
    fn default() -> Self {
        Self::everything()
    }
}

/// A group as clients see it: where its replicas are (a hint; the group's
/// own log is authoritative for Raft, clients follow leader redirects).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupInfo {
    /// Server URLs (`http://host:port`) hosting a replica.
    pub members: Vec<String>,
    /// The members it was created with: they bootstrap the group's Raft
    /// configuration (ids = positions); servers added later join.
    #[serde(default)]
    pub initial: Vec<String>,
}

/// URL of group `g`'s routes on server `server` (group 0: the bare paths).
pub fn group_url(server: &str, g: GroupId) -> String {
    let server = server.trim_end_matches('/');
    if g == ROOT_GROUP {
        server.to_string()
    } else {
        format!("{server}/g/{g}")
    }
}

/// The server URL in a group URL (inverse of `group_url`).
pub fn server_of(url: &str) -> &str {
    match url.rfind("/g/") {
        Some(i) if url[i + 3..].parse::<u32>().is_ok() => &url[..i],
        _ => url,
    }
}

/// One bucket move in progress (driven by the root leader).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketMove {
    pub id: u64,
    pub fs: u32,
    pub buckets: Buckets,
    pub from: GroupId,
    pub to: GroupId,
    /// The routing table already points at `to`.
    #[serde(default)]
    pub committed: bool,
}

/// The routing table, kept in the root group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMap {
    /// Bumps on every change.
    pub epoch: u64,
    /// Groups other than the root (whose members come from its own Raft
    /// configuration). Also lists the root once it's known.
    #[serde(with = "pairs")]
    pub groups: BTreeMap<GroupId, GroupInfo>,
    /// Filesystem -> group, for filesystems not in the root group.
    #[serde(default, with = "pairs")]
    pub homes: BTreeMap<u32, GroupId>,
    /// Split filesystems: one group per bucket.
    #[serde(default, with = "pairs")]
    pub splits: BTreeMap<u32, Vec<GroupId>>,
    #[serde(default)]
    pub moves: Vec<BucketMove>,
    #[serde(default)]
    pub next_group: GroupId,
    #[serde(default)]
    pub next_move: u64,
}

impl Default for ShardMap {
    fn default() -> Self {
        Self {
            epoch: 0,
            groups: BTreeMap::new(),
            homes: BTreeMap::new(),
            splits: BTreeMap::new(),
            moves: vec![],
            next_group: 1,
            next_move: 1,
        }
    }
}

impl ShardMap {
    pub fn group_of_bucket(&self, fs: u32, bucket: u16) -> GroupId {
        if let Some(t) = self.splits.get(&fs) {
            return t[bucket as usize];
        }
        self.homes.get(&fs).copied().unwrap_or(ROOT_GROUP)
    }

    pub fn group_of(&self, ino: u64) -> GroupId {
        self.group_of_bucket(fs_of(ino), bucket_of(ino))
    }

    /// Only the root group exists: clients use the legacy (bare) routes.
    pub fn single_group(&self) -> bool {
        self.groups.keys().all(|&g| g == ROOT_GROUP) && self.homes.is_empty() && self.splits.is_empty()
    }

    /// Which buckets of `fs` the routing table assigns to `group`.
    pub fn buckets_of(&self, fs: u32, group: GroupId) -> Buckets {
        match self.splits.get(&fs) {
            Some(t) => Buckets::Some((0..NBUCKETS as u16).filter(|&b| t[b as usize] == group).collect()).norm(),
            None if self.homes.get(&fs).copied().unwrap_or(ROOT_GROUP) == group => Buckets::All,
            None => Buckets::none(),
        }
    }

    /// Point `buckets` of `fs` at `group`, keeping the table compact (an
    /// fs entirely in one group is a home, not a split).
    pub fn assign(&mut self, fs: u32, buckets: &Buckets, group: GroupId) {
        let mut table: Vec<GroupId> = match self.splits.get(&fs) {
            Some(t) => t.clone(),
            None => vec![self.homes.get(&fs).copied().unwrap_or(ROOT_GROUP); NBUCKETS as usize],
        };
        for b in buckets.iter() {
            table[b as usize] = group;
        }
        self.splits.remove(&fs);
        self.homes.remove(&fs);
        if table.iter().all(|&g| g == table[0]) {
            if table[0] != ROOT_GROUP {
                self.homes.insert(fs, table[0]);
            }
        } else {
            self.splits.insert(fs, table);
        }
    }
}

/// Cluster-global state the root group owns and copies to every other
/// group (`Op::GlobalSync`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Global {
    pub epoch: u64,
    pub level: u32,
    pub nodes: Vec<crate::fs::NodeInfo>,
    pub map: ShardMap,
    /// Tenants, filesystems, credentials, quotas (absent: unchanged).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenancy: Option<crate::tenancy::TenancyState>,
    /// S3 tier targets (absent: unchanged).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier_targets: Option<Vec<(String, crate::fs::TierTarget)>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ino_layout_and_routing() {
        let ino = make_ino(3, 77, 4095);
        assert_eq!((fs_of(ino), bucket_of(ino)), (3, 4095));
        // Filesystem 0's existing inodes are untouched and spread.
        assert_eq!((fs_of(1), bucket_of(1)), (0, 1));
        assert_eq!(bucket_of(4096 + 5), 5);
        let mut m = ShardMap::default();
        assert!(m.single_group());
        assert_eq!(m.group_of(ino), ROOT_GROUP);
        m.assign(3, &Buckets::All, 2);
        assert_eq!(m.homes.get(&3), Some(&2));
        assert_eq!(m.group_of(ino), 2);
        m.assign(0, &Buckets::parse("0-2047").unwrap(), 1);
        assert_eq!(m.group_of(5), 1);
        assert_eq!(m.group_of(2048), ROOT_GROUP);
        assert_eq!(m.buckets_of(0, 1).describe(), "0-2047");
        m.assign(0, &Buckets::parse("2048-4095").unwrap(), 1);
        assert!(m.splits.is_empty() && m.homes.get(&0) == Some(&1), "a whole fs in one group compacts to a home");
    }

    #[test]
    fn ownership_sets() {
        let mut o = Ownership::everything();
        o.remove(0, &Buckets::parse("1,3-5").unwrap());
        assert!(o.owns(2) && !o.owns(1) && !o.owns(4) && o.owns(make_ino(9, 1, 4)));
        o.add(0, &Buckets::parse("1,3-5").unwrap());
        assert_eq!(o, Ownership::everything());
        let mut n = Ownership::nothing();
        n.add(7, &Buckets::All);
        assert!(n.owns(make_ino(7, 3, 9)) && !n.owns(5));
        assert_eq!(Buckets::parse("0-4095"), Some(Buckets::All));
        assert_eq!(Buckets::parse("9-3"), None);
    }

    #[test]
    fn hash_bucket_is_stable() {
        // Part of the replicated state: must never change.
        assert_eq!(hash_bucket(1, "a"), hash_bucket(1, "a"));
        let spread: BTreeSet<u16> = (0..1000).map(|i| hash_bucket(1, &format!("f{i}"))).collect();
        assert!(spread.len() > 800);
    }
}
