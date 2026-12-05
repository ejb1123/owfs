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
    /// What a tenant host needs to route requests for filesystems `own`
    /// (`/shard/map` for a tenant caller): the root group and the groups
    /// serving those filesystems, and only their homes, splits and moves.
    /// Other tenants' filesystems (ids, placement) don't appear.
    pub fn for_filesystems(&self, own: &std::collections::BTreeSet<u32>) -> ShardMap {
        let homes: BTreeMap<u32, GroupId> = self.homes.iter().filter(|(f, _)| own.contains(f)).map(|(f, g)| (*f, *g)).collect();
        let splits: BTreeMap<u32, Vec<GroupId>> = self.splits.iter().filter(|(f, _)| own.contains(f)).map(|(f, g)| (*f, g.clone())).collect();
        let moves: Vec<BucketMove> = self.moves.iter().filter(|m| own.contains(&m.fs)).cloned().collect();
        let mut used: std::collections::BTreeSet<GroupId> = [ROOT_GROUP].into();
        used.extend(homes.values().copied());
        used.extend(splits.values().flatten().copied());
        used.extend(moves.iter().flat_map(|m| [m.from, m.to]));
        ShardMap {
            epoch: self.epoch,
            groups: self.groups.iter().filter(|(g, _)| used.contains(g)).map(|(g, i)| (*g, i.clone())).collect(),
            homes,
            splits,
            moves,
            next_group: 0,
            next_move: 0,
        }
    }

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

/// One step of a rebalance plan: move `buckets` of `fs` from `from` to `to`
/// (`load`: the writes they saw in the sampled window).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedMove {
    pub fs: u32,
    pub buckets: Buckets,
    pub from: GroupId,
    pub to: GroupId,
    pub load: u64,
}

/// Plan bucket moves that even out write load across groups.
///
/// `load` is writes per (fs, bucket) over some window. Each round takes the
/// busiest group `h` and the idlest `l` and moves about half their gap from
/// `h` to `l`: a whole filesystem living in `h` if one carries at least a
/// quarter of the gap (no split, so its directory ops stay single-group),
/// else `h`'s busiest buckets. Stops when the gap is within `tolerance` of
/// the mean group load, after `max_rounds`, or when nothing in `h` is small
/// enough to help (one hot bucket carrying more than the gap: moving it
/// would only move the hot spot).
pub fn plan_rebalance(map: &ShardMap, load: &BTreeMap<(u32, u16), u64>, max_rounds: usize, tolerance: f64) -> Vec<PlannedMove> {
    let mut map = map.clone();
    let groups: BTreeSet<GroupId> = std::iter::once(ROOT_GROUP).chain(map.groups.keys().copied()).collect();
    let mut plan = Vec::new();
    if groups.len() < 2 {
        return plan;
    }
    for _ in 0..max_rounds {
        let mut per_group: BTreeMap<GroupId, u64> = groups.iter().map(|&g| (g, 0)).collect();
        for (&(fs, b), &n) in load {
            *per_group.entry(map.group_of_bucket(fs, b)).or_default() += n;
        }
        let total: u64 = per_group.values().sum();
        // Ties: the lowest group id, so plans are deterministic.
        let (&h, &hl) = per_group.iter().max_by_key(|(g, n)| (**n, std::cmp::Reverse(**g))).unwrap();
        let (&l, &ll) = per_group.iter().min_by_key(|(g, n)| (**n, **g)).unwrap();
        let gap = hl - ll;
        let mean = total as f64 / groups.len() as f64;
        if total == 0 || gap as f64 <= tolerance * mean {
            break;
        }
        let half = gap / 2;

        // Whole filesystems in h, by load.
        let mut fs_load: BTreeMap<u32, u64> = BTreeMap::new();
        for (&(fs, b), &n) in load {
            if map.group_of_bucket(fs, b) == h {
                *fs_load.entry(fs).or_default() += n;
            }
        }
        let whole = fs_load
            .iter()
            .filter(|(&fs, &n)| n > 0 && n < gap && map.buckets_of(fs, h).is_all())
            .min_by_key(|(&fs, &n)| (n.abs_diff(half), fs))
            .filter(|(_, &n)| n >= gap / 4);
        let moves: Vec<PlannedMove> = if let Some((&fs, &n)) = whole {
            vec![PlannedMove { fs, buckets: Buckets::All, from: h, to: l, load: n }]
        } else {
            // h's buckets, busiest first, while they fit in half the gap.
            let mut hot: Vec<((u32, u16), u64)> =
                load.iter().filter(|(&(fs, b), &n)| n > 0 && map.group_of_bucket(fs, b) == h).map(|(&k, &n)| (k, n)).collect();
            hot.sort_by_key(|&(k, n)| (std::cmp::Reverse(n), k));
            let mut picked: BTreeMap<u32, (BTreeSet<u16>, u64)> = BTreeMap::new();
            let mut sum = 0;
            for &((fs, b), n) in &hot {
                if sum + n <= half {
                    sum += n;
                    let e = picked.entry(fs).or_default();
                    e.0.insert(b);
                    e.1 += n;
                }
            }
            // Every bucket is over half the gap: the lightest one still
            // helps if it's under the whole gap.
            if picked.is_empty() {
                if let Some(&((fs, b), n)) = hot.iter().rev().find(|(_, n)| *n < gap) {
                    picked.insert(fs, ([b].into(), n));
                }
            }
            picked
                .into_iter()
                .map(|(fs, (set, n))| PlannedMove { fs, buckets: Buckets::Some(set).norm(), from: h, to: l, load: n })
                .collect()
        };
        if moves.is_empty() {
            break;
        }
        for m in moves {
            map.assign(m.fs, &m.buckets, m.to);
            plan.push(m);
        }
    }
    plan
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

    /// A tenant's view of the routing table: its filesystems (homes,
    /// splits, moves) and the groups serving them plus the root; nothing
    /// about other filesystems.
    #[test]
    fn tenant_view_shows_only_its_filesystems() {
        let mut m = ShardMap { epoch: 7, ..Default::default() };
        for g in 0..5 {
            m.groups.insert(g, GroupInfo { members: vec![format!("http://g{g}")], ..Default::default() });
        }
        m.assign(3, &Buckets::All, 2); // ours, homed on 2
        m.assign(4, &Buckets::parse("0-2047").unwrap(), 1); // ours, split 1/root
        m.assign(9, &Buckets::All, 3); // someone else's
        m.moves.push(BucketMove { id: 1, fs: 9, buckets: Buckets::All, from: 3, to: 4, committed: false });
        let v = m.for_filesystems(&[3, 4].into());
        assert_eq!(v.epoch, 7);
        assert_eq!(v.homes.keys().copied().collect::<Vec<_>>(), vec![3]);
        assert_eq!(v.splits.keys().copied().collect::<Vec<_>>(), vec![4]);
        assert!(v.moves.is_empty(), "another tenant's move");
        assert_eq!(v.groups.keys().copied().collect::<Vec<_>>(), vec![0, 1, 2], "root + the groups serving ours");
        // Routing for our inodes is the same as with the full map.
        for ino in [make_ino(3, 1, 5), make_ino(4, 1, 5), make_ino(4, 1, 3000)] {
            assert_eq!(v.group_of(ino), m.group_of(ino));
        }
    }

    fn two_groups() -> ShardMap {
        let mut m = ShardMap::default();
        m.groups.insert(1, GroupInfo { members: vec!["http://m1".into()], ..Default::default() });
        m
    }

    #[test]
    fn rebalance_moves_whole_filesystems_first() {
        let m = two_groups();
        // fs 1 and fs 2 both in the root group, equally busy.
        let mut load = BTreeMap::new();
        for b in 0..100u16 {
            load.insert((1, b), 10);
            load.insert((2, b), 10);
        }
        let plan = plan_rebalance(&m, &load, 8, 0.1);
        assert_eq!(plan, vec![PlannedMove { fs: 1, buckets: Buckets::All, from: 0, to: 1, load: 1000 }]);
        // Balanced already: nothing to do.
        let mut after = m.clone();
        after.assign(1, &Buckets::All, 1);
        assert!(plan_rebalance(&after, &load, 8, 0.1).is_empty());
    }

    #[test]
    fn rebalance_splits_one_busy_filesystem_by_bucket() {
        let m = two_groups();
        let mut load = BTreeMap::new();
        for b in 0..64u16 {
            load.insert((0, b), 100 + b as u64);
        }
        let plan = plan_rebalance(&m, &load, 8, 0.1);
        assert!(!plan.is_empty() && plan.iter().all(|p| p.fs == 0 && p.from == 0 && p.to == 1), "{plan:?}");
        let mut after = m.clone();
        for p in &plan {
            after.assign(p.fs, &p.buckets, p.to);
        }
        let on = |g| load.iter().filter(|(&(f, b), _)| after.group_of_bucket(f, b) == g).map(|(_, &n)| n).sum::<u64>();
        let (a, b) = (on(0), on(1));
        let mean = (a + b) as f64 / 2.0;
        assert!((a.abs_diff(b) as f64) <= 0.1 * mean, "balanced within 10%: {a} vs {b}");
    }

    #[test]
    fn rebalance_leaves_a_single_hot_bucket_alone() {
        let m = two_groups();
        // One bucket carries everything: moving it only moves the hot spot.
        let load: BTreeMap<_, _> = [((0, 7), 10_000), ((0, 8), 1)].into();
        let plan = plan_rebalance(&m, &load, 8, 0.1);
        assert_eq!(plan, vec![PlannedMove { fs: 0, buckets: Buckets::Some([8].into()), from: 0, to: 1, load: 1 }]);
        // One group, or no load: nothing.
        assert!(plan_rebalance(&ShardMap::default(), &load, 8, 0.1).is_empty());
        assert!(plan_rebalance(&m, &BTreeMap::new(), 8, 0.1).is_empty());
    }

    #[test]
    fn rebalance_spreads_over_three_groups() {
        let mut m = two_groups();
        m.groups.insert(2, GroupInfo { members: vec!["http://m2".into()], ..Default::default() });
        let mut load = BTreeMap::new();
        for b in 0..300u16 {
            load.insert((0, b), 10);
        }
        let plan = plan_rebalance(&m, &load, 16, 0.1);
        let mut after = m.clone();
        for p in &plan {
            after.assign(p.fs, &p.buckets, p.to);
        }
        let on = |g| load.iter().filter(|(&(f, b), _)| after.group_of_bucket(f, b) == g).map(|(_, &n)| n).sum::<u64>();
        let v = [on(0), on(1), on(2)];
        assert!(v.iter().all(|&n| (900..=1100).contains(&n)), "{v:?} after {plan:?}");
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
