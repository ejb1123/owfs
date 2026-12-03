//! Internal consistency of the namespace, for `owfs-fsck`: things the state
//! machine should never let happen. A child module of `fs` so it can see
//! the raw tables (refcounts, maps) rather than only what the API exposes.

use super::*;
use std::collections::HashSet;

/// One inconsistency found in metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    /// Short machine-readable class, e.g. "refcount", "dangling-stripe".
    pub kind: String,
    pub detail: String,
}

fn p(kind: &str, detail: String) -> Problem {
    Problem { kind: kind.into(), detail }
}

/// Who uses a physical stripe version: (file inode, snapshot name or None
/// for the live file).
pub type StripeUsers = HashMap<(u64, u64, u64), Vec<(u64, Option<String>)>>;

impl Fs {
    /// Every inode (for offline tools).
    pub fn inodes(&self) -> Vec<&Inode> {
        let mut v: Vec<&Inode> = self.inodes.values().collect();
        v.sort_by_key(|i| i.ino);
        v
    }

    /// A path for `ino` from the root ("?" for unreachable parts; a file with
    /// several links shows one of them).
    /// The root of the default filesystem or of an existing other one.
    fn is_root(&self, ino: u64) -> bool {
        ino == ROOT || (crate::tenancy::is_fs_root(ino) && self.tenancy.filesystems.contains_key(&fs_of(ino)))
    }

    /// `/dir/name` in the default filesystem, `fsname:/dir/name` elsewhere.
    pub fn path_of(&self, ino: u64) -> String {
        let fs_prefix = |root: u64| match self.tenancy.filesystems.get(&fs_of(root)) {
            Some(f) if root != ROOT => format!("{}:", f.name),
            _ => String::new(),
        };
        if self.is_root(ino) {
            return format!("{}/", fs_prefix(ino));
        }
        let name_in = |dir: u64, child: u64| self.dirs.get(&dir).and_then(|d| d.iter().find(|(_, &c)| c == child).map(|(n, _)| n.clone()));
        let parent = |child: u64| -> Option<u64> {
            match self.inodes.get(&child) {
                Some(i) if i.kind == Kind::Dir => Some(i.parent),
                _ => self.dirs.iter().find(|(_, d)| d.values().any(|&c| c == child)).map(|(&p, _)| p),
            }
        };
        let mut parts = Vec::new();
        let mut cur = ino;
        for _ in 0..4096 {
            if self.is_root(cur) {
                parts.reverse();
                return format!("{}/{}", fs_prefix(cur), parts.join("/"));
            }
            let Some(par) = parent(cur) else { break };
            parts.push(name_in(par, cur).unwrap_or_else(|| format!("#{cur}")));
            cur = par;
        }
        format!("#{ino} (unreachable)")
    }

    /// Data shards of a physical stripe version (None: no such version).
    pub fn stripe_data(&self, owner: u64, stripe: u64, version: u64) -> Option<u8> {
        self.chunks.get(&(owner, stripe, version)).map(|c| c.data)
    }

    /// For every physical stripe version: the files and snapshots using it.
    pub fn stripe_users(&self) -> StripeUsers {
        let mut u: StripeUsers = HashMap::new();
        for (&ino, m) in &self.maps {
            for (&s, &(owner, v)) in m {
                u.entry((owner, s, v)).or_default().push((ino, None));
            }
        }
        for (&ino, ss) in &self.snaps {
            for (name, snap) in ss {
                for (&s, &(owner, v)) in &snap.map {
                    u.entry((owner, s, v)).or_default().push((ino, Some(name.clone())));
                }
            }
        }
        u
    }

    /// Check every invariant the state machine maintains. Empty = consistent.
    pub fn fsck(&self) -> Vec<Problem> {
        let mut out = Vec::new();
        self.check_tree(&mut out);
        self.check_stripes(&mut out);
        self.check_volumes(&mut out);
        self.check_registry(&mut out);
        self.check_tenancy(&mut out);
        out
    }

    /// Tenants, filesystems, credentials and their counters (tenancy).
    fn check_tenancy(&self, out: &mut Vec<Problem>) {
        let t = &self.tenancy;
        for f in t.filesystems.values() {
            let root = fs_root(f.id);
            match self.inodes.get(&root) {
                Some(r) if r.kind == Kind::Dir && r.parent == root => {}
                Some(_) => out.push(p("tenancy", format!("filesystem {} (id {}): root #{root} is not a directory of its own", f.name, f.id))),
                None => out.push(p("tenancy", format!("filesystem {} (id {}): root #{root} missing", f.name, f.id))),
            }
            if !t.tenants.contains_key(&f.tenant) {
                out.push(p("tenancy", format!("filesystem {} (id {}) belongs to tenant {}, which doesn't exist", f.name, f.id, f.tenant)));
            }
            if f.id >= t.next_fs && f.id != crate::tenancy::DEFAULT_FS {
                out.push(p("ids", format!("filesystem id {} is not below the next id {}", f.id, t.next_fs)));
            }
        }
        let mut unknown: BTreeMap<u32, u64> = BTreeMap::new();
        for i in self.inodes.values().filter(|i| !t.filesystems.contains_key(&fs_of(i.ino))) {
            *unknown.entry(fs_of(i.ino)).or_default() += 1;
        }
        for (fs, n) in unknown {
            out.push(p("tenancy", format!("{n} inodes in filesystem {fs}, which doesn't exist")));
        }
        for x in t.tenants.values().filter(|x| x.id != crate::tenancy::DEFAULT_TENANT && x.id >= t.next_tenant) {
            out.push(p("ids", format!("tenant id {} is not below the next id {}", x.id, t.next_tenant)));
        }
        for c in t.credentials.values() {
            if !t.tenants.contains_key(&c.tenant) {
                out.push(p("tenancy", format!("token {} (id {}) belongs to tenant {}, which doesn't exist", c.name, c.id, c.tenant)));
            }
            if c.id >= t.next_cred {
                out.push(p("ids", format!("token id {} is not below the next id {}", c.id, t.next_cred)));
            }
        }
        // Usage counters vs a recount from the inodes.
        let mut recount = crate::tenancy::Tenancy::default();
        for i in self.inodes.values() {
            recount.account(i.ino, None, Some(acct(i)));
        }
        let fss: HashSet<u32> = t.usage.keys().chain(recount.usage.keys()).copied().collect();
        for fs in fss {
            let (have, want) = (t.fs_usage(fs), recount.fs_usage(fs));
            if have != want {
                out.push(p("usage", format!("filesystem {fs}: usage counters say {have:?}, the inodes add up to {want:?}")));
            }
        }
    }

    fn check_tree(&self, out: &mut Vec<Problem>) {
        match self.inodes.get(&ROOT) {
            Some(r) if r.kind == Kind::Dir => {}
            _ => out.push(p("tree", "root directory missing".into())),
        }
        // Entries point at existing inodes; count links.
        let mut links: HashMap<u64, u32> = HashMap::new();
        let mut subdirs: HashMap<u64, u32> = HashMap::new();
        for (&dir, entries) in &self.dirs {
            match self.inodes.get(&dir) {
                Some(i) if i.kind == Kind::Dir => {}
                _ => out.push(p("tree", format!("directory table for #{dir}, which is not a directory"))),
            }
            for (name, &child) in entries {
                let Some(c) = self.inodes.get(&child) else {
                    out.push(p("dangling-entry", format!("{}/{name} -> #{child}, which doesn't exist", self.path_of(dir))));
                    continue;
                };
                *links.entry(child).or_default() += 1;
                if c.kind == Kind::Dir {
                    *subdirs.entry(dir).or_default() += 1;
                    if c.parent != dir {
                        out.push(p("tree", format!("directory #{child} is in #{dir} but names #{} as parent", c.parent)));
                    }
                }
            }
        }
        for i in self.inodes.values() {
            match i.kind {
                Kind::Dir => {
                    if !self.dirs.contains_key(&i.ino) {
                        out.push(p("tree", format!("directory #{} has no entry table", i.ino)));
                    }
                    let want = 2 + subdirs.get(&i.ino).copied().unwrap_or(0);
                    if i.nlink != want {
                        out.push(p("nlink", format!("directory {} has nlink {}, expected {want}", self.path_of(i.ino), i.nlink)));
                    }
                    if !self.is_root(i.ino) && links.get(&i.ino).copied().unwrap_or(0) != 1 {
                        out.push(p("tree", format!("directory #{} is linked {} times", i.ino, links.get(&i.ino).copied().unwrap_or(0))));
                    }
                }
                kind => {
                    // Files and special files (symlinks, devices, FIFOs,
                    // sockets). nlink 0 with no name is an orphan: unlinked
                    // while open, kept until `Reap` (posixfs), not an error.
                    let n = links.get(&i.ino).copied().unwrap_or(0);
                    if n == 0 && i.nlink != 0 {
                        out.push(p("unreachable", format!("inode #{} ({kind:?}) is in no directory but has nlink {}", i.ino, i.nlink)));
                    } else if n != 0 && i.nlink != n {
                        out.push(p("nlink", format!("{} has nlink {}, but {n} directory entries", self.path_of(i.ino), i.nlink)));
                    }
                    if kind == Kind::File && i.layout.is_none() {
                        out.push(p("layout", format!("file {} has no layout", self.path_of(i.ino))));
                    }
                }
            }
            // Inode numbers count per filesystem (tenancy).
            let next = self.alloc_ino(fs_of(i.ino), 0);
            if i.ino >= next {
                out.push(p("ids", format!("inode #{} is not below the next inode number {next} of its filesystem", i.ino)));
            }
        }
        // Reachability (directories by parent chain).
        for i in self.inodes.values().filter(|i| i.kind == Kind::Dir) {
            let mut cur = i.ino;
            let mut steps = 0;
            while !self.is_root(cur) && steps < 4096 {
                match self.inodes.get(&cur) {
                    Some(d) => cur = d.parent,
                    None => break,
                }
                steps += 1;
            }
            if !self.is_root(cur) {
                out.push(p("unreachable", format!("directory #{} is not reachable from the root", i.ino)));
            }
        }
    }

    fn check_stripes(&self, out: &mut Vec<Problem>) {
        // Recount references from every map (files, snapshots).
        let mut refs: HashMap<ChunkKey, u32> = HashMap::new();
        let mut count = |ino: u64, what: &str, m: &BTreeMap<u64, MapEntry>, out: &mut Vec<Problem>| {
            for (&s, &(owner, v)) in m {
                if self.chunks.contains_key(&(owner, s, v)) {
                    *refs.entry((owner, s, v)).or_default() += 1;
                } else {
                    out.push(p(
                        "dangling-stripe",
                        format!("{}{what} stripe {s} points at version {v} of #{owner}, which doesn't exist", self.path_of(ino)),
                    ));
                }
            }
        };
        for (&ino, m) in &self.maps {
            if !self.inodes.contains_key(&ino) {
                out.push(p("orphan-map", format!("stripe map for deleted inode #{ino}")));
            }
            count(ino, "", m, out);
        }
        for (&ino, ss) in &self.snaps {
            if !self.inodes.contains_key(&ino) {
                out.push(p("orphan-map", format!("snapshots of deleted inode #{ino}")));
            }
            for (name, snap) in ss {
                count(ino, &format!("@{name}"), &snap.map, out);
            }
        }
        let mut keys: Vec<&ChunkKey> = self.chunks.keys().collect();
        keys.sort();
        for key in keys {
            let c = &self.chunks[key];
            let (owner, s, v) = *key;
            let n = refs.get(key).copied().unwrap_or(0);
            if n != c.refs {
                out.push(p("refcount", format!("stripe {s} version {v} of #{owner}: refcount {} but {n} references", c.refs)));
            }
            let stored: Vec<u32> = c.nodes.iter().copied().filter(|&n| n != NO_NODE).collect();
            let distinct: HashSet<u32> = stored.iter().copied().collect();
            if distinct.len() != stored.len() {
                out.push(p("placement", format!("stripe {s} version {v} of #{owner}: two shards on one node {:?}", c.nodes)));
            }
            if let Some(u) = stored.iter().find(|n| !self.nodes.contains_key(n)) {
                out.push(p("placement", format!("stripe {s} version {v} of #{owner}: shard on unknown node {u}")));
            }
            if (stored.len()) < c.data as usize {
                out.push(p("placement", format!("stripe {s} version {v} of #{owner}: only {} shards placed, needs {}", stored.len(), c.data)));
            }
            if let Some(l) = self.inodes.get(&owner).and_then(|i| i.layout) {
                if c.nodes.len() != l.data as usize + l.parity as usize || c.data != l.data {
                    out.push(p(
                        "placement",
                        format!("stripe {s} version {v} of #{owner}: {} shards ({} data) for a {}+{} layout", c.nodes.len(), c.data, l.data, l.parity),
                    ));
                }
            }
        }
    }

    fn check_volumes(&self, out: &mut Vec<Problem>) {
        let mut inodes: Vec<&Inode> = self.inodes.values().collect();
        inodes.sort_by_key(|i| i.ino);
        for i in inodes {
            let path = || self.path_of(i.ino);
            if let Some(o) = &i.origin {
                match self.inodes.get(&o.ino) {
                    Some(src) => {
                        let has = match &src.seg {
                            Some(seg) => seg.snapshot(&o.snapshot).is_some(),
                            None => self.snaps.get(&o.ino).is_some_and(|s| s.contains_key(&o.snapshot)),
                        };
                        if !has && i.seg.is_some() {
                            out.push(p("clone", format!("{} is a linked clone of #{}@{}, which doesn't exist", path(), o.ino, o.snapshot)));
                        }
                    }
                    // A stripe clone keeps its own references; its origin may go.
                    None if i.seg.is_some() => {
                        out.push(p("clone", format!("{} is a linked clone of deleted #{}", path(), o.ino)));
                    }
                    None => {}
                }
            }
            if let Some(w) = &i.wal {
                if let Some(n) = w.nodes.iter().find(|n| !self.nodes.contains_key(n)) {
                    out.push(p("wal", format!("{}: write-ahead log on unknown node {n}", path())));
                }
            }
            let Some(seg) = &i.seg else { continue };
            if i.wal.is_some() {
                out.push(p("segments", format!("{}: segment volume with a write-ahead log", path())));
            }
            let width = i.layout.map(|l| l.data as usize + l.parity as usize);
            let mut prev = 0;
            for (e, nodes) in &seg.epochs {
                if *e <= prev {
                    out.push(p("segments", format!("{}: epochs out of order ({prev} then {e})", path())));
                }
                prev = *e;
                if width.is_some_and(|w| w != nodes.len()) {
                    out.push(p("segments", format!("{}: epoch {e} has {} shards for a {}-wide layout", path(), nodes.len(), width.unwrap())));
                }
                let real: Vec<u32> = nodes.iter().copied().filter(|&n| n != NO_NODE).collect();
                if real.iter().collect::<HashSet<_>>().len() != real.len() {
                    out.push(p("segments", format!("{}: epoch {e} has two shards on one node {nodes:?}", path())));
                }
                if let Some(n) = real.iter().find(|n| !self.nodes.contains_key(n)) {
                    out.push(p("segments", format!("{}: epoch {e} on unknown node {n}", path())));
                }
            }
            if let Some(c) = &seg.checkpoint {
                if seg.nodes(c.epoch).is_none() {
                    out.push(p("segments", format!("{}: map checkpoint in epoch {}, which doesn't exist", path(), c.epoch)));
                }
            }
            for s in &seg.snapshots {
                if seg.nodes(s.ckpt.epoch).is_none() {
                    out.push(p("segments", format!("{}@{}: map checkpoint in epoch {}, which doesn't exist", path(), s.name, s.ckpt.epoch)));
                }
            }
            for (e, _) in &seg.sealed {
                if seg.nodes(*e).is_none() {
                    out.push(p("segments", format!("{}: sealed epoch {e} doesn't exist", path())));
                }
            }
            if self.maps.get(&i.ino).is_some_and(|m| !m.is_empty()) {
                out.push(p("segments", format!("{}: segment volume also has stripes", path())));
            }
        }
    }

    fn check_registry(&self, out: &mut Vec<Problem>) {
        let needs = |what: &str, level: u32, out: &mut Vec<Problem>| {
            if self.level < level {
                out.push(p("level", format!("{what} in use but the cluster level is {} (needs {level})", self.level)));
            }
        };
        if self.nodes.values().any(|n| !n.domain.is_empty()) {
            needs("failure domains", 2, out);
        }
        if self.inodes.values().any(|i| i.seg.is_some()) {
            needs("segment volumes", 3, out);
        }
        if self.nodes.values().any(|n| n.draining) || self.node_floor > 0 {
            needs("node drain/removal", LEVEL_DRAIN, out);
        }
        let mut urls = HashSet::new();
        for n in self.nodes.values() {
            if !urls.insert(&n.url) {
                out.push(p("registry", format!("two nodes with URL {}", n.url)));
            }
        }
    }
}
