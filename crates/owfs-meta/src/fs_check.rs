//! Internal consistency of the namespace, for `owfs-fsck`: things the state
//! machine should never let happen. A child module of `fs` so it can see
//! the raw tables (refcounts, maps) rather than only what the API exposes.

use super::*;
use std::collections::{BTreeSet, HashSet};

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
    pub fn path_of(&self, ino: u64) -> String {
        let fs = tenancy::fs_of(ino);
        let prefix = if fs == tenancy::DEFAULT_FS {
            String::new()
        } else {
            format!("{}:", self.tenancy.filesystems.get(&fs).map_or_else(|| format!("fs{fs}"), |f| f.name.clone()))
        };
        if tenancy::is_fs_root(ino) {
            return format!("{prefix}/");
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
            if tenancy::is_fs_root(cur) {
                parts.reverse();
                return format!("{prefix}/{}", parts.join("/"));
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
        self.check_file_logs(&mut out);
        self.check_registry(&mut out);
        self.check_tenancy(&mut out);
        out
    }

    fn check_tree(&self, out: &mut Vec<Problem>) {
        match self.inodes.get(&ROOT) {
            Some(r) if r.kind == Kind::Dir => {}
            _ => out.push(p("tree", "root directory missing".into())),
        }
        // Entries point at existing inodes in the same filesystem; count links.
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
                if tenancy::fs_of(child) != tenancy::fs_of(dir) {
                    out.push(p(
                        "tenancy",
                        format!("{}/{name} -> #{child}: entry crosses filesystems ({} into {})", self.path_of(dir), tenancy::fs_of(child), tenancy::fs_of(dir)),
                    ));
                }
                *links.entry(child).or_default() += 1;
                if c.kind == Kind::Dir {
                    *subdirs.entry(dir).or_default() += 1;
                    if c.parent != dir {
                        out.push(p("tree", format!("directory #{child} is in #{dir} but names #{} as parent", c.parent)));
                    }
                }
            }
        }
        let mut inodes: Vec<&Inode> = self.inodes.values().collect();
        inodes.sort_by_key(|i| i.ino);
        for i in inodes {
            let n = links.get(&i.ino).copied().unwrap_or(0);
            match i.kind {
                Kind::Dir => {
                    if !self.dirs.contains_key(&i.ino) {
                        out.push(p("tree", format!("directory #{} has no entry table", i.ino)));
                    }
                    let want = 2 + subdirs.get(&i.ino).copied().unwrap_or(0);
                    if i.nlink != want {
                        out.push(p("nlink", format!("directory {} has nlink {}, expected {want}", self.path_of(i.ino), i.nlink)));
                    }
                    if tenancy::is_fs_root(i.ino) {
                        if i.parent != i.ino || n != 0 {
                            out.push(p("tree", format!("filesystem root #{} has parent #{} and {n} links", i.ino, i.parent)));
                        }
                    } else if n != 1 {
                        out.push(p("tree", format!("directory #{} is linked {n} times", i.ino)));
                    }
                }
                kind => {
                    // Files and special files (symlinks, devices, FIFOs,
                    // sockets). nlink 0 with no name is an orphan: unlinked
                    // while open, kept until `Reap` (posixfs). Not an error,
                    // but offline nobody has it open: its space is held for
                    // nothing until a client reaps it.
                    if n == 0 && i.nlink == 0 && self.is_flog(i.ino) {
                        // A file log: hidden by design (check_file_logs).
                    } else if n == 0 && i.nlink == 0 {
                        out.push(p("orphan-inode", format!("#{} ({kind:?}, {} bytes) is unlinked, waiting for Reap", i.ino, i.size)));
                    } else if n == 0 {
                        out.push(p("unreachable", format!("inode #{} ({kind:?}) is in no directory but has nlink {}", i.ino, i.nlink)));
                    } else if i.nlink != n {
                        out.push(p("nlink", format!("{} has nlink {}, but {n} directory entries", self.path_of(i.ino), i.nlink)));
                    }
                }
            }
            self.check_kind(i, out);
        }
        // Reachability (directories by parent chain, up to their filesystem's root).
        for i in self.inodes.values().filter(|i| i.kind == Kind::Dir) {
            let root = tenancy::fs_root(tenancy::fs_of(i.ino));
            let mut cur = i.ino;
            let mut steps = 0;
            while cur != root && steps < 4096 {
                match self.inodes.get(&cur) {
                    Some(d) => cur = d.parent,
                    None => break,
                }
                steps += 1;
            }
            if cur != root {
                out.push(p("unreachable", format!("directory #{} is not reachable from its filesystem's root", i.ino)));
            }
        }
    }

    /// What each kind of inode may carry: data (layout, stripes, segment
    /// log, write-ahead log) only for regular files, a link target only for
    /// symlinks.
    fn check_kind(&self, i: &Inode, out: &mut Vec<Problem>) {
        let path = || self.path_of(i.ino);
        let has_data = self.maps.get(&i.ino).is_some_and(|m| !m.is_empty()) || i.seg.is_some() || i.wal.is_some();
        match i.kind {
            Kind::File => {
                if i.layout.is_none() {
                    out.push(p("layout", format!("file {} has no layout", path())));
                }
                if i.posix.target.is_some() {
                    out.push(p("kind", format!("file {} has a symlink target", path())));
                }
            }
            Kind::Symlink => match &i.posix.target {
                Some(t) if !t.is_empty() => {
                    if i.size != 0 && i.size != t.len() as u64 {
                        out.push(p("kind", format!("symlink {} has size {} for a {}-byte target", path(), i.size, t.len())));
                    }
                }
                _ => out.push(p("kind", format!("symlink {} has no target", path()))),
            },
            Kind::Dir | Kind::Fifo | Kind::Socket | Kind::CharDev | Kind::BlockDev => {
                if i.posix.target.is_some() {
                    out.push(p("kind", format!("{:?} {} has a symlink target", i.kind, path())));
                }
            }
        }
        if i.kind != Kind::File && has_data {
            out.push(p("kind", format!("{:?} {} has file data (stripes, segments or a log)", i.kind, path())));
        }
        if i.kind != Kind::File && self.snaps.get(&i.ino).is_some_and(|s| !s.is_empty()) {
            out.push(p("kind", format!("{:?} {} has snapshots", i.kind, path())));
        }
    }

    /// Tenants, filesystems, credentials, per-filesystem inode counters
    /// and quota usage.
    fn check_tenancy(&self, out: &mut Vec<Problem>) {
        let t = &self.tenancy;
        for f in t.filesystems.values() {
            if !t.tenants.contains_key(&f.tenant) {
                out.push(p("tenancy", format!("filesystem {} ({}) belongs to tenant {}, which doesn't exist", f.id, f.name, f.tenant)));
            }
            match self.inodes.get(&tenancy::fs_root(f.id)) {
                Some(r) if r.kind == Kind::Dir => {}
                _ => out.push(p("tenancy", format!("filesystem {} ({}) has no root directory", f.id, f.name))),
            }
        }
        for c in t.credentials.values() {
            if !t.tenants.contains_key(&c.tenant) {
                out.push(p("tenancy", format!("credential {} ({}) belongs to tenant {}, which doesn't exist", c.id, c.name, c.tenant)));
            }
        }
        let ids = |what: &str, next: u32, max: Option<u32>, out: &mut Vec<Problem>| {
            if let Some(m) = max.filter(|&m| m >= next && m != 0) {
                out.push(p("ids", format!("{what} id {m} is not below the next {what} id {next}")));
            }
        };
        ids("tenant", t.next_tenant, t.tenants.keys().next_back().copied(), out);
        ids("filesystem", t.next_fs, t.filesystems.keys().next_back().copied(), out);
        ids("credential", t.next_cred, t.credentials.keys().next_back().copied(), out);

        // Inode numbers: within a known filesystem, below its counter.
        let mut highest: BTreeMap<u32, u64> = BTreeMap::new();
        for &ino in self.inodes.keys() {
            let fs = tenancy::fs_of(ino);
            if !t.filesystems.contains_key(&fs) {
                out.push(p("tenancy", format!("inode #{ino} is in filesystem {fs}, which doesn't exist")));
            }
            let h = highest.entry(fs).or_default();
            *h = (*h).max(ino);
        }
        for (fs, ino) in highest {
            let next = if fs == tenancy::DEFAULT_FS {
                self.next_ino
            } else {
                (fs as u64) << tenancy::FS_SHIFT | self.fs_next.get(&fs).copied().unwrap_or(2)
            };
            if ino >= next {
                out.push(p("ids", format!("inode #{ino} is not below filesystem {fs}'s next inode number {next}")));
            }
        }

        // Usage is kept incrementally op by op; recount it from the inodes.
        // File logs are hidden and not charged (FlogCreate doesn't count
        // them); their blocks are charged to the packed files.
        let mut fresh = Tenancy::default();
        for i in self.inodes.values().filter(|i| !self.is_flog(i.ino)) {
            fresh.account(i.ino, None, Some(acct(i)));
        }
        let fs_ids: BTreeSet<u32> = t.usage.keys().chain(fresh.usage.keys()).copied().collect();
        for fs in fs_ids {
            let (have, want) = (t.fs_usage(fs), fresh.fs_usage(fs));
            if have != want {
                out.push(p(
                    "usage",
                    format!("filesystem {fs}: usage counted {} inodes / {} bytes, recount gives {} / {}", have.inodes, have.bytes, want.inodes, want.bytes),
                ));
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

    /// File logs (hidden segment logs that hold packed files' blocks) and
    /// packed files' block maps (fs/files.rs).
    fn check_file_logs(&self, out: &mut Vec<Problem>) {
        use super::files::{FExt, BLOCK_BYTES};
        let state = self.files.state();
        for &log in &state.flogs {
            let Some(i) = self.inodes.get(&log) else {
                out.push(p("file-log", format!("file log #{log} has no inode")));
                continue;
            };
            if i.kind != Kind::File || i.seg.is_none() || i.layout.is_none() || i.wal.is_some() {
                out.push(p("file-log", format!("file log #{log} is not a file with a segment log and a layout")));
            }
            if i.nlink != 0 || self.dirs.values().any(|d| d.values().any(|&c| c == log)) {
                out.push(p("file-log", format!("file log #{log} has a name (nlink {}): it must stay hidden", i.nlink)));
            }
            if self.maps.get(&log).is_some_and(|m| !m.is_empty()) || state.maps.iter().any(|(f, _)| *f == log) {
                out.push(p("file-log", format!("file log #{log} has stripes or a block map of its own")));
            }
        }
        // Every slot a run covers, to find two runs sharing one:
        // (log, epoch, seg) -> [(first slot, end, file, block)].
        let mut slots: BTreeMap<(u64, u64, u64), Vec<(u32, u32, u64, u64)>> = BTreeMap::new();
        for (ino, runs) in &state.maps {
            let Some(i) = self.inodes.get(ino) else {
                out.push(p("orphan-map", format!("block map ({} runs) for deleted inode #{ino}", runs.len())));
                continue;
            };
            let path = || self.path_of(*ino);
            if i.kind != Kind::File {
                out.push(p("file-log", format!("{:?} {} has a block map", i.kind, path())));
            }
            if i.seg.is_some() || i.wal.is_some() || i.origin.is_some() || self.maps.get(ino).is_some_and(|m| !m.is_empty()) {
                out.push(p("file-log", format!("packed file {} also has stripes, a segment log, a WAL or an origin", path())));
            }
            let eof = i.size.div_ceil(BLOCK_BYTES);
            let mut prev_end = 0u64;
            for &(blk, e) in runs {
                let FExt { len, log, epoch, seg, slot } = e;
                let end = blk + len as u64;
                if len == 0 {
                    out.push(p("file-log", format!("{}: empty run at block {blk}", path())));
                }
                if blk < prev_end {
                    out.push(p("file-log", format!("{}: runs overlap at block {blk}", path())));
                }
                prev_end = prev_end.max(end);
                if end > eof {
                    out.push(p("file-log", format!("{}: run at blocks {blk}..{end} is past the end of the file ({} bytes)", path(), i.size)));
                }
                if !state.flogs.contains(&log) {
                    out.push(p("dangling-extent", format!("{}: blocks {blk}..{end} point into #{log}, which is not a file log", path())));
                    continue;
                }
                if crate::tenancy::fs_of(log) != crate::tenancy::fs_of(*ino) {
                    out.push(p("file-log", format!("{}: blocks {blk}..{end} are in another filesystem's file log #{log}", path())));
                }
                let Some(sl) = self.inodes.get(&log).and_then(|l| l.seg.as_ref()) else { continue };
                if sl.nodes(epoch).is_none() {
                    out.push(p("dangling-extent", format!("{}: blocks {blk}..{end} are in epoch {epoch} of file log #{log}, which no longer exists", path())));
                    continue;
                }
                if let Some(last) = sl.sealed(epoch) {
                    if seg == 0 || seg > last {
                        out.push(p("dangling-extent", format!("{}: blocks {blk}..{end} are in segment {epoch}/{seg} of file log #{log}, past its sealed end {last}", path())));
                    }
                }
                slots.entry((log, epoch, seg)).or_default().push((slot, slot.saturating_add(len), *ino, blk));
            }
        }
        for ((log, epoch, seg), mut v) in slots {
            v.sort_unstable();
            for w in v.windows(2) {
                if w[1].0 < w[0].1 {
                    out.push(p(
                        "shared-slot",
                        format!(
                            "file log #{log} segment {epoch}/{seg} slot {}: {} block {} and {} block {} point at the same data",
                            w[1].0,
                            self.path_of(w[0].2),
                            w[0].3,
                            self.path_of(w[1].2),
                            w[1].3
                        ),
                    ));
                }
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
        if !self.flogs().is_empty() {
            needs("file logs", super::files::LEVEL_FILE_SEGS, out);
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

#[cfg(test)]
mod file_log_tests {
    use super::super::files::{FExt, LEVEL_FILE_SEGS};
    use super::*;

    const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };

    fn run(fs: &mut Fs, op: Op) -> FsResult<Vec<FreedStripe>> {
        let op = fs.resolve_ids(op);
        fs.check(&op)?;
        Ok(fs.apply(&op))
    }
    fn kinds(fs: &Fs) -> Vec<String> {
        fs.fsck().into_iter().map(|p| format!("{}: {}", p.kind, p.detail)).collect()
    }
    fn ext(log: u64, epoch: u64, seg: u64, slot: u32, len: u32) -> FExt {
        FExt { len, log, epoch, seg, slot }
    }

    /// A file log with a sealed epoch (segments 1..=4) and a newest one,
    /// and two packed files.
    fn setup() -> (Fs, u64, u64, u64) {
        let mut fs = Fs::new();
        run(&mut fs, Op::SetLevel { level: MAX_LEVEL }).unwrap();
        assert!(MAX_LEVEL >= LEVEL_FILE_SEGS);
        for id in 0..6 {
            run(&mut fs, Op::AddNode { id, url: format!("http://n{id}") }).unwrap();
        }
        let log = fs.next_ino();
        run(&mut fs, Op::FlogCreate { ino: ALLOCATE, layout: L, fs: 0, crypt: None }).unwrap();
        run(&mut fs, Op::EpochStart { ino: log, nodes: (0..6).collect(), seal: None, fence: None, key_gen: None }).unwrap();
        run(&mut fs, Op::EpochStart { ino: log, nodes: (0..6).collect(), seal: Some((1, 4)), fence: None, key_gen: None }).unwrap();
        let mut files = vec![];
        for name in ["a", "b"] {
            let f = fs.next_ino();
            run(&mut fs, Op::Create { parent: ROOT, name: name.into(), ino: f, mode: 0o644, now: 1, layout: L }).unwrap();
            files.push(f);
        }
        let (a, b) = (files[0], files[1]);
        run(&mut fs, Op::FileWrite { ino: a, log, exts: vec![(0, ext(log, 1, 2, 0, 8))], size: Some(8 * 4096), now: 2 }).unwrap();
        run(&mut fs, Op::FileWrite { ino: b, log, exts: vec![(0, ext(log, 2, 1, 0, 3))], size: Some(3 * 4096), now: 2 }).unwrap();
        (fs, log, a, b)
    }

    #[test]
    fn a_healthy_file_log_is_clean() {
        let (fs, log, a, _) = setup();
        assert!(fs.is_flog(log) && fs.is_packed(a));
        // The hidden file log is not an orphan.
        assert_eq!(kinds(&fs), Vec::<String>::new());
        assert_eq!(Fs::restore(fs.snapshot()).fsck(), vec![], "same after a snapshot round trip");
    }

    #[test]
    fn damaged_block_maps_are_found() {
        let (mut fs, log, a, b) = setup();
        // b's run now overlaps a's slots (a cleaner or write bug), and a has
        // a run in a segment past the sealed end, one in a freed epoch, and
        // one past EOF.
        let mut st = fs.files.state();
        for (ino, runs) in st.maps.iter_mut() {
            if *ino == b {
                runs[0].1 = ext(log, 1, 2, 4, 3);
            }
            if *ino == a {
                runs.push((8, ext(log, 1, 9, 0, 1)));
                runs.push((9, ext(log, 7, 1, 0, 1)));
                runs.push((40, ext(log, 2, 1, 5, 1)));
            }
        }
        fs.inodes.get_mut(&a).unwrap().size = 10 * 4096;
        // A block map left behind by a deleted inode.
        st.maps.push((999_999, vec![(0, ext(log, 2, 1, 9, 1))]));
        fs.files = super::super::files::Files::restore(st);
        let k = kinds(&fs);
        for want in [
            "shared-slot: file log",
            "dangling-extent: /a: blocks 8..9 are in segment 1/9",
            "dangling-extent: /a: blocks 9..10 are in epoch 7",
            "file-log: /a: run at blocks 40..41 is past the end",
            "orphan-map: block map (1 runs) for deleted inode #999999",
        ] {
            assert!(k.iter().any(|x| x.starts_with(want)), "{want:?} not in {k:#?}");
        }
    }

    #[test]
    fn a_named_file_log_is_found() {
        let (mut fs, log, _, _) = setup();
        fs.dirs.get_mut(&ROOT).unwrap().insert("log".into(), log);
        fs.inodes.get_mut(&log).unwrap().nlink = 1;
        let k = kinds(&fs);
        assert!(k.iter().any(|x| x.starts_with(&format!("file-log: file log #{log} has a name"))), "{k:#?}");
    }
}
