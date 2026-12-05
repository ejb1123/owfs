//! Files on 4 KiB segment logs ("P3", docs/design-posixfs.md §3), cluster
//! level `LEVEL_FILE_SEGS`.
//!
//! A **file log** (flog) is a hidden inode with a segment log, written by one
//! client at a time (its write lease). Clients pack blocks of many files into
//! its segments; each file's block map is a list of extents here:
//!
//! ```text
//! file block run -> FExt { len, log, epoch, seg, slot }   (consecutive slots)
//! ```
//!
//! Derived at apply time (so every replica agrees, never serialized):
//! live blocks per (log, epoch), for picking cleaning victims and refusing to
//! free an epoch something still points into, and a reverse index
//! (log, epoch, seg, slot) -> (file, block) for the cleaner.
//!
//! A file is *packed* once it has extents; an empty file (no stripes, no
//! segment log) becomes packed on its first `FileWrite`, so creating a file
//! costs no extra op. Stripe writes to a packed file are refused, and vice
//! versa.

use super::*;
use crate::tenancy::{fs_of, fs_root};
use std::collections::BTreeSet;

/// Cluster level of the file-log ops (assigned by main, LEVELS.md).
pub const LEVEL_FILE_SEGS: u32 = 18;
/// Encrypted file logs and posix files: `FlogCreate.crypt`, `MkNode.crypt`
/// (assigned by main, LEVELS.md). Below it, encrypted files stay striped
/// and plaintext as before.
pub const LEVEL_FILE_CRYPT: u32 = 21;

/// Most extents a packed file may have; past that (or `BIG_FILE` bytes) the
/// client moves it to its own segment log.
pub const MAX_EXTENTS: usize = 4096;

/// Where a run of a file's blocks lives: `len` consecutive slots of one
/// segment of a file log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FExt {
    pub len: u32,
    pub log: u64,
    pub epoch: u64,
    pub seg: u64,
    pub slot: u32,
}

impl FExt {
    /// The tail of this run starting `n` blocks in.
    pub fn skip(self, n: u32) -> FExt {
        FExt { len: self.len - n, slot: self.slot + n, ..self }
    }
    pub fn take(self, n: u32) -> FExt {
        FExt { len: n, ..self }
    }
}

/// One cleaner move: the run at file block `blk` that is `old` now lives
/// at `new` (same length). Applied only if the file still points at `old`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FMove {
    pub blk: u64,
    pub old: FExt,
    pub new: FExt,
}

/// A live run in a file log (reverse index entry), for the cleaner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveRun {
    pub ino: u64,
    pub blk: u64,
    pub ext: FExt,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Files {
    /// File logs (hidden inodes).
    flogs: BTreeSet<u64>,
    /// Packed files: file block -> run.
    maps: HashMap<u64, BTreeMap<u64, FExt>>,
    /// Derived: live blocks per (log, epoch).
    live: HashMap<(u64, u64), u64>,
    /// Derived: (log, epoch, seg, slot) -> (file, block).
    rev: BTreeMap<(u64, u64, u64, u32), (u64, u64)>,
}

/// Serialized form (in `FsSnapshot`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesState {
    #[serde(default)]
    pub flogs: Vec<u64>,
    #[serde(default)]
    pub maps: Vec<(u64, Vec<(u64, FExt)>)>,
}

impl FilesState {
    pub fn is_empty(&self) -> bool {
        self.flogs.is_empty() && self.maps.is_empty()
    }
}

impl Files {
    pub(crate) fn state(&self) -> FilesState {
        let mut maps: Vec<(u64, Vec<(u64, FExt)>)> = self.maps.iter().map(|(&i, m)| (i, m.iter().map(|(&b, &e)| (b, e)).collect())).collect();
        maps.sort_by_key(|m| m.0);
        FilesState { flogs: self.flogs.iter().copied().collect(), maps }
    }

    pub(crate) fn restore(s: FilesState) -> Self {
        let mut f = Files { flogs: s.flogs.into_iter().collect(), ..Default::default() };
        for (ino, runs) in s.maps {
            for (blk, e) in runs {
                f.add(ino, blk, e);
            }
        }
        f
    }

    fn add(&mut self, ino: u64, blk: u64, e: FExt) {
        self.maps.entry(ino).or_default().insert(blk, e);
        *self.live.entry((e.log, e.epoch)).or_default() += e.len as u64;
        self.rev.insert((e.log, e.epoch, e.seg, e.slot), (ino, blk));
    }

    fn drop_run(&mut self, ino: u64, blk: u64) -> Option<FExt> {
        let e = self.maps.get_mut(&ino)?.remove(&blk)?;
        let k = (e.log, e.epoch);
        if let Some(n) = self.live.get_mut(&k) {
            *n -= e.len as u64;
            if *n == 0 {
                self.live.remove(&k);
            }
        }
        self.rev.remove(&(e.log, e.epoch, e.seg, e.slot));
        if self.maps.get(&ino).is_some_and(|m| m.is_empty()) {
            self.maps.remove(&ino);
        }
        Some(e)
    }

    /// Unmap blocks `[start, end)` of `ino` (splitting runs at the edges).
    fn unmap(&mut self, ino: u64, start: u64, end: u64) {
        let Some(m) = self.maps.get(&ino) else { return };
        // Runs that may overlap: the one starting before `start`, and every
        // one starting inside the range.
        let mut hit: Vec<(u64, FExt)> = m.range(..start).next_back().map(|(&b, &e)| (b, e)).into_iter().collect();
        hit.extend(m.range(start..end).map(|(&b, &e)| (b, e)));
        for (b, e) in hit {
            let run_end = b + e.len as u64;
            if run_end <= start || b >= end {
                continue;
            }
            self.drop_run(ino, b);
            if b < start {
                self.add(ino, b, e.take((start - b) as u32));
            }
            if run_end > end {
                self.add(ino, end, e.skip((end - b) as u32));
            }
        }
    }

    fn drop_file(&mut self, ino: u64) {
        let blks: Vec<u64> = self.maps.get(&ino).map(|m| m.keys().copied().collect()).unwrap_or_default();
        for b in blks {
            self.drop_run(ino, b);
        }
    }

    pub(crate) fn is_packed(&self, ino: u64) -> bool {
        self.maps.contains_key(&ino)
    }
}

impl Fs {
    /// A packed file's extents (file block, run), in order.
    pub fn file_map(&self, ino: u64) -> FsResult<Vec<(u64, FExt)>> {
        self.get(ino)?;
        Ok(self.files.maps.get(&ino).map(|m| m.iter().map(|(&b, &e)| (b, e)).collect()).unwrap_or_default())
    }

    /// Every file log.
    pub fn flogs(&self) -> Vec<u64> {
        self.files.flogs.iter().copied().collect()
    }

    pub fn is_flog(&self, ino: u64) -> bool {
        self.files.flogs.contains(&ino)
    }

    /// Live blocks per epoch of a file log.
    pub fn flog_usage(&self, log: u64) -> Vec<(u64, u64)> {
        let mut v: Vec<(u64, u64)> = self.files.live.iter().filter(|((l, _), _)| *l == log).map(|(&(_, e), &n)| (e, n)).collect();
        v.sort();
        v
    }

    /// Live runs in one epoch of a file log (the cleaner copies them out).
    pub fn flog_live(&self, log: u64, epoch: u64) -> Vec<LiveRun> {
        self.files
            .rev
            .range((log, epoch, 0, 0)..=(log, epoch, u64::MAX, u32::MAX))
            .map(|(_, &(ino, blk))| LiveRun { ino, blk, ext: self.files.maps[&ino][&blk] })
            .collect()
    }

    /// Is `ino` a packed file (data in file logs)?
    pub fn is_packed(&self, ino: u64) -> bool {
        self.files.is_packed(ino)
    }

    /// The file's data went (unlink of the last link, reap, replace).
    pub(super) fn drop_file_data(&mut self, ino: u64) {
        self.files.drop_file(ino);
    }

    /// Truncate: blocks wholly at or past `size` go.
    pub(super) fn truncate_file_data(&mut self, ino: u64, size: u64) {
        if self.files.is_packed(ino) {
            self.files.unmap(ino, size.div_ceil(BLOCK_BYTES), u64::MAX);
        }
    }

    /// Does filesystem `fs` encrypt new files (`FsCrypt.encrypt_new`)?
    pub(super) fn fs_encrypts_new(&self, fs: u32) -> bool {
        self.tenancy.filesystems.get(&fs).and_then(|f| f.crypt.as_ref()).is_some_and(|c| c.encrypt_new)
    }

    pub(super) fn check_files(&self, op: &Op) -> FsResult<()> {
        match op {
            Op::FlogCreate { ino, layout, fs, crypt } => {
                // The filesystem must exist (its root does) and the inode
                // number come from it.
                self.get(fs_root(*fs))?;
                self.check_new_ino(fs_root(*fs), *ino)?;
                if layout.data == 0 {
                    return Err(FsError::Invalid);
                }
                if let Some(c) = crypt {
                    if self.level < LEVEL_FILE_CRYPT {
                        return Err(FsError::NotSupported);
                    }
                    if !c.valid() {
                        return Err(FsError::Invalid);
                    }
                }
            }
            Op::FileWrite { ino, log, exts, .. } => {
                let i = self.get(*ino)?;
                if i.kind != Kind::File {
                    return Err(FsError::IsDir);
                }
                // Only an empty or already packed file: never one with
                // stripes, a log of its own, a WAL or a clone origin.
                if i.seg.is_some() || i.wal.is_some() || i.origin.is_some() || self.maps.get(ino).is_some_and(|m| !m.is_empty()) {
                    return Err(FsError::Invalid);
                }
                // An encrypted file, or any file of a filesystem that
                // encrypts new files, only goes into an encrypted log
                // (`LEVEL_FILE_CRYPT`; below it file logs are plaintext,
                // and such files stay striped).
                if i.crypt.is_some() || self.fs_encrypts_new(fs_of(*ino)) {
                    let log_encrypted = self.inodes.get(log).is_some_and(|l| l.crypt.is_some());
                    if self.level < LEVEL_FILE_CRYPT || !log_encrypted {
                        return Err(FsError::Invalid);
                    }
                }
                self.check_runs(Some(*ino), *log, exts.iter().map(|(_, e)| e))?;
                let mut runs: Vec<(u64, u64)> = exts.iter().map(|(b, e)| (*b, *b + e.len as u64)).collect();
                runs.sort();
                if runs.windows(2).any(|w| w[0].1 > w[1].0) || exts.len() > MAX_EXTENTS {
                    return Err(FsError::Invalid);
                }
            }
            Op::FilePunch { ino, len, .. } => {
                if self.get(*ino)?.kind != Kind::File || *len == 0 {
                    return Err(FsError::Invalid);
                }
            }
            Op::FileRelocate { ino, log, moves } => {
                self.get(*ino)?;
                self.check_runs(Some(*ino), *log, moves.iter().map(|m| &m.new))?;
                if moves.iter().any(|m| m.old.len != m.new.len) {
                    return Err(FsError::Invalid);
                }
            }
            _ => unreachable!("not a file-log op"),
        }
        Ok(())
    }

    /// Runs must point into existing epochs of an existing file log (a
    /// writer that lost its lease can't point into a freed epoch).
    fn check_runs<'a>(&self, file: Option<u64>, log: u64, runs: impl Iterator<Item = &'a FExt>) -> FsResult<()> {
        if !self.files.flogs.contains(&log) {
            return Err(FsError::Invalid);
        }
        // A file log holds one filesystem's data only (tenant isolation).
        if let Some(i) = file {
            if fs_of(i) != fs_of(log) {
                return Err(FsError::CrossDevice);
            }
        }
        let seg = self.get(log)?.seg.as_ref().ok_or(FsError::Invalid)?;
        for e in runs {
            if e.len == 0 || e.log != log {
                return Err(FsError::Invalid);
            }
            if seg.nodes(e.epoch).is_none() {
                return Err(FsError::Stale);
            }
        }
        Ok(())
    }

    pub(super) fn apply_files(&mut self, op: &Op) -> Vec<FreedStripe> {
        match op.clone() {
            Op::FlogCreate { ino, layout, crypt, .. } => {
                self.inodes.insert(
                    ino,
                    Inode {
                        ino,
                        kind: Kind::File,
                        mode: 0o600,
                        size: 0,
                        mtime_ns: 0,
                        ctime_ns: 0,
                        nlink: 0,
                        parent: 0,
                        layout: Some(layout),
                        origin: None,
                        wal: None,
                        seg: Some(SegLog::default()),
                        posix: Posix::default(),
                        lease_gen: 0,
                        lease_holder: String::new(),
                        crypt,
                        tier: None,
                    },
                );
                self.files.flogs.insert(ino);
                self.note_ino(ino);
            }
            Op::FileWrite { ino, exts, size, now, .. } => {
                for (blk, e) in exts {
                    self.files.unmap(ino, blk, blk + e.len as u64);
                    self.files.add(ino, blk, e);
                }
                // `size` only extends: two clients writing disjoint ranges
                // must not cut each other off. Shrinking is a truncate
                // (SetAttrs), which also drops the extents beyond.
                let i = self.inodes.get_mut(&ino).unwrap();
                if let Some(s) = size {
                    i.size = i.size.max(s);
                }
                i.mtime_ns = now;
                i.ctime_ns = now;
            }
            Op::FilePunch { ino, start, len, now } => {
                self.files.unmap(ino, start, start.saturating_add(len));
                let i = self.inodes.get_mut(&ino).unwrap();
                i.mtime_ns = now;
                i.ctime_ns = now;
            }
            Op::FileRelocate { ino, moves, .. } => {
                for m in moves {
                    // Only where the file still points exactly at `old`.
                    if self.files.maps.get(&ino).and_then(|f| f.get(&m.blk)) == Some(&m.old) {
                        self.files.drop_run(ino, m.blk);
                        self.files.add(ino, m.blk, m.new);
                    }
                }
            }
            _ => unreachable!("not a file-log op"),
        }
        vec![]
    }
}

/// File data is addressed in 4 KiB blocks.
pub const BLOCK_BYTES: u64 = 4096;

#[cfg(test)]
mod tests {
    use super::*;

    const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };

    fn run(fs: &mut Fs, op: Op) -> FsResult<Vec<FreedStripe>> {
        let op = fs.resolve_ids(op);
        fs.check(&op)?;
        Ok(fs.apply(&op))
    }

    /// A namespace at the newest level with 6 nodes, a file log with one
    /// epoch, and an empty file.
    fn setup() -> (Fs, u64, u64) {
        let mut fs = Fs::new();
        run(&mut fs, Op::SetLevel { level: MAX_LEVEL }).unwrap();
        for id in 0..6 {
            run(&mut fs, Op::AddNode { id, url: format!("http://n{id}") }).unwrap();
        }
        let log = fs.next_ino();
        run(&mut fs, Op::FlogCreate { ino: ALLOCATE, layout: L, fs: 0, crypt: None }).unwrap();
        run(&mut fs, Op::EpochStart { ino: log, nodes: (0..6).collect(), seal: None, fence: None, key_gen: None }).unwrap();
        let f = fs.next_ino();
        run(&mut fs, Op::Create { parent: ROOT, name: "f".into(), ino: f, mode: 0o644, now: 1, layout: L }).unwrap();
        (fs, log, f)
    }
    fn ext(log: u64, epoch: u64, seg: u64, slot: u32, len: u32) -> FExt {
        FExt { len, log, epoch, seg, slot }
    }

    #[test]
    fn writes_overwrite_and_split_runs() {
        let (mut fs, log, f) = setup();
        assert!(!fs.is_packed(f));
        run(&mut fs, Op::FileWrite { ino: f, log, exts: vec![(0, ext(log, 1, 1, 1, 10))], size: Some(40960), now: 5 }).unwrap();
        assert!(fs.is_packed(f));
        assert_eq!(fs.get(f).unwrap().size, 40960);
        assert_eq!(fs.flog_usage(log), vec![(1, 10)]);
        // Overwrite blocks 3..5 from a later segment: the old run splits.
        // (A smaller size from a writer of a lower range doesn't shrink it.)
        run(&mut fs, Op::FileWrite { ino: f, log, exts: vec![(3, ext(log, 1, 2, 7, 2))], size: Some(5 * 4096), now: 6 }).unwrap();
        assert_eq!(fs.get(f).unwrap().size, 40960);
        assert_eq!(
            fs.file_map(f).unwrap(),
            vec![(0, ext(log, 1, 1, 1, 3)), (3, ext(log, 1, 2, 7, 2)), (5, ext(log, 1, 1, 6, 5))]
        );
        assert_eq!(fs.flog_usage(log), vec![(1, 10)], "2 blocks died, 2 new ones live");
        // Punch a hole, then truncate.
        run(&mut fs, Op::FilePunch { ino: f, start: 4, len: 2, now: 7 }).unwrap();
        assert_eq!(fs.flog_usage(log), vec![(1, 8)]);
        run(&mut fs, Op::SetAttr { ino: f, size: Some(4096 * 2 + 1), mode: None, mtime_ns: None, now: 8 }).unwrap();
        assert_eq!(fs.file_map(f).unwrap(), vec![(0, ext(log, 1, 1, 1, 3))]);
        // Stripe writes to a packed file are refused.
        let r = run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![], size: None, now: 9, wal: None, fence: None });
        assert_eq!(r, Err(FsError::Invalid));
    }

    #[test]
    fn writes_must_point_into_live_epochs() {
        let (mut fs, log, f) = setup();
        let r = run(&mut fs, Op::FileWrite { ino: f, log, exts: vec![(0, ext(log, 9, 1, 1, 1))], size: None, now: 1 });
        assert_eq!(r, Err(FsError::Stale), "unknown epoch");
        let r = run(&mut fs, Op::FileWrite { ino: f, log: f, exts: vec![(0, ext(f, 1, 1, 1, 1))], size: None, now: 1 });
        assert_eq!(r, Err(FsError::Invalid), "not a file log");
        let r = run(&mut fs, Op::FileWrite { ino: f, log, exts: vec![(0, ext(log, 1, 1, 1, 4)), (2, ext(log, 1, 1, 9, 1))], size: None, now: 1 });
        assert_eq!(r, Err(FsError::Invalid), "overlapping runs");
    }

    #[test]
    fn cleaner_relocates_and_frees_epochs() {
        let (mut fs, log, f) = setup();
        run(&mut fs, Op::FileWrite { ino: f, log, exts: vec![(0, ext(log, 1, 1, 1, 4))], size: Some(16384), now: 1 }).unwrap();
        run(&mut fs, Op::EpochStart { ino: log, nodes: (0..6).collect(), seal: Some((1, 1)), fence: None, key_gen: None }).unwrap();
        assert_eq!(fs.flog_live(log, 1), vec![LiveRun { ino: f, blk: 0, ext: ext(log, 1, 1, 1, 4) }]);
        assert_eq!(run(&mut fs, Op::EpochFree { ino: log, epoch: 1 }), Err(FsError::Busy), "still live");
        // Meanwhile the file rewrote block 0: that part of the move is skipped.
        run(&mut fs, Op::FileWrite { ino: f, log, exts: vec![(0, ext(log, 2, 1, 1, 1))], size: None, now: 2 }).unwrap();
        let moves = vec![
            FMove { blk: 0, old: ext(log, 1, 1, 1, 4), new: ext(log, 2, 2, 1, 4) },
            FMove { blk: 1, old: ext(log, 1, 1, 2, 3), new: ext(log, 2, 2, 5, 3) },
        ];
        run(&mut fs, Op::FileRelocate { ino: f, log, moves }).unwrap();
        assert_eq!(fs.file_map(f).unwrap(), vec![(0, ext(log, 2, 1, 1, 1)), (1, ext(log, 2, 2, 5, 3))]);
        assert!(fs.flog_live(log, 1).is_empty());
        run(&mut fs, Op::EpochFree { ino: log, epoch: 1 }).unwrap();
    }

    #[test]
    fn unlink_frees_and_snapshot_round_trips() {
        let (mut fs, log, f) = setup();
        run(&mut fs, Op::FileWrite { ino: f, log, exts: vec![(0, ext(log, 1, 1, 1, 4)), (10, ext(log, 1, 1, 5, 2))], size: Some(12 * 4096), now: 1 }).unwrap();
        let json = serde_json::to_string(&fs.snapshot()).unwrap();
        let back = Fs::restore(serde_json::from_str(&json).unwrap());
        assert_eq!(back.file_map(f).unwrap(), fs.file_map(f).unwrap());
        assert_eq!(back.flog_usage(log), vec![(1, 6)]);
        assert_eq!(back.flogs(), vec![log]);
        assert!(!back.orphans().contains(&log), "a file log is not an orphan");
        run(&mut fs, Op::Unlink { parent: ROOT, name: "f".into(), now: 2 }).unwrap();
        assert!(fs.flog_usage(log).is_empty());
    }

    fn derived() -> VolCrypt {
        let k = VolKey { gen: 1, provider: "fs-derived".into(), kek: "0/1".into(), wrapped: "ZGVyaXZlZA==".into() };
        VolCrypt { fmt: 1, cipher: "aes-256-xts".into(), keys: vec![k] }
    }
    fn mk(name: &str, kind: Kind, crypt: Option<VolCrypt>) -> Op {
        let layout = (kind == Kind::File).then_some(L);
        Op::MkNode { parent: ROOT, name: name.into(), ino: ALLOCATE, kind, mode: 0o644, umask: 0, uid: 0, gid: 0, rdev: 0, target: None, now: 1, layout, crypt }
    }
    fn encrypt_fs0(fs: &mut Fs) {
        let key = crate::tenancy::FsKey { gen: 1, provider: "file".into(), kek: "m1".into(), wrapped: "d3JhcHBlZA==".into(), retired: false };
        let crypt = crate::tenancy::FsCrypt { fmt: crate::tenancy::FS_CRYPT_FMT, keys: vec![key], encrypt_new: true };
        run(fs, Op::FsSetKeys { id: 0, expect_gens: vec![], crypt: Some(crypt) }).unwrap();
    }

    /// `LEVEL_FILE_CRYPT`: in a filesystem that encrypts new files, regular
    /// files are created with keys and packed only into encrypted logs.
    #[test]
    fn encrypting_filesystem_needs_keys_and_encrypted_logs() {
        let (mut fs, plain_log, old) = setup();
        encrypt_fs0(&mut fs);
        assert_eq!(run(&mut fs, mk("p", Kind::File, None)).map(|_| ()), Err(FsError::Invalid), "a new file without keys");
        assert_eq!(run(&mut fs, mk("d", Kind::Dir, Some(derived()))).map(|_| ()), Err(FsError::Invalid), "keys on a directory");
        run(&mut fs, mk("d", Kind::Dir, None)).unwrap();
        let p = fs.next_ino();
        run(&mut fs, mk("p", Kind::File, Some(derived()))).unwrap();
        assert_eq!(fs.get(p).unwrap().crypt, Some(derived()));
        // Not into a plaintext log: neither the new encrypted file nor the
        // old plaintext one (the filesystem encrypts now).
        for f in [p, old] {
            let r = run(&mut fs, Op::FileWrite { ino: f, log: plain_log, exts: vec![(0, ext(plain_log, 1, 1, 1, 1))], size: Some(4096), now: 2 });
            assert_eq!(r, Err(FsError::Invalid), "file {f} into a plaintext log");
        }
        // An encrypted log: its epochs carry a key generation.
        let log = fs.next_ino();
        run(&mut fs, Op::FlogCreate { ino: ALLOCATE, layout: L, fs: 0, crypt: Some(derived()) }).unwrap();
        let start = |key_gen| Op::EpochStart { ino: log, nodes: (0..6).collect(), seal: None, fence: None, key_gen };
        assert_eq!(run(&mut fs, start(None)).map(|_| ()), Err(FsError::Invalid), "an encrypted log's epoch names its key");
        run(&mut fs, start(Some(1))).unwrap();
        for f in [p, old] {
            run(&mut fs, Op::FileWrite { ino: f, log, exts: vec![(0, ext(log, 1, 1, 1, 1))], size: Some(4096), now: 3 }).unwrap();
        }
        let back = Fs::restore(serde_json::from_str(&serde_json::to_string(&fs.snapshot()).unwrap()).unwrap());
        assert_eq!(back.get(log).unwrap().crypt, Some(derived()));
        assert_eq!(back.get(p).unwrap().crypt, Some(derived()));
    }

    /// Below `LEVEL_FILE_CRYPT`: keys on creates are refused and files of
    /// encrypting filesystems are created (and stay striped) as before.
    #[test]
    fn file_crypt_needs_its_level() {
        let mut fs = Fs::new();
        run(&mut fs, Op::SetLevel { level: LEVEL_FILE_CRYPT - 1 }).unwrap();
        encrypt_fs0(&mut fs);
        let r = run(&mut fs, Op::FlogCreate { ino: ALLOCATE, layout: L, fs: 0, crypt: Some(derived()) });
        assert_eq!(r.map(|_| ()), Err(FsError::NotSupported));
        assert_eq!(run(&mut fs, mk("e", Kind::File, Some(derived()))).map(|_| ()), Err(FsError::NotSupported));
        let f = fs.next_ino();
        run(&mut fs, mk("f", Kind::File, None)).unwrap();
        assert!(fs.get(f).unwrap().crypt.is_none());
    }
}
