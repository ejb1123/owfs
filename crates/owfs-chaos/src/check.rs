//! Operation history and the checker for block volumes.
//!
//! The volume is a set of independent 4 KiB registers (blocks). Every block
//! is written by one worker at a time, so its versions are totally ordered
//! (version n+1 is invoked only after version n completed or was abandoned).
//! Block content is self-describing (see [`encode`]), so a read tells us
//! exactly which write it saw, and torn or misplaced data is caught.
//!
//! Rules (design-chaos.md):
//! - integrity: valid magic/CRC and the right (volume, block); or all zero;
//! - no phantom: the version's write was invoked before the read completed;
//! - durability: >= the block's floor (highest version acknowledged before a
//!   successful flush was invoked, or acknowledged with FUA) as of the
//!   read's invocation (readers: as of a bounded staleness window);
//! - writer linearizable: a read through the writer session returns >= the
//!   last version that session acknowledged before the read;
//! - monotonic per session.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const BLOCK: usize = 4096;
const MAGIC: u32 = 0x4843_574f; // "OWCH"

/// Microseconds since the history began.
pub type Ts = u64;

/// Block content for (volume, block, version, writer session).
pub fn encode(vol: u32, block: u64, version: u64, session: u32) -> Vec<u8> {
    let mut b = vec![0u8; BLOCK];
    b[0..4].copy_from_slice(&MAGIC.to_le_bytes());
    b[4..8].copy_from_slice(&vol.to_le_bytes());
    b[8..16].copy_from_slice(&block.to_le_bytes());
    b[16..24].copy_from_slice(&version.to_le_bytes());
    b[24..28].copy_from_slice(&session.to_le_bytes());
    let mut x = block.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ version.wrapping_mul(0xD6E8_FEB8_6659_FD93) | 1;
    for chunk in b[28..BLOCK - 4].chunks_mut(8) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        chunk.copy_from_slice(&x.to_le_bytes()[..chunk.len()]);
    }
    let crc = crc32c::crc32c(&b[..BLOCK - 4]);
    b[BLOCK - 4..].copy_from_slice(&crc.to_le_bytes());
    b
}

/// What a read of one block saw.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Seen {
    /// All zero: never written, or zeroed.
    Zero,
    Version { version: u64, session: u32 },
    /// Neither zero nor a valid block for this place.
    Corrupt,
}

pub fn decode(vol: u32, block: u64, b: &[u8]) -> Seen {
    if b.iter().all(|&x| x == 0) {
        return Seen::Zero;
    }
    if b.len() != BLOCK {
        return Seen::Corrupt;
    }
    let u32_at = |o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
    let u64_at = |o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
    if u32_at(0) != MAGIC || u32_at(BLOCK - 4) != crc32c::crc32c(&b[..BLOCK - 4]) || u32_at(4) != vol || u64_at(8) != block {
        return Seen::Corrupt;
    }
    Seen::Version { version: u64_at(16), session: u32_at(24) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Ok,
    /// Unknown: error, timeout or abandoned. May or may not have happened.
    Info,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    /// `zero`: a WRITE_ZEROES of the block (content all zero).
    Write { block: u64, version: u64, fua: bool, zero: bool },
    Read { block: u64, seen: Option<Seen> },
    Flush,
    /// The session crashed (abandoned without close).
    Crash,
    /// A nemesis action, for the record.
    Nemesis { what: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Event {
    pub vol: u32,
    pub session: u32,
    /// Readers never write; the writer's linearizability rule applies to it.
    pub writer: bool,
    pub op: Op,
    pub invoke: Ts,
    pub complete: Option<Ts>,
    pub outcome: Option<Outcome>,
    pub error: Option<String>,
}

/// Append-only history shared by all workers.
pub struct History {
    base: Instant,
    events: Mutex<Vec<Event>>,
}

impl Default for History {
    fn default() -> Self {
        Self::new()
    }
}

impl History {
    pub fn new() -> Self {
        Self { base: Instant::now(), events: Mutex::new(Vec::new()) }
    }

    pub fn now(&self) -> Ts {
        self.base.elapsed().as_micros() as Ts
    }

    pub fn ts(&self, t: Instant) -> Ts {
        t.saturating_duration_since(self.base).as_micros() as Ts
    }

    /// Record an invocation; returns its index for [`History::complete`].
    pub fn invoke(&self, vol: u32, session: u32, writer: bool, op: Op) -> usize {
        let mut e = self.events.lock().unwrap();
        e.push(Event { vol, session, writer, op, invoke: self.now(), complete: None, outcome: None, error: None });
        e.len() - 1
    }

    pub fn complete(&self, i: usize, outcome: Outcome, error: Option<String>, seen: Option<Seen>) {
        let now = self.now();
        let mut e = self.events.lock().unwrap();
        let ev = &mut e[i];
        ev.complete = Some(now);
        ev.outcome = Some(outcome);
        ev.error = error;
        if let (Op::Read { seen: s, .. }, Some(x)) = (&mut ev.op, seen) {
            *s = Some(x);
        }
    }

    pub fn note(&self, what: impl Into<String>) {
        let i = self.invoke(u32::MAX, 0, false, Op::Nemesis { what: what.into() });
        self.complete(i, Outcome::Ok, None, None);
    }

    pub fn events(&self) -> Vec<Event> {
        self.events.lock().unwrap().clone()
    }

    /// Read back a history written by [`History::dump`].
    pub fn load(path: &std::path::Path) -> std::io::Result<Vec<Event>> {
        use std::io::BufRead;
        let f = std::io::BufReader::new(std::fs::File::open(path)?);
        f.lines().filter(|l| !matches!(l, Ok(l) if l.is_empty())).map(|l| Ok(serde_json::from_str(&l?)?)).collect()
    }

    /// One JSON object per line.
    pub fn dump(&self, path: &std::path::Path) -> std::io::Result<()> {
        use std::io::Write;
        let mut f = std::io::BufWriter::new(std::fs::File::create(path)?);
        for e in self.events() {
            serde_json::to_writer(&mut f, &e)?;
            f.write_all(b"\n")?;
        }
        f.flush()
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Violation {
    pub vol: u32,
    pub block: u64,
    pub session: u32,
    /// The read came from the writer session (else a reader, which may lag).
    pub writer: bool,
    pub read_invoke: Ts,
    pub read_complete: Ts,
    pub seen: Seen,
    pub rule: &'static str,
    pub detail: String,
}

#[derive(Debug, Default, Serialize)]
pub struct Report {
    pub writes_ok: usize,
    pub writes_info: usize,
    pub reads_ok: usize,
    pub reads_failed: usize,
    pub flushes_ok: usize,
    pub flushes_failed: usize,
    pub crashes: usize,
    pub violations: Vec<Violation>,
}

impl Report {
    pub fn ok(&self) -> bool {
        self.violations.is_empty()
    }
}

#[derive(Clone, Copy)]
struct W {
    version: u64,
    session: u32,
    zero: bool,
    invoke: Ts,
    /// Acknowledged at (None: Info).
    acked: Option<Ts>,
}

/// Check a history. `staleness`: how far a reader session (not the writer)
/// may lag behind (its refresh interval plus slack).
pub fn check(events: &[Event], staleness: Duration) -> Report {
    let mut rep = Report::default();
    let stale_us = staleness.as_micros() as Ts;

    // Writes per (vol, block), in version order; per-session acks.
    let mut writes: HashMap<(u32, u64), Vec<W>> = HashMap::new();
    // A flush invoked at fi and acknowledged makes durable every write of
    // that session acknowledged before fi.
    let mut flushes: Vec<(u32, u32, Ts, Ts)> = Vec::new(); // (vol, session, invoke, complete)
    // FUA writes are durable on their own once acknowledged.
    let mut fua_set: std::collections::HashSet<(u32, u64, u64)> = Default::default();
    for e in events {
        match &e.op {
            Op::Write { block, version, fua, zero } => {
                let acked = (e.outcome == Some(Outcome::Ok)).then(|| e.complete.unwrap());
                if acked.is_some() {
                    rep.writes_ok += 1;
                } else {
                    rep.writes_info += 1;
                }
                writes.entry((e.vol, *block)).or_default().push(W {
                    version: *version,
                    session: e.session,
                    zero: *zero,
                    invoke: e.invoke,
                    acked,
                });
                if *fua {
                    fua_set.insert((e.vol, *block, *version));
                }
            }
            Op::Flush => {
                if e.outcome == Some(Outcome::Ok) {
                    rep.flushes_ok += 1;
                    flushes.push((e.vol, e.session, e.invoke, e.complete.unwrap()));
                } else if e.complete.is_some() {
                    rep.flushes_failed += 1;
                }
            }
            Op::Crash => rep.crashes += 1,
            _ => {}
        }
    }
    for v in writes.values_mut() {
        v.sort_by_key(|w| w.version);
    }

    // Floor of a block as of time t: max version durable by then.
    let floor = |vol: u32, block: u64, ws: &[W], t: Ts| -> u64 {
        let mut f = 0;
        for w in ws {
            let Some(a) = w.acked else { continue };
            if a <= t && fua_set.contains(&(vol, block, w.version)) {
                f = f.max(w.version);
            }
            for &(fv, fs, fi, fc) in &flushes {
                if fv == vol && fs == w.session && a <= fi && fc <= t {
                    f = f.max(w.version);
                }
            }
        }
        f
    };

    // Per-session state: last acked version per block (writer), last seen.
    let mut seen_by: HashMap<(u32, u32, u64), u64> = HashMap::new();
    let mut reads: Vec<&Event> = events.iter().filter(|e| matches!(e.op, Op::Read { .. })).collect();
    reads.sort_by_key(|e| e.invoke);
    let empty = Vec::new();
    for e in reads {
        let Op::Read { block, seen } = &e.op else { unreachable!() };
        let (Some(rc), Some(Outcome::Ok), Some(seen)) = (e.complete, e.outcome, seen) else {
            rep.reads_failed += 1;
            continue;
        };
        rep.reads_ok += 1;
        let ri = e.invoke;
        let ws = writes.get(&(e.vol, *block)).unwrap_or(&empty);
        let mut v = |rule: &'static str, detail: String| {
            rep.violations.push(Violation {
                vol: e.vol,
                block: *block,
                session: e.session,
                writer: e.writer,
                read_invoke: ri,
                read_complete: rc,
                seen: *seen,
                rule,
                detail,
            })
        };

        // Lower bound.
        let mut lo = if e.writer { floor(e.vol, *block, ws, ri) } else { floor(e.vol, *block, ws, ri.saturating_sub(stale_us)) };
        let mut why = "durability";
        if e.writer {
            if let Some(w) = ws.iter().filter(|w| w.session == e.session && w.acked.is_some_and(|a| a <= ri)).last() {
                if w.version > lo {
                    lo = w.version;
                    why = "read-your-writes";
                }
            }
        }
        if let Some(&m) = seen_by.get(&(e.vol, e.session, *block)) {
            if m > lo {
                lo = m;
                why = "monotonic";
            }
        }
        // Candidates: versions with invoke < rc and version >= lo.
        let possible = |x: &W| x.invoke < rc && x.version >= lo;
        let interpret: Option<u64> = match *seen {
            Seen::Corrupt => {
                v("integrity", "corrupt or misplaced block".into());
                continue;
            }
            Seen::Version { version, session } => match ws.iter().find(|w| w.version == version) {
                None => {
                    v("phantom", format!("version {version} (session {session}) was never written"));
                    continue;
                }
                Some(w) if w.zero => {
                    v("integrity", format!("version {version} was a zero write but data came back"));
                    continue;
                }
                Some(w) if w.session != session => {
                    v("integrity", format!("version {version} written by session {} carries {session}", w.session));
                    continue;
                }
                Some(w) if !possible(w) => {
                    if w.invoke >= rc {
                        v("phantom", format!("version {version} invoked after the read completed"));
                    } else {
                        v(why, format!("saw version {version}, but version {lo} was required"));
                    }
                    continue;
                }
                Some(w) => Some(w.version),
            },
            Seen::Zero => {
                // Lowest zero interpretation that's allowed.
                if lo == 0 {
                    Some(0)
                } else {
                    match ws.iter().find(|w| w.zero && possible(w)) {
                        Some(w) => Some(w.version),
                        None => {
                            v(why, format!("saw zeros, but version {lo} was required"));
                            continue;
                        }
                    }
                }
            }
        };
        if let Some(x) = interpret {
            let m = seen_by.entry((e.vol, e.session, *block)).or_default();
            *m = (*m).max(x);
        }
    }
    rep
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(session: u32, writer: bool, op: Op, invoke: Ts, complete: Ts, ok: bool) -> Event {
        Event {
            vol: 1,
            session,
            writer,
            op,
            invoke,
            complete: Some(complete),
            outcome: Some(if ok { Outcome::Ok } else { Outcome::Info }),
            error: None,
        }
    }
    fn w(version: u64) -> Op {
        Op::Write { block: 7, version, fua: false, zero: false }
    }
    fn r(version: u64, session: u32) -> Op {
        let seen = if version == 0 { Seen::Zero } else { Seen::Version { version, session } };
        Op::Read { block: 7, seen: Some(seen) }
    }

    #[test]
    fn encode_decode() {
        let b = encode(3, 9, 5, 2);
        assert_eq!(decode(3, 9, &b), Seen::Version { version: 5, session: 2 });
        assert_eq!(decode(3, 10, &b), Seen::Corrupt, "misplaced");
        let mut t = b.clone();
        t[100] ^= 1;
        assert_eq!(decode(3, 9, &t), Seen::Corrupt, "torn");
        assert_eq!(decode(3, 9, &[0u8; BLOCK]), Seen::Zero);
    }

    #[test]
    fn rules() {
        let st = Duration::from_millis(0);
        // Flushed write, then a new session after a crash reads zeros: lost.
        let h = vec![
            ev(1, true, w(1), 0, 10, true),
            ev(1, true, Op::Flush, 20, 30, true),
            ev(1, true, Op::Crash, 40, 40, true),
            ev(2, true, r(0, 0), 50, 60, true),
        ];
        let rep = check(&h, st);
        assert_eq!(rep.violations.len(), 1, "{rep:?}");
        assert_eq!(rep.violations[0].rule, "durability");

        // Unflushed write lost in a crash: allowed.
        let h = vec![ev(1, true, w(1), 0, 10, true), ev(1, true, Op::Crash, 40, 40, true), ev(2, true, r(0, 0), 50, 60, true)];
        assert!(check(&h, st).ok());

        // Writer must read its own acked write.
        let h = vec![ev(1, true, w(1), 0, 10, true), ev(1, true, r(0, 0), 20, 30, true)];
        assert_eq!(check(&h, st).violations[0].rule, "read-your-writes");

        // Concurrent write may or may not be seen; a write invoked after the
        // read completed must not be.
        let h = vec![ev(1, true, w(1), 0, 100, true), ev(1, true, r(1, 1), 20, 30, true), ev(1, true, r(0, 0), 40, 50, true)];
        assert_eq!(check(&h, st).violations[0].rule, "monotonic");
        let h = vec![ev(1, true, r(1, 1), 0, 10, true), ev(1, true, w(1), 20, 30, true)];
        assert_eq!(check(&h, st).violations[0].rule, "phantom");

        // FUA is durable on its own.
        let h = vec![
            ev(1, true, Op::Write { block: 7, version: 1, fua: true, zero: false }, 0, 10, true),
            ev(2, false, r(0, 0), 50, 60, true),
        ];
        assert_eq!(check(&h, st).violations[0].rule, "durability");
        // ... but a reader may lag by the staleness window.
        assert!(check(&h, Duration::from_micros(45)).ok());
    }
}
