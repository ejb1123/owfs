//! NFS version 4.1 and 4.2 (RFC 8881, RFC 7862): sessions with an
//! exactly-once reply cache, open/lock state, share reservations, a
//! pseudo filesystem joining the exports, and a grace period for reclaims
//! after a restart (when a state directory is configured). No delegations,
//! no pNFS, no callbacks. Minor version 0 is refused (clients use 4.1+ or v3).

use crate::fh::Fh;
use crate::nfs4attr::{self as fa, Bitmap, Ctx, DecodeError};
use crate::rpc::{Call, Cred, Reply};
use crate::xdr::{Reader, Writer, XResult, XdrError};
use crate::{Export, NfsServer};
use owfs_vfs::{access, Attr, Caller, FileType, Ino, Lock, LockKind, LockOwner, SetAttr, SetTime, Stable, Vfs, VfsError};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

// nfsstat4
pub const OK: u32 = 0;
const PERM: u32 = 1;
const NOENT: u32 = 2;
const IO: u32 = 5;
const NXIO: u32 = 6;
const ACCESS: u32 = 13;
const EXIST: u32 = 17;
const XDEV: u32 = 18;
const NOTDIR: u32 = 20;
const ISDIR: u32 = 21;
const INVAL: u32 = 22;
const FBIG: u32 = 27;
const NOSPC: u32 = 28;
const ROFS: u32 = 30;
const MLINK: u32 = 31;
const NAMETOOLONG: u32 = 63;
const NOTEMPTY: u32 = 66;
const DQUOT: u32 = 69;
const STALE: u32 = 70;
const BADHANDLE: u32 = 10001;
const NOTSUPP: u32 = 10004;
const TOOSMALL: u32 = 10005;
const SERVERFAULT: u32 = 10006;
const BADTYPE: u32 = 10007;
const DELAY: u32 = 10008;
const SAME: u32 = 10009;
const DENIED: u32 = 10010;
const GRACE: u32 = 10013;
const SHARE_DENIED: u32 = 10015;
const NOFILEHANDLE: u32 = 10020;
const MINOR_VERS_MISMATCH: u32 = 10021;
const STALE_CLIENTID: u32 = 10022;
const OLD_STATEID: u32 = 10024;
const BAD_STATEID: u32 = 10025;
const NOT_SAME: u32 = 10027;
const SYMLINK: u32 = 10029;
const RESTOREFH: u32 = 10030;
const ATTRNOTSUPP: u32 = 10032;
const NO_GRACE: u32 = 10033;
const RECLAIM_BAD: u32 = 10034;
const BADXDR: u32 = 10036;
const OPENMODE: u32 = 10038;
const BADOWNER: u32 = 10039;
const BADNAME: u32 = 10041;
const OP_ILLEGAL: u32 = 10044;
const BADSESSION: u32 = 10052;
const BADSLOT: u32 = 10053;
const COMPLETE_ALREADY: u32 = 10054;
const SEQ_MISORDERED: u32 = 10063;
const SEQUENCE_POS: u32 = 10064;
const RETRY_UNCACHED_REP: u32 = 10068;
const TOO_MANY_OPS: u32 = 10070;
const OP_NOT_IN_SESSION: u32 = 10071;
const CLIENTID_BUSY: u32 = 10074;
const NOT_ONLY_OP: u32 = 10081;
const WRONG_TYPE: u32 = 10083;

// operations
const OP_ACCESS: u32 = 3;
const OP_CLOSE: u32 = 4;
const OP_COMMIT: u32 = 5;
const OP_CREATE: u32 = 6;
const OP_DELEGRETURN: u32 = 8;
const OP_GETATTR: u32 = 9;
const OP_GETFH: u32 = 10;
const OP_LINK: u32 = 11;
const OP_LOCK: u32 = 12;
const OP_LOCKT: u32 = 13;
const OP_LOCKU: u32 = 14;
const OP_LOOKUP: u32 = 15;
const OP_LOOKUPP: u32 = 16;
const OP_NVERIFY: u32 = 17;
const OP_OPEN: u32 = 18;
const OP_OPEN_DOWNGRADE: u32 = 21;
const OP_PUTFH: u32 = 22;
const OP_PUTPUBFH: u32 = 23;
const OP_PUTROOTFH: u32 = 24;
const OP_READ: u32 = 25;
const OP_READDIR: u32 = 26;
const OP_READLINK: u32 = 27;
const OP_REMOVE: u32 = 28;
const OP_RENAME: u32 = 29;
const OP_RESTOREFH: u32 = 31;
const OP_SAVEFH: u32 = 32;
const OP_SECINFO: u32 = 33;
const OP_SETATTR: u32 = 34;
const OP_VERIFY: u32 = 37;
const OP_WRITE: u32 = 38;
const OP_BIND_CONN_TO_SESSION: u32 = 41;
const OP_EXCHANGE_ID: u32 = 42;
const OP_CREATE_SESSION: u32 = 43;
const OP_DESTROY_SESSION: u32 = 44;
const OP_FREE_STATEID: u32 = 45;
const OP_SECINFO_NO_NAME: u32 = 52;
const OP_SEQUENCE: u32 = 53;
const OP_TEST_STATEID: u32 = 55;
const OP_DESTROY_CLIENTID: u32 = 57;
const OP_RECLAIM_COMPLETE: u32 = 58;
const OP_ALLOCATE: u32 = 59;
const OP_DEALLOCATE: u32 = 62;
const OP_SEEK: u32 = 69;

const MAX_OPS: u32 = 64;
const MAX_SLOTS: u32 = 64;
const MAX_REQ: u32 = (1 << 20) + 64 * 1024;
const LEASE: Duration = Duration::from_secs(fa::LEASE_SECS as u64);
/// Export id of handles in the pseudo filesystem.
const PSEUDO: u8 = 255;

pub fn status(e: &VfsError) -> u32 {
    match e {
        VfsError::Perm => PERM,
        VfsError::NoEnt => NOENT,
        VfsError::Io(m) => {
            tracing::warn!(error = %m, "I/O error");
            IO
        }
        VfsError::Access => ACCESS,
        VfsError::Exist => EXIST,
        VfsError::XDev => XDEV,
        VfsError::NotDir => NOTDIR,
        VfsError::IsDir => ISDIR,
        VfsError::Inval | VfsError::Loop => INVAL,
        VfsError::FBig => FBIG,
        VfsError::NoSpc => NOSPC,
        VfsError::RoFs => ROFS,
        VfsError::MLink => MLINK,
        VfsError::NameTooLong => NAMETOOLONG,
        VfsError::NotEmpty => NOTEMPTY,
        VfsError::DQuot => DQUOT,
        VfsError::Stale => STALE,
        VfsError::NotSupp | VfsError::NoData | VfsError::TooBig => NOTSUPP,
        VfsError::Busy | VfsError::Grace => DELAY,
        VfsError::LockConflict(_) => DENIED,
    }
}

// ---------------------------------------------------------------- state

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Sid {
    seq: u32,
    other: [u8; 12],
}

impl Sid {
    fn read(r: &mut Reader) -> XResult<Self> {
        Ok(Sid { seq: r.u32()?, other: r.array::<12>()? })
    }
    fn write(&self, w: &mut Writer) {
        w.u32(self.seq).fixed(&self.other);
    }
    fn is_special(&self) -> bool {
        self.other == [0; 12] || self.other == [0xff; 12]
    }
    fn is_current(&self) -> bool {
        self.seq == 1 && self.other == [0; 12]
    }
}

enum StKind {
    Open { owner: Vec<u8>, access: u32, deny: u32 },
    Lock { owner: LockOwner, open: [u8; 12] },
}

struct St {
    client: u64,
    ino: Ino,
    seq: u32,
    kind: StKind,
}

struct Slot {
    seq: u32,
    busy: bool,
    reply: Option<Vec<u8>>,
}

struct Session {
    client: u64,
    slots: Vec<Slot>,
}

struct Client {
    owner: Vec<u8>,
    verifier: [u8; 8],
    confirmed: bool,
    /// Next CREATE_SESSION sequence id, and the cached reply of the last.
    cs_seq: u32,
    cs_reply: Option<Vec<u8>>,
    renewed: Instant,
    reclaim_done: bool,
    sessions: HashSet<[u8; 16]>,
}

#[derive(Default)]
struct State {
    next: u64,
    clients: HashMap<u64, Client>,
    owners: HashMap<Vec<u8>, u64>,
    sessions: HashMap<[u8; 16], Session>,
    states: HashMap<[u8; 12], St>,
    /// Owners (EXCHANGE_ID co_ownerid) of the previous instance that may reclaim.
    reclaimable: HashSet<Vec<u8>>,
    grace_until: Option<Instant>,
    last_reap: Option<Instant>,
}

/// What to undo when state goes away (outside the lock).
#[derive(Default)]
struct Released {
    closes: Vec<Ino>,
    lock_clients: Vec<Vec<u8>>,
    locks: Vec<(Ino, LockOwner)>,
}

pub struct V4 {
    st: Mutex<State>,
    boot: u32,
    server_owner: Vec<u8>,
    state_file: Option<PathBuf>,
}

impl V4 {
    pub fn new(state_dir: Option<PathBuf>) -> Self {
        let boot = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as u32).unwrap_or(1);
        let mut st = State { next: 1, ..Default::default() };
        let state_file = state_dir.map(|d| d.join("nfs4-clients"));
        if let Some(f) = &state_file {
            if let Ok(text) = std::fs::read_to_string(f) {
                st.reclaimable = text.lines().filter_map(|l| hex::decode(l.trim()).ok()).collect();
            }
            if !st.reclaimable.is_empty() {
                tracing::info!(clients = st.reclaimable.len(), "NFSv4 grace period: waiting for reclaims");
                st.grace_until = Some(Instant::now() + LEASE);
            }
        }
        let host = std::fs::read_to_string("/etc/hostname").unwrap_or_default();
        V4 { st: Mutex::new(st), boot, server_owner: format!("owfs-nfs:{}", host.trim()).into_bytes(), state_file }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn persist(&self, st: &State) {
        let Some(f) = &self.state_file else { return };
        let mut owners: Vec<String> =
            st.clients.values().filter(|c| c.confirmed).map(|c| hex::encode(&c.owner)).collect();
        // Clients that haven't come back yet keep their right to reclaim
        // across another restart during grace.
        if st.grace_until.is_some() {
            owners.extend(st.reclaimable.iter().map(hex::encode));
        }
        owners.sort();
        owners.dedup();
        let tmp = f.with_extension("tmp");
        let ok = std::fs::write(&tmp, owners.join("\n") + "\n").and_then(|_| std::fs::rename(&tmp, f));
        if let Err(e) = ok {
            tracing::warn!(error = %e, "can't save NFSv4 client list");
        }
    }

    fn new_other(&self, st: &mut State) -> [u8; 12] {
        st.next += 1;
        let mut o = [0u8; 12];
        o[..4].copy_from_slice(&self.boot.to_be_bytes());
        o[4..].copy_from_slice(&st.next.to_be_bytes());
        o
    }
}

fn in_grace(st: &mut State) -> bool {
    match st.grace_until {
        Some(t) if Instant::now() < t => {
            // Over early once every previous client said it's done.
            let pending = st.reclaimable.iter().any(|o| {
                st.owners.get(o).and_then(|id| st.clients.get(id)).is_none_or(|c| !c.reclaim_done)
            });
            if !pending {
                st.grace_until = None;
                st.reclaimable.clear();
            }
            pending
        }
        Some(_) => {
            st.grace_until = None;
            st.reclaimable.clear();
            false
        }
        None => false,
    }
}

/// Drop a client and everything it holds.
fn drop_client(st: &mut State, id: u64, rel: &mut Released) {
    let Some(c) = st.clients.remove(&id) else { return };
    st.owners.remove(&c.owner);
    for s in c.sessions {
        st.sessions.remove(&s);
    }
    let mine: Vec<[u8; 12]> = st.states.iter().filter(|(_, s)| s.client == id).map(|(k, _)| *k).collect();
    for k in mine {
        if let Some(s) = st.states.remove(&k) {
            if let StKind::Open { .. } = s.kind {
                rel.closes.push(s.ino);
            }
        }
    }
    rel.lock_clients.push(id.to_be_bytes().to_vec());
}

// ---------------------------------------------------------------- compound

#[derive(Clone)]
struct Obj {
    fh: Fh,
    attr: Attr,
    /// `None` in the pseudo filesystem.
    export: Option<Export>,
    caller: Caller,
}

struct Cx<'a> {
    call: &'a Call,
    cur: Option<Obj>,
    saved: Option<Obj>,
    client: Option<u64>,
    cur_sid: Option<Sid>,
    saved_sid: Option<Sid>,
}

/// Pseudo filesystem: the directories above the exports.
#[derive(Default)]
pub(crate) struct Pseudo {
    /// Root of the pseudo filesystem; `None` when "/" itself is exported.
    pub root: Option<Ino>,
    pub children: HashMap<Ino, Vec<(String, Ino)>>,
    pub parent: HashMap<Ino, Ino>,
    pub export_of: HashMap<Ino, u8>,
}

fn utf8_name(r: &mut Reader) -> Result<String, u32> {
    let b = r.opaque_max(4096).map_err(|_| BADXDR)?;
    let s = std::str::from_utf8(b).map_err(|_| INVAL)?;
    if s.is_empty() {
        return Err(INVAL);
    }
    if s == "." || s == ".." || s.contains('/') || s.contains('\0') {
        return Err(BADNAME);
    }
    if s.len() > owfs_vfs::NAME_MAX {
        return Err(NAMETOOLONG);
    }
    Ok(s.to_string())
}

fn change_info(w: &mut Writer, before: u64, after: u64) {
    w.bool(true).u64(before).u64(after);
}

fn decode_err(e: DecodeError) -> u32 {
    match e {
        DecodeError::Xdr => BADXDR,
        DecodeError::NotSupp => ATTRNOTSUPP,
        DecodeError::Inval => INVAL,
        DecodeError::BadOwner => BADOWNER,
    }
}

type OpResult = Result<u32, XdrError>;

impl<V: Vfs> NfsServer<V> {
    pub(crate) async fn nfs4(&self, call: &Call) -> Reply {
        match call.proc_ {
            0 => Reply::Success(Vec::new()),
            1 => match self.compound(call).await {
                Ok(b) => Reply::Success(b),
                Err(XdrError) => Reply::GarbageArgs,
            },
            _ => Reply::ProcUnavail,
        }
    }

    async fn compound(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut r = call.args();
        let tag = r.opaque_max(1024)?.to_vec();
        let minor = r.u32()?;
        let nops = r.u32()?;
        let mut w = Writer::with_capacity(256);
        let at_status = w.placeholder();
        w.opaque(&tag);
        let at_count = w.placeholder();
        if minor != 1 && minor != 2 {
            w.patch(at_status, MINOR_VERS_MISMATCH);
            return Ok(w.into_inner());
        }
        if matches!(call.cred, Cred::Other(_)) {
            w.patch(at_status, 10016); // WRONGSEC
            return Ok(w.into_inner());
        }
        let mut cx = Cx { call, cur: None, saved: None, client: None, cur_sid: None, saved_sid: None };
        let mut done = 0u32;
        let mut st = OK;
        let mut slot: Option<([u8; 16], usize)> = None;
        for i in 0..nops {
            let op = match r.u32() {
                Ok(op) => op,
                Err(_) => {
                    st = BADXDR;
                    break;
                }
            };
            w.u32(op);
            done += 1;
            if i == 0 && nops > MAX_OPS {
                w.u32(TOO_MANY_OPS);
                st = TOO_MANY_OPS;
                break;
            }
            // Session rules: SEQUENCE first, or one of the session-less ops alone.
            let sessionless = matches!(
                op,
                OP_EXCHANGE_ID | OP_CREATE_SESSION | OP_DESTROY_SESSION | OP_DESTROY_CLIENTID | OP_BIND_CONN_TO_SESSION
            );
            if i == 0 && op != OP_SEQUENCE && !sessionless {
                w.u32(OP_NOT_IN_SESSION);
                st = OP_NOT_IN_SESSION;
                break;
            }
            if i > 0 && op == OP_SEQUENCE {
                w.u32(SEQUENCE_POS);
                st = SEQUENCE_POS;
                break;
            }
            if i == 0 && sessionless && nops > 1 && op != OP_DESTROY_SESSION {
                w.u32(NOT_ONLY_OP);
                st = NOT_ONLY_OP;
                break;
            }
            let res = if op == OP_SEQUENCE {
                match self.op_sequence(&mut cx, &mut r, &mut w)? {
                    SeqOutcome::New(s, sl) => {
                        slot = Some((s, sl));
                        Ok(OK)
                    }
                    SeqOutcome::Replay(body) => return Ok(body),
                    SeqOutcome::Err(e) => Ok(e),
                }
            } else {
                self.op(op, &mut cx, &mut r, &mut w).await
            };
            st = match res {
                Ok(s) => s,
                Err(XdrError) => {
                    w.u32(BADXDR);
                    BADXDR
                }
            };
            if st != OK {
                break;
            }
        }
        w.patch(at_status, st);
        w.patch(at_count, done);
        let body = w.into_inner();
        if let Some((sid, sl)) = slot {
            let mut s = self.v4.lock();
            if let Some(sess) = s.sessions.get_mut(&sid) {
                if let Some(slot) = sess.slots.get_mut(sl) {
                    slot.busy = false;
                    slot.reply = Some(body.clone());
                }
            }
        }
        Ok(body)
    }

    async fn op(&self, op: u32, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        match op {
            OP_ACCESS => self.op_access(cx, r, w).await,
            OP_CLOSE => self.op_close(cx, r, w).await,
            OP_COMMIT => self.op_commit(cx, r, w).await,
            OP_CREATE => self.op_create(cx, r, w).await,
            OP_DELEGRETURN => {
                Sid::read(r)?;
                w.u32(BAD_STATEID);
                Ok(BAD_STATEID)
            }
            OP_GETATTR => self.op_getattr(cx, r, w).await,
            OP_GETFH => {
                let Some(o) = &cx.cur else { return err(w, NOFILEHANDLE) };
                w.u32(OK).opaque(&o.fh.encode());
                Ok(OK)
            }
            OP_LINK => self.op_link(cx, r, w).await,
            OP_LOCK => self.op_lock(cx, r, w).await,
            OP_LOCKT => self.op_lockt(cx, r, w).await,
            OP_LOCKU => self.op_locku(cx, r, w).await,
            OP_LOOKUP => {
                let name = match utf8_name(r) {
                    Ok(n) => n,
                    Err(e) => return err(w, e),
                };
                self.op_lookup(cx, Some(&name), w).await
            }
            OP_LOOKUPP => self.op_lookup(cx, None, w).await,
            OP_VERIFY | OP_NVERIFY => self.op_verify(cx, r, w, op == OP_NVERIFY).await,
            OP_OPEN => self.op_open(cx, r, w).await,
            OP_OPEN_DOWNGRADE => self.op_open_downgrade(cx, r, w).await,
            OP_PUTFH => {
                let fh = r.opaque_max(128)?;
                match self.resolve(cx.call, fh).await {
                    Ok(o) => {
                        cx.cur = Some(o);
                        cx.cur_sid = None;
                        ok(w)
                    }
                    Err(e) => err(w, e),
                }
            }
            OP_PUTROOTFH | OP_PUTPUBFH => match self.root_obj(cx.call).await {
                Ok(o) => {
                    cx.cur = Some(o);
                    cx.cur_sid = None;
                    ok(w)
                }
                Err(e) => err(w, e),
            },
            OP_READ => self.op_read(cx, r, w).await,
            OP_READDIR => self.op_readdir(cx, r, w).await,
            OP_READLINK => {
                let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
                if o.attr.kind != FileType::Symlink {
                    return err(w, if o.attr.kind == FileType::Dir { ISDIR } else { INVAL });
                }
                match self.vfs.readlink(&o.caller, o.attr.ino).await {
                    Ok(t) => {
                        w.u32(OK).string(&t);
                        Ok(OK)
                    }
                    Err(e) => err(w, status(&e)),
                }
            }
            OP_REMOVE => self.op_remove(cx, r, w).await,
            OP_RENAME => self.op_rename(cx, r, w).await,
            OP_RESTOREFH => {
                if cx.saved.is_none() {
                    return err(w, RESTOREFH);
                }
                cx.cur = cx.saved.clone();
                cx.cur_sid = cx.saved_sid;
                ok(w)
            }
            OP_SAVEFH => {
                if cx.cur.is_none() {
                    return err(w, NOFILEHANDLE);
                }
                cx.saved = cx.cur.clone();
                cx.saved_sid = cx.cur_sid;
                ok(w)
            }
            OP_SECINFO | OP_SECINFO_NO_NAME => {
                if op == OP_SECINFO {
                    if let Err(e) = utf8_name(r) {
                        return err(w, e);
                    }
                } else {
                    r.u32()?;
                }
                if cx.cur.is_none() {
                    return err(w, NOFILEHANDLE);
                }
                cx.cur = None; // both consume the current filehandle
                w.u32(OK).u32(1).u32(crate::rpc::AUTH_SYS);
                Ok(OK)
            }
            OP_SETATTR => self.op_setattr(cx, r, w).await,
            OP_WRITE => self.op_write(cx, r, w).await,
            OP_EXCHANGE_ID => self.op_exchange_id(cx, r, w),
            OP_CREATE_SESSION => self.op_create_session(cx, r, w),
            OP_DESTROY_SESSION => {
                let sid = r.array::<16>()?;
                let mut s = self.v4.lock();
                match s.sessions.remove(&sid) {
                    Some(sess) => {
                        if let Some(c) = s.clients.get_mut(&sess.client) {
                            c.sessions.remove(&sid);
                        }
                        drop(s);
                        ok(w)
                    }
                    None => err(w, BADSESSION),
                }
            }
            OP_DESTROY_CLIENTID => {
                let id = r.u64()?;
                let mut rel = Released::default();
                let res = {
                    let mut s = self.v4.lock();
                    match s.clients.get(&id) {
                        None => STALE_CLIENTID,
                        Some(c) if !c.sessions.is_empty() => CLIENTID_BUSY,
                        Some(_) => {
                            drop_client(&mut s, id, &mut rel);
                            self.v4.persist(&s);
                            OK
                        }
                    }
                };
                self.release(rel).await;
                err(w, res)
            }
            OP_BIND_CONN_TO_SESSION => {
                let sid = r.array::<16>()?;
                let _dir = r.u32()?;
                let _rdma = r.bool()?;
                if !self.v4.lock().sessions.contains_key(&sid) {
                    return err(w, BADSESSION);
                }
                w.u32(OK).fixed(&sid).u32(1).bool(false); // CDFS4_FORE
                Ok(OK)
            }
            OP_FREE_STATEID => {
                let sid = Sid::read(r)?;
                let held = {
                    let s = self.v4.lock();
                    match s.states.get(&sid.other) {
                        Some(St { kind: StKind::Lock { owner, .. }, ino, client, .. }) if Some(*client) == cx.client => {
                            Ok(Some((*ino, owner.clone())))
                        }
                        Some(St { kind: StKind::Open { .. }, client, .. }) if Some(*client) == cx.client => Ok(None),
                        _ => Err(BAD_STATEID),
                    }
                };
                let res = match held {
                    Err(e) => e,
                    Ok(None) => 10037, // LOCKS_HELD: an open stateid is freed by CLOSE
                    Ok(Some((ino, owner))) => {
                        // Only a lock stateid that holds no locks may go.
                        let probe = Lock { owner: LockOwner { client: vec![], owner: vec![] }, kind: LockKind::Write, start: 0, len: 0 };
                        let still = self.vfs.test_lock(ino, probe).await.ok().flatten().is_some_and(|l| l.owner == owner);
                        if still {
                            10037
                        } else {
                            self.v4.lock().states.remove(&sid.other);
                            OK
                        }
                    }
                };
                err(w, res)
            }
            OP_TEST_STATEID => {
                let n = r.u32()?;
                if n > 1024 {
                    return Err(XdrError);
                }
                let sids = (0..n).map(|_| Sid::read(r)).collect::<XResult<Vec<_>>>()?;
                let s = self.v4.lock();
                w.u32(OK).u32(n);
                for sid in sids {
                    w.u32(match s.states.get(&sid.other) {
                        Some(st) if Some(st.client) == cx.client => {
                            if sid.seq != 0 && sid.seq < st.seq {
                                OLD_STATEID
                            } else {
                                OK
                            }
                        }
                        _ => BAD_STATEID,
                    });
                }
                Ok(OK)
            }
            OP_RECLAIM_COMPLETE => {
                let _one_fs = r.bool()?;
                let Some(id) = cx.client else { return err(w, SERVERFAULT) };
                let mut s = self.v4.lock();
                let res = match s.clients.get_mut(&id) {
                    Some(c) if c.reclaim_done => COMPLETE_ALREADY,
                    Some(c) => {
                        c.reclaim_done = true;
                        OK
                    }
                    None => STALE_CLIENTID,
                };
                in_grace(&mut s);
                err(w, res)
            }
            OP_SEEK => self.op_seek(cx, r, w).await,
            OP_ALLOCATE | OP_DEALLOCATE => self.op_allocate(cx, r, w, op == OP_DEALLOCATE).await,
            0..=2 | 10044 => err(w, OP_ILLEGAL),
            _ if op > 71 => err(w, OP_ILLEGAL),
            _ => err(w, NOTSUPP),
        }
    }

    // ------------------------------------------------------------ helpers

    fn any_export_allows(&self, call: &Call) -> bool {
        self.exports.iter().any(|e| e.allows(call.peer.ip()))
    }

    fn pseudo_caller(&self, call: &Call) -> Caller {
        match &call.cred {
            Cred::Sys { uid, gid, gids, .. } if *uid != 0 => Caller { uid: *uid, gid: *gid, groups: gids.clone() },
            _ => Caller::new(65534, 65534),
        }
    }

    async fn obj_for(&self, call: &Call, attr: Attr) -> Result<Obj, u32> {
        if let Some(&id) = self.pseudo.export_of.get(&attr.ino) {
            let ex = self.export(id).ok_or(SERVERFAULT)?.clone();
            if !ex.allows(call.peer.ip()) {
                return Err(ACCESS);
            }
            let caller = ex.caller(&call.cred).ok_or(10016u32)?;
            return Ok(Obj { fh: Fh::of(id, &attr), attr, export: Some(ex), caller });
        }
        Ok(Obj { fh: Fh::of(PSEUDO, &attr), attr, export: None, caller: self.pseudo_caller(call) })
    }

    async fn root_obj(&self, call: &Call) -> Result<Obj, u32> {
        if !self.any_export_allows(call) {
            return Err(ACCESS);
        }
        let ino = self.pseudo.root.unwrap_or_else(|| self.exports[0].root);
        let a = self.vfs.getattr(ino).await.map_err(|e| status(&e))?;
        self.obj_for(call, a).await
    }

    async fn resolve(&self, call: &Call, fh: &[u8]) -> Result<Obj, u32> {
        let fh = Fh::decode(fh).ok_or(BADHANDLE)?;
        let attr = self.vfs.getattr(fh.ino).await.map_err(|e| status(&e))?;
        if attr.generation != fh.generation || attr.fsid != fh.fsid {
            return Err(STALE);
        }
        if fh.export == PSEUDO {
            let known = self.pseudo.root == Some(fh.ino) || self.pseudo.children.contains_key(&fh.ino);
            if !known || !self.any_export_allows(call) {
                return Err(STALE);
            }
            return Ok(Obj { fh, attr, export: None, caller: self.pseudo_caller(call) });
        }
        let ex = self.export(fh.export).ok_or(STALE)?.clone();
        if !ex.allows(call.peer.ip()) {
            return Err(ACCESS);
        }
        let caller = ex.caller(&call.cred).ok_or(10016u32)?;
        Ok(Obj { fh, attr, export: Some(ex), caller })
    }

    /// The current object, writable (in an rw export).
    fn writable<'c>(&self, cx: &'c Cx) -> Result<&'c Obj, u32> {
        let o = cx.cur.as_ref().ok_or(NOFILEHANDLE)?;
        match &o.export {
            None => Err(ROFS),
            Some(e) if e.cfg.read_only => Err(ROFS),
            Some(_) => Ok(o),
        }
    }

    async fn refresh(&self, o: &Obj) -> Attr {
        self.vfs.getattr(o.attr.ino).await.unwrap_or_else(|_| o.attr.clone())
    }

    async fn release(&self, rel: Released) {
        for (ino, owner) in rel.locks {
            let _ = self.vfs.unlock(ino, &owner, 0, 0).await;
        }
        for c in rel.lock_clients {
            let _ = self.vfs.unlock_client(&c).await;
        }
        for ino in rel.closes {
            let _ = self.vfs.close(ino).await;
        }
    }

    /// Expire clients whose lease ran out (at most every few seconds).
    async fn reap(&self) {
        let mut rel = Released::default();
        {
            let mut s = self.v4.lock();
            let now = Instant::now();
            if s.last_reap.is_some_and(|t| now - t < Duration::from_secs(5)) {
                return;
            }
            s.last_reap = Some(now);
            let dead: Vec<u64> = s.clients.iter().filter(|(_, c)| now - c.renewed > 2 * LEASE).map(|(id, _)| *id).collect();
            for id in &dead {
                tracing::info!(client = id, "NFSv4 lease expired");
                drop_client(&mut s, *id, &mut rel);
            }
            if !dead.is_empty() {
                self.v4.persist(&s);
            }
        }
        self.release(rel).await;
    }

    /// Check a stateid for I/O on the current file. `write` needs write access.
    fn check_io_sid(&self, cx: &Cx, sid: Sid, ino: Ino, write: bool) -> Result<(), u32> {
        let sid = if sid.is_current() { cx.cur_sid.ok_or(BAD_STATEID)? } else { sid };
        if sid.is_special() {
            return Ok(());
        }
        let s = self.v4.lock();
        let st = s.states.get(&sid.other).ok_or(BAD_STATEID)?;
        if st.ino != ino || Some(st.client) != cx.client {
            return Err(BAD_STATEID);
        }
        if sid.seq != 0 && sid.seq < st.seq {
            return Err(OLD_STATEID);
        }
        let open_access = match &st.kind {
            StKind::Open { access, .. } => *access,
            StKind::Lock { open, .. } => match s.states.get(open) {
                Some(St { kind: StKind::Open { access, .. }, .. }) => *access,
                _ => return Err(BAD_STATEID),
            },
        };
        if write && open_access & 2 == 0 {
            return Err(OPENMODE);
        }
        Ok(())
    }

    // ------------------------------------------------------------ session ops

    fn op_exchange_id(&self, cx: &mut Cx, r: &mut Reader, w: &mut Writer) -> OpResult {
        let verifier = r.array::<8>()?;
        let owner = r.opaque_max(1024)?.to_vec();
        let flags = r.u32()?;
        match r.u32()? {
            0 => {}
            1 => {
                Bitmap::read(r)?;
                Bitmap::read(r)?;
            }
            _ => return err(w, 10072), // SP4_SSV: HASH_ALG_UNSUPP-ish refusal
        }
        let n = r.u32()?;
        if n > 1 {
            return Err(XdrError);
        }
        for _ in 0..n {
            r.opaque()?;
            r.opaque()?;
            r.i64()?;
            r.u32()?;
        }
        let _ = flags;
        let mut rel = Released::default();
        let (id, seq, confirmed) = {
            let mut s = self.v4.lock();
            let existing = s.owners.get(&owner).copied();
            let reuse = existing.and_then(|id| s.clients.get(&id).filter(|c| c.verifier == verifier).map(|_| id));
            match reuse {
                Some(id) => {
                    let c = s.clients.get_mut(&id).unwrap();
                    c.renewed = Instant::now();
                    (id, c.cs_seq, c.confirmed)
                }
                None => {
                    if let Some(old) = existing {
                        // The client rebooted: its old state goes.
                        drop_client(&mut s, old, &mut rel);
                    }
                    s.next += 1;
                    let id = (self.v4.boot as u64) << 32 | (s.next & 0xffff_ffff);
                    s.clients.insert(
                        id,
                        Client {
                            owner: owner.clone(),
                            verifier,
                            confirmed: false,
                            cs_seq: 1,
                            cs_reply: None,
                            renewed: Instant::now(),
                            reclaim_done: false,
                            sessions: HashSet::new(),
                        },
                    );
                    s.owners.insert(owner, id);
                    (id, 1, false)
                }
            }
        };
        if !rel.closes.is_empty() || !rel.lock_clients.is_empty() {
            let vfs = self.vfs.clone();
            tokio::spawn(async move {
                for c in rel.lock_clients {
                    let _ = vfs.unlock_client(&c).await;
                }
                for ino in rel.closes {
                    let _ = vfs.close(ino).await;
                }
            });
        }
        cx.client = Some(id);
        let mut out_flags = 0x0001_0000; // USE_NON_PNFS
        if confirmed {
            out_flags |= 0x8000_0000; // CONFIRMED_R
        }
        w.u32(OK).u64(id).u32(seq).u32(out_flags).u32(0); // SP4_NONE
        w.u64(0).opaque(&self.v4.server_owner); // server_owner4
        w.opaque(&self.v4.server_owner); // server scope
        w.u32(1).string("owfs").string("owfs-nfs").i64(0).u32(0); // impl id
        Ok(OK)
    }

    fn op_create_session(&self, cx: &mut Cx, r: &mut Reader, w: &mut Writer) -> OpResult {
        let id = r.u64()?;
        let seq = r.u32()?;
        let _flags = r.u32()?;
        let read_ch = |r: &mut Reader| -> XResult<[u32; 6]> {
            let v = [r.u32()?, r.u32()?, r.u32()?, r.u32()?, r.u32()?, r.u32()?];
            let n = r.u32()?;
            for _ in 0..n.min(1) {
                r.u32()?;
            }
            Ok(v)
        };
        let fore = read_ch(r)?;
        let back = read_ch(r)?;
        let _prog = r.u32()?;
        let n = r.u32()?;
        for _ in 0..n {
            match r.u32()? {
                0 => {}
                1 => {
                    r.u32()?;
                    r.string_max(255)?;
                    r.u32()?;
                    r.u32()?;
                    let g = r.u32()?;
                    for _ in 0..g.min(16) {
                        r.u32()?;
                    }
                }
                6 => {
                    r.u32()?;
                    r.opaque()?;
                    r.opaque()?;
                }
                _ => return Err(XdrError),
            }
        }
        let mut s = self.v4.lock();
        let Some(c) = s.clients.get_mut(&id) else { return err(w, STALE_CLIENTID) };
        if seq.wrapping_add(1) == c.cs_seq {
            if let Some(rep) = &c.cs_reply {
                w.buf.extend_from_slice(rep);
                return Ok(OK);
            }
        }
        if seq != c.cs_seq {
            return err(w, SEQ_MISORDERED);
        }
        c.cs_seq = c.cs_seq.wrapping_add(1);
        c.confirmed = true;
        c.renewed = Instant::now();
        let mut sid = [0u8; 16];
        sid[..8].copy_from_slice(&id.to_be_bytes());
        sid[8..].copy_from_slice(&rand::random::<u64>().to_be_bytes());
        let slots = fore[5].clamp(1, MAX_SLOTS);
        c.sessions.insert(sid);
        // [headerpad, maxreq, maxresp, maxresp_cached, maxops, maxreqs]
        let mut rep = Writer::new();
        rep.u32(OK).fixed(&sid).u32(seq).u32(0);
        rep.u32(0).u32(fore[1].min(MAX_REQ)).u32(fore[2].min(MAX_REQ)).u32(fore[3].min(MAX_REQ));
        rep.u32(fore[4].min(MAX_OPS)).u32(slots).u32(0);
        rep.u32(0).u32(back[1].min(4096)).u32(back[2].min(4096)).u32(0).u32(back[4].min(2)).u32(1).u32(0);
        c.cs_reply = Some(rep.buf.clone());
        s.sessions.insert(sid, Session { client: id, slots: (0..slots).map(|_| Slot { seq: 0, busy: false, reply: None }).collect() });
        self.v4.persist(&s);
        drop(s);
        cx.client = Some(id);
        w.buf.extend_from_slice(&rep.buf);
        Ok(OK)
    }

    fn op_sequence(&self, cx: &mut Cx, r: &mut Reader, w: &mut Writer) -> XResult<SeqOutcome> {
        let sid = r.array::<16>()?;
        let seq = r.u32()?;
        let slot = r.u32()? as usize;
        let highest = r.u32()?;
        let _cache = r.bool()?;
        let mut s = self.v4.lock();
        let Some(sess) = s.sessions.get_mut(&sid) else {
            w.u32(BADSESSION);
            return Ok(SeqOutcome::Err(BADSESSION));
        };
        let nslots = sess.slots.len() as u32;
        let client = sess.client;
        let Some(sl) = sess.slots.get_mut(slot) else {
            w.u32(BADSLOT);
            return Ok(SeqOutcome::Err(BADSLOT));
        };
        if seq == sl.seq && sl.seq != 0 {
            if sl.busy {
                w.u32(DELAY);
                return Ok(SeqOutcome::Err(DELAY));
            }
            return match &sl.reply {
                Some(rep) => Ok(SeqOutcome::Replay(rep.clone())),
                None => {
                    w.u32(RETRY_UNCACHED_REP);
                    Ok(SeqOutcome::Err(RETRY_UNCACHED_REP))
                }
            };
        }
        if seq != sl.seq.wrapping_add(1) {
            w.u32(SEQ_MISORDERED);
            return Ok(SeqOutcome::Err(SEQ_MISORDERED));
        }
        if sl.busy {
            w.u32(DELAY);
            return Ok(SeqOutcome::Err(DELAY));
        }
        sl.seq = seq;
        sl.busy = true;
        sl.reply = None;
        let mut flags = 0u32;
        match s.clients.get_mut(&client) {
            Some(c) => c.renewed = Instant::now(),
            None => flags |= 0x100, // SEQ4_STATUS_EXPIRED_ALL_STATE_REVOKED
        }
        drop(s);
        cx.client = Some(client);
        w.u32(OK).fixed(&sid).u32(seq).u32(slot as u32).u32(highest.min(nslots - 1)).u32(nslots - 1).u32(flags);
        Ok(SeqOutcome::New(sid, slot))
    }

    // ------------------------------------------------------------ namespace ops

    async fn op_getattr(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let req = Bitmap::read(r)?;
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        self.reap().await;
        let statfs = if [fa::FILES_AVAIL, fa::FILES_FREE, fa::FILES_TOTAL, fa::SPACE_AVAIL, fa::SPACE_FREE, fa::SPACE_TOTAL]
            .iter()
            .any(|a| req.has(*a))
        {
            self.vfs.statfs(o.attr.ino).await.ok()
        } else {
            None
        };
        let attr = self.refresh(&o).await;
        let mounted_on = self.mounted_on(&o, &attr);
        w.u32(OK);
        fa::write_fattr(w, &req, &Ctx { attr: &attr, fh: o.fh, statfs: statfs.as_ref(), mounted_on });
        Ok(OK)
    }

    fn mounted_on(&self, o: &Obj, a: &Attr) -> u64 {
        if o.export.is_some() && self.pseudo.export_of.contains_key(&a.ino) {
            self.pseudo.parent.get(&a.ino).copied().unwrap_or(a.ino)
        } else {
            a.ino
        }
    }

    async fn op_verify(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer, negate: bool) -> OpResult {
        let Some(o) = cx.cur.clone() else {
            Bitmap::read(r)?;
            r.opaque()?;
            return err(w, NOFILEHANDLE);
        };
        let attr = self.refresh(&o).await;
        let statfs = self.vfs.statfs(attr.ino).await.ok();
        let c = Ctx { attr: &attr, fh: o.fh, statfs: statfs.as_ref(), mounted_on: self.mounted_on(&o, &attr) };
        match fa::matches(r, &c) {
            Ok(m) => {
                let st = match (m, negate) {
                    (true, false) | (false, true) => OK,
                    (true, true) => SAME,
                    (false, false) => NOT_SAME,
                };
                err(w, st)
            }
            Err(DecodeError::Xdr) => Err(XdrError),
            Err(e) => err(w, decode_err(e)),
        }
    }

    async fn op_access(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let mask = r.u32()?;
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        let mut got = match self.vfs.access(&o.caller, o.attr.ino, mask & access::ALL).await {
            Ok(g) => g,
            Err(e) => return err(w, status(&e)),
        };
        if o.export.as_ref().is_none_or(|e| e.cfg.read_only) {
            got &= !(access::MODIFY | access::EXTEND | access::DELETE);
        }
        w.u32(OK).u32(mask & access::ALL).u32(got);
        Ok(OK)
    }

    async fn op_lookup(&self, cx: &mut Cx<'_>, name: Option<&str>, w: &mut Writer) -> OpResult {
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        match o.attr.kind {
            FileType::Dir => {}
            FileType::Symlink if name.is_some() => return err(w, SYMLINK),
            _ => return err(w, NOTDIR),
        }
        let res = match (&o.export, name) {
            // Pseudo filesystem: only the paths that lead to exports.
            (None, Some(n)) => {
                let child = self.pseudo.children.get(&o.attr.ino).and_then(|v| v.iter().find(|(c, _)| c == n)).map(|x| x.1);
                match child {
                    Some(ino) => self.vfs.getattr(ino).await.map_err(|e| status(&e)),
                    None => Err(NOENT),
                }
            }
            (None, None) => match self.pseudo.parent.get(&o.attr.ino) {
                Some(&p) => self.vfs.getattr(p).await.map_err(|e| status(&e)),
                None => Err(NOENT),
            },
            (Some(ex), None) if o.attr.ino == ex.root => match self.pseudo.parent.get(&o.attr.ino) {
                Some(&p) => self.vfs.getattr(p).await.map_err(|e| status(&e)),
                None => Err(NOENT),
            },
            (Some(_), n) => self.vfs.lookup(&o.caller, o.attr.ino, n.unwrap_or("..")).await.map_err(|e| status(&e)),
        };
        let attr = match res {
            Ok(a) => a,
            Err(e) => return err(w, e),
        };
        let next = match (&o.export, name) {
            (Some(ex), Some(_)) => Obj { fh: Fh::of(ex.id, &attr), attr, export: o.export.clone(), caller: o.caller.clone() },
            _ => match self.obj_for(cx.call, attr).await {
                Ok(x) => x,
                Err(e) => return err(w, e),
            },
        };
        cx.cur = Some(next);
        cx.cur_sid = None;
        ok(w)
    }

    async fn op_readdir(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let cookie = r.u64()?;
        let _verf = r.array::<8>()?;
        let _dircount = r.u32()?;
        let maxcount = r.u32()? as usize;
        let req = Bitmap::read(r)?;
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        if o.attr.kind != FileType::Dir {
            return err(w, NOTDIR);
        }
        if cookie == 1 || cookie == 2 {
            return err(w, 10003); // BAD_COOKIE
        }
        let maxcount = maxcount.min(crate::nfs3::MAX_IO as usize);
        let statfs = if req.has(fa::SPACE_AVAIL) || req.has(fa::FILES_FREE) || req.has(fa::SPACE_TOTAL) {
            self.vfs.statfs(o.attr.ino).await.ok()
        } else {
            None
        };
        // (name, attr, cookie)
        let mut ents: Vec<(String, Attr, u64)> = Vec::new();
        let mut eof;
        match &o.export {
            None => {
                let kids = self.pseudo.children.get(&o.attr.ino).cloned().unwrap_or_default();
                for (i, (n, ino)) in kids.iter().enumerate() {
                    let ck = i as u64 + 3;
                    if ck <= cookie {
                        continue;
                    }
                    if let Ok(a) = self.vfs.getattr(*ino).await {
                        ents.push((n.clone(), a, ck));
                    }
                }
                eof = true;
            }
            Some(_) => {
                let want = (maxcount / 64).clamp(8, 4096);
                match self.vfs.readdir(&o.caller, o.attr.ino, cookie, want, true).await {
                    Ok(p) => {
                        eof = p.eof;
                        ents.extend(p.entries.into_iter().filter_map(|e| e.attr.map(|a| (e.name, a, e.cookie))));
                    }
                    Err(e) => return err(w, status(&e)),
                }
            }
        }
        w.u32(OK).fixed(&[0u8; 8]);
        let mut n = 0;
        let total = ents.len();
        for (name, attr, ck) in &ents {
            let ex_id = match &o.export {
                Some(ex) => ex.id,
                None => self.pseudo.export_of.get(&attr.ino).copied().unwrap_or(PSEUDO),
            };
            let fh = Fh::of(ex_id, attr);
            let mounted_on = attr.ino;
            let (got, list) = fa::encode(&req, &Ctx { attr, fh, statfs: statfs.as_ref(), mounted_on });
            let need = 4 + 8 + 4 + name.len().div_ceil(4) * 4 + 4 + got.0.len() * 4 + 4 + list.len().div_ceil(4) * 4;
            if w.len() + need + 8 > maxcount {
                break;
            }
            w.bool(true).u64(*ck).string(name);
            got.write(w);
            w.opaque(&list);
            n += 1;
        }
        if n == 0 && total > 0 {
            // Undo the partial reply: just the error.
            w.buf.truncate(w.buf.len() - 12);
            return err(w, TOOSMALL);
        }
        if n < total {
            eof = false;
        }
        w.bool(false).bool(eof);
        Ok(OK)
    }

    async fn op_setattr(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let sid = Sid::read(r)?;
        let decoded = fa::decode_set(r);
        let fail = |w: &mut Writer, st: u32| {
            w.u32(st).u32(0); // empty attrsset
            Ok(st)
        };
        let (bm, set) = match decoded {
            Ok(x) => x,
            Err(DecodeError::Xdr) => return Err(XdrError),
            Err(e) => return fail(w, decode_err(e)),
        };
        let o = match self.writable(cx) {
            Ok(o) => o.clone(),
            Err(e) => return fail(w, e),
        };
        if set.size.is_some() {
            if let Err(e) = self.check_io_sid(cx, sid, o.attr.ino, true) {
                return fail(w, e);
            }
            if o.attr.kind == FileType::Dir {
                return fail(w, ISDIR);
            }
            if o.attr.kind != FileType::File {
                return fail(w, INVAL);
            }
        }
        match self.vfs.setattr(&o.caller, o.attr.ino, set).await {
            Ok(a) => {
                if let Some(c) = cx.cur.as_mut() {
                    c.attr = a;
                }
                w.u32(OK);
                bm.write(w);
                Ok(OK)
            }
            Err(e) => fail(w, status(&e)),
        }
    }

    async fn op_create(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let ty = r.u32()?;
        let (link, rdev) = match ty {
            5 => (Some(String::from_utf8(r.opaque_max(4096)?.to_vec()).map_err(|_| XdrError)?), (0, 0)),
            3 | 4 => (None, (r.u32()?, r.u32()?)),
            2 | 6 | 7 => (None, (0, 0)),
            _ => {
                // Still parse the rest so the error is well-formed.
                let _ = utf8_name(r);
                let _ = fa::decode_set(r);
                return err(w, BADTYPE);
            }
        };
        let name = match utf8_name(r) {
            Ok(n) => n,
            Err(e) => {
                let _ = fa::decode_set(r);
                return err(w, e);
            }
        };
        let (bm, set) = match fa::decode_set(r) {
            Ok(x) => x,
            Err(DecodeError::Xdr) => return Err(XdrError),
            Err(e) => return err(w, decode_err(e)),
        };
        let o = match self.writable(cx) {
            Ok(o) => o.clone(),
            Err(e) => return err(w, e),
        };
        if o.attr.kind != FileType::Dir {
            return err(w, NOTDIR);
        }
        let before = o.attr.change;
        let c = &o.caller;
        let mode = set.mode.unwrap_or(if ty == 2 { 0o755 } else { 0o644 });
        let res = match ty {
            2 => self.vfs.mkdir(c, o.attr.ino, &name, mode).await,
            5 => self.vfs.symlink(c, o.attr.ino, &name, link.as_deref().unwrap_or("")).await,
            3 => self.vfs.mknod(c, o.attr.ino, &name, FileType::BlockDev, mode, rdev).await,
            4 => self.vfs.mknod(c, o.attr.ino, &name, FileType::CharDev, mode, rdev).await,
            6 => self.vfs.mknod(c, o.attr.ino, &name, FileType::Socket, mode, rdev).await,
            _ => self.vfs.mknod(c, o.attr.ino, &name, FileType::Fifo, mode, rdev).await,
        };
        let mut a = match res {
            Ok(a) => a,
            Err(e) => return err(w, status(&e)),
        };
        let rest = SetAttr { mode: None, size: None, ..set };
        if !rest.is_empty() {
            match self.vfs.setattr(c, a.ino, rest).await {
                Ok(x) => a = x,
                Err(e) => return err(w, status(&e)),
            }
        }
        let after = self.refresh(&o).await.change;
        let ex = o.export.clone().expect("writable");
        cx.cur = Some(Obj { fh: Fh::of(ex.id, &a), attr: a, export: Some(ex), caller: o.caller.clone() });
        cx.cur_sid = None;
        w.u32(OK);
        change_info(w, before, after);
        bm.write(w);
        Ok(OK)
    }

    async fn op_remove(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let name = match utf8_name(r) {
            Ok(n) => n,
            Err(e) => return err(w, e),
        };
        let o = match self.writable(cx) {
            Ok(o) => o.clone(),
            Err(e) => return err(w, e),
        };
        if o.attr.kind != FileType::Dir {
            return err(w, NOTDIR);
        }
        let before = self.refresh(&o).await.change;
        let res = match self.vfs.lookup(&o.caller, o.attr.ino, &name).await {
            Ok(a) if a.kind == FileType::Dir => self.vfs.rmdir(&o.caller, o.attr.ino, &name).await,
            Ok(_) => self.vfs.unlink(&o.caller, o.attr.ino, &name).await,
            Err(e) => Err(e),
        };
        if let Err(e) = res {
            return err(w, status(&e));
        }
        let after = self.refresh(&o).await.change;
        w.u32(OK);
        change_info(w, before, after);
        Ok(OK)
    }

    async fn op_rename(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let from = utf8_name(r);
        let to = utf8_name(r);
        let (from, to) = match (from, to) {
            (Ok(a), Ok(b)) => (a, b),
            (Err(e), _) | (_, Err(e)) => return err(w, e),
        };
        let Some(src) = cx.saved.clone() else { return err(w, NOFILEHANDLE) };
        let dst = match self.writable(cx) {
            Ok(o) => o.clone(),
            Err(e) => return err(w, e),
        };
        if src.export.as_ref().map(|e| e.id) != dst.export.as_ref().map(|e| e.id) {
            return err(w, XDEV);
        }
        if src.attr.kind != FileType::Dir || dst.attr.kind != FileType::Dir {
            return err(w, NOTDIR);
        }
        let (sb, db) = (self.refresh(&src).await.change, self.refresh(&dst).await.change);
        if let Err(e) = self.vfs.rename(&dst.caller, src.attr.ino, &from, dst.attr.ino, &to).await {
            return err(w, status(&e));
        }
        let (sa, da) = (self.refresh(&src).await.change, self.refresh(&dst).await.change);
        w.u32(OK);
        change_info(w, sb, sa);
        change_info(w, db, da);
        Ok(OK)
    }

    async fn op_link(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let name = match utf8_name(r) {
            Ok(n) => n,
            Err(e) => return err(w, e),
        };
        let Some(file) = cx.saved.clone() else { return err(w, NOFILEHANDLE) };
        let dir = match self.writable(cx) {
            Ok(o) => o.clone(),
            Err(e) => return err(w, e),
        };
        if file.export.as_ref().map(|e| e.id) != dir.export.as_ref().map(|e| e.id) {
            return err(w, XDEV);
        }
        if dir.attr.kind != FileType::Dir {
            return err(w, NOTDIR);
        }
        if file.attr.kind == FileType::Dir {
            return err(w, ISDIR);
        }
        let before = self.refresh(&dir).await.change;
        if let Err(e) = self.vfs.link(&dir.caller, file.attr.ino, dir.attr.ino, &name).await {
            return err(w, status(&e));
        }
        let after = self.refresh(&dir).await.change;
        w.u32(OK);
        change_info(w, before, after);
        Ok(OK)
    }

    // ------------------------------------------------------------ I/O ops

    async fn op_read(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let sid = Sid::read(r)?;
        let off = r.u64()?;
        let count = r.u32()?.min(fa::MAX_IO as u32);
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        match o.attr.kind {
            FileType::File => {}
            FileType::Dir => return err(w, ISDIR),
            FileType::Symlink => return err(w, SYMLINK),
            _ => return err(w, INVAL),
        }
        if let Err(e) = self.check_io_sid(cx, sid, o.attr.ino, false) {
            return err(w, e);
        }
        match self.vfs.read(&o.caller, o.attr.ino, off, count).await {
            Ok((d, eof)) => {
                w.u32(OK).bool(eof).opaque(&d);
                Ok(OK)
            }
            Err(e) => err(w, status(&e)),
        }
    }

    async fn op_write(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let sid = Sid::read(r)?;
        let off = r.u64()?;
        let stable = match r.u32()? {
            0 => Stable::Unstable,
            1 => Stable::DataSync,
            2 => Stable::FileSync,
            _ => return Err(XdrError),
        };
        let data = r.opaque_max(fa::MAX_IO as usize)?;
        let o = match self.writable(cx) {
            Ok(o) => o.clone(),
            Err(e) => return err(w, e),
        };
        match o.attr.kind {
            FileType::File => {}
            FileType::Dir => return err(w, ISDIR),
            FileType::Symlink => return err(w, SYMLINK),
            _ => return err(w, INVAL),
        }
        if let Err(e) = self.check_io_sid(cx, sid, o.attr.ino, true) {
            return err(w, e);
        }
        match self.vfs.write(&o.caller, o.attr.ino, off, data, stable).await {
            Ok(res) => {
                let committed = match res.committed {
                    Stable::Unstable => 0,
                    Stable::DataSync => 1,
                    Stable::FileSync => 2,
                };
                w.u32(OK).u32(res.count).u32(committed).fixed(&self.write_verf);
                Ok(OK)
            }
            Err(e) => err(w, status(&e)),
        }
    }

    async fn op_commit(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let _off = r.u64()?;
        let _count = r.u32()?;
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        if o.attr.kind != FileType::File {
            return err(w, if o.attr.kind == FileType::Dir { ISDIR } else { INVAL });
        }
        match self.vfs.commit(&o.caller, o.attr.ino).await {
            Ok(_) => {
                w.u32(OK).fixed(&self.write_verf);
                Ok(OK)
            }
            Err(e) => err(w, status(&e)),
        }
    }

    async fn op_seek(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let sid = Sid::read(r)?;
        let off = r.u64()?;
        let what = r.u32()?;
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        if o.attr.kind != FileType::File {
            return err(w, if o.attr.kind == FileType::Dir { ISDIR } else { INVAL });
        }
        if let Err(e) = self.check_io_sid(cx, sid, o.attr.ino, false) {
            return err(w, e);
        }
        let size = self.refresh(&o).await.size;
        // No hole information: the whole file is data.
        match what {
            0 if off < size => {
                w.u32(OK).bool(false).u64(off);
                Ok(OK)
            }
            1 if off < size => {
                w.u32(OK).bool(true).u64(size);
                Ok(OK)
            }
            0 | 1 => err(w, NXIO),
            _ => err(w, INVAL),
        }
    }

    async fn op_allocate(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer, dealloc: bool) -> OpResult {
        let sid = Sid::read(r)?;
        let off = r.u64()?;
        let len = r.u64()?;
        let o = match self.writable(cx) {
            Ok(o) => o.clone(),
            Err(e) => return err(w, e),
        };
        if o.attr.kind != FileType::File {
            return err(w, if o.attr.kind == FileType::Dir { ISDIR } else { INVAL });
        }
        if let Err(e) = self.check_io_sid(cx, sid, o.attr.ino, true) {
            return err(w, e);
        }
        let end = match off.checked_add(len) {
            Some(e) => e,
            None => return err(w, INVAL),
        };
        let size = self.refresh(&o).await.size;
        let res = if dealloc {
            // Zero the range inside the file (no hole punching underneath).
            let mut p = off;
            let stop = end.min(size);
            let zeros = vec![0u8; 1 << 20];
            let mut r = Ok(());
            while p < stop {
                let n = ((stop - p) as usize).min(zeros.len());
                if let Err(e) = self.vfs.write(&o.caller, o.attr.ino, p, &zeros[..n], Stable::Unstable).await {
                    r = Err(e);
                    break;
                }
                p += n as u64;
            }
            r
        } else if end > size {
            self.vfs.setattr(&o.caller, o.attr.ino, SetAttr { size: Some(end), ..Default::default() }).await.map(|_| ())
        } else {
            Ok(())
        };
        match res {
            Ok(()) => ok(w),
            Err(e) => err(w, status(&e)),
        }
    }

    // ------------------------------------------------------------ open state

    async fn op_open(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let _seqid = r.u32()?;
        let share_access = r.u32()? & 3;
        let share_deny = r.u32()?;
        let _owner_client = r.u64()?;
        let owner = r.opaque_max(1024)?.to_vec();
        enum How {
            NoCreate,
            Create { guarded: bool, set: Result<(Bitmap, SetAttr), DecodeError> },
            Exclusive { verf: [u8; 8], set: Option<Result<(Bitmap, SetAttr), DecodeError>> },
        }
        let how = match r.u32()? {
            0 => How::NoCreate,
            1 => match r.u32()? {
                m @ (0 | 1) => How::Create { guarded: m == 1, set: fa::decode_set(r) },
                2 => How::Exclusive { verf: r.array::<8>()?, set: None },
                3 => {
                    let verf = r.array::<8>()?;
                    How::Exclusive { verf, set: Some(fa::decode_set(r)) }
                }
                _ => return Err(XdrError),
            },
            _ => return Err(XdrError),
        };
        let claim = r.u32()?;
        let name = match claim {
            0 => Some(utf8_name(r)),
            1 => {
                r.u32()?; // delegation type
                None
            }
            4 => None,
            2 => {
                Sid::read(r)?;
                let _ = utf8_name(r);
                return err(w, NOTSUPP);
            }
            3 => {
                let _ = utf8_name(r);
                return err(w, NOTSUPP);
            }
            5 => {
                Sid::read(r)?;
                return err(w, NOTSUPP);
            }
            6 => return err(w, NOTSUPP),
            _ => return Err(XdrError),
        };
        if share_access == 0 || share_deny > 3 {
            return err(w, INVAL);
        }
        let Some(client) = cx.client else { return err(w, SERVERFAULT) };
        let reclaim = claim == 1;
        {
            let mut s = self.v4.lock();
            let grace = in_grace(&mut s);
            let owner_id = s.clients.get(&client).map(|c| c.owner.clone()).unwrap_or_default();
            if reclaim {
                if !grace {
                    return err(w, NO_GRACE);
                }
                if !s.reclaimable.contains(&owner_id) || s.clients.get(&client).is_some_and(|c| c.reclaim_done) {
                    return err(w, RECLAIM_BAD);
                }
            } else if grace {
                return err(w, GRACE);
            }
        }
        let Some(cur) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        let (file, created, before, after, attrset) = if let Some(name) = name {
            let name = match name {
                Ok(n) => n,
                Err(e) => return err(w, e),
            };
            if cur.attr.kind != FileType::Dir {
                return err(w, NOTDIR);
            }
            let before = self.refresh(&cur).await.change;
            let ex = match &cur.export {
                Some(e) => e.clone(),
                None => return err(w, if matches!(how, How::NoCreate) { NOENT } else { ROFS }),
            };
            let c = &cur.caller;
            let (attr, created, attrset) = match how {
                How::NoCreate => match self.vfs.lookup(c, cur.attr.ino, &name).await {
                    Ok(a) => (a, false, Bitmap::default()),
                    Err(e) => return err(w, status(&e)),
                },
                _ if ex.cfg.read_only => return err(w, ROFS),
                How::Create { guarded, set } => {
                    let (bm, set) = match set {
                        Ok(x) => x,
                        Err(DecodeError::Xdr) => return Err(XdrError),
                        Err(e) => return err(w, decode_err(e)),
                    };
                    let mode = set.mode.unwrap_or(0o644);
                    match self.vfs.create(c, cur.attr.ino, &name, mode, guarded).await {
                        Ok((a, true)) => {
                            let rest = SetAttr { mode: None, ..set };
                            let a = if rest.is_empty() {
                                a
                            } else {
                                match self.vfs.setattr(c, a.ino, rest).await {
                                    Ok(a) => a,
                                    Err(e) => return err(w, status(&e)),
                                }
                            };
                            (a, true, bm)
                        }
                        Ok((a, false)) => {
                            // UNCHECKED on an existing file: only a size of 0 applies.
                            let mut out = Bitmap::default();
                            let a = match set.size {
                                Some(sz) => {
                                    out.set(fa::SIZE);
                                    match self.vfs.setattr(c, a.ino, SetAttr { size: Some(sz), ..Default::default() }).await {
                                        Ok(a) => a,
                                        Err(e) => return err(w, status(&e)),
                                    }
                                }
                                None => a,
                            };
                            (a, false, out)
                        }
                        Err(VfsError::IsDir) => return err(w, ISDIR),
                        Err(e) => return err(w, status(&e)),
                    }
                }
                How::Exclusive { verf, set } => {
                    let at = u32::from_be_bytes(verf[0..4].try_into().unwrap()) as i64 * 1_000_000_000;
                    let mt = u32::from_be_bytes(verf[4..8].try_into().unwrap()) as i64 * 1_000_000_000;
                    let extra = match set {
                        Some(Ok((bm, s))) => {
                            if s.atime.is_some() || s.mtime.is_some() {
                                return err(w, INVAL);
                            }
                            Some((bm, s))
                        }
                        Some(Err(DecodeError::Xdr)) => return Err(XdrError),
                        Some(Err(e)) => return err(w, decode_err(e)),
                        None => None,
                    };
                    let mode = extra.as_ref().and_then(|e| e.1.mode).unwrap_or(0o644);
                    match self.vfs.create(c, cur.attr.ino, &name, mode, true).await {
                        Ok((a, _)) => {
                            let mut s = SetAttr { atime: Some(SetTime::At(at)), mtime: Some(SetTime::At(mt)), ..Default::default() };
                            let mut bm = Bitmap::default();
                            if let Some((b, x)) = extra {
                                s.uid = x.uid;
                                s.gid = x.gid;
                                s.size = x.size;
                                bm = b;
                            }
                            match self.vfs.setattr(c, a.ino, s).await {
                                Ok(a) => (a, true, bm),
                                Err(e) => return err(w, status(&e)),
                            }
                        }
                        Err(VfsError::Exist) => match self.vfs.lookup(c, cur.attr.ino, &name).await {
                            Ok(a) if a.kind == FileType::File && a.atime_ns == at && a.mtime_ns == mt => (a, false, Bitmap::default()),
                            Ok(_) => return err(w, EXIST),
                            Err(e) => return err(w, status(&e)),
                        },
                        Err(e) => return err(w, status(&e)),
                    }
                }
            };
            let after = self.refresh(&cur).await.change;
            let fobj = Obj { fh: Fh::of(ex.id, &attr), attr, export: Some(ex), caller: cur.caller.clone() };
            (fobj, created, before, after, attrset)
        } else {
            // CLAIM_FH / CLAIM_PREVIOUS: the current filehandle is the file.
            let ch = cur.attr.change;
            (cur.clone(), false, ch, ch, Bitmap::default())
        };
        match file.attr.kind {
            FileType::File => {}
            FileType::Dir => return err(w, ISDIR),
            FileType::Symlink => return err(w, SYMLINK),
            _ => return err(w, WRONG_TYPE),
        }
        if share_access & 2 != 0 && file.export.as_ref().is_none_or(|e| e.cfg.read_only) {
            return err(w, ROFS);
        }
        // Permission to open as asked (the creator always may).
        if !created {
            let mut mask = 0;
            if share_access & 1 != 0 {
                mask |= access::READ;
            }
            if share_access & 2 != 0 {
                mask |= access::MODIFY;
            }
            match self.vfs.access(&file.caller, file.attr.ino, mask).await {
                Ok(g) if g & mask == mask || file.caller.uid == file.attr.uid => {}
                Ok(_) => return err(w, ACCESS),
                Err(e) => return err(w, status(&e)),
            }
        }
        // Share reservations, then the open stateid (one per owner and file).
        let ino = file.attr.ino;
        let (sid, first) = {
            let mut s = self.v4.lock();
            for st in s.states.values() {
                if st.ino != ino {
                    continue;
                }
                if let StKind::Open { owner: o, access: a, deny: d } = &st.kind {
                    if st.client == client && *o == owner {
                        continue;
                    }
                    if (d & share_access) != 0 || (share_deny & a) != 0 {
                        return err(w, SHARE_DENIED);
                    }
                }
            }
            let existing = s.states.iter_mut().find(|(_, st)| {
                st.client == client && st.ino == ino && matches!(&st.kind, StKind::Open { owner: o, .. } if *o == owner)
            });
            match existing {
                Some((k, st)) => {
                    if let StKind::Open { access, deny, .. } = &mut st.kind {
                        *access |= share_access;
                        *deny |= share_deny;
                    }
                    st.seq += 1;
                    (Sid { seq: st.seq, other: *k }, false)
                }
                None => {
                    let other = self.v4.new_other(&mut s);
                    s.states.insert(other, St { client, ino, seq: 1, kind: StKind::Open { owner, access: share_access, deny: share_deny } });
                    (Sid { seq: 1, other }, true)
                }
            }
        };
        if first {
            if let Err(e) = self.vfs.open(&Caller::root(), ino, 0).await {
                self.v4.lock().states.remove(&sid.other);
                return err(w, status(&e));
            }
        }
        cx.cur = Some(file);
        cx.cur_sid = Some(sid);
        w.u32(OK);
        sid.write(w);
        change_info(w, before, after);
        w.u32(4); // OPEN4_RESULT_LOCKTYPE_POSIX
        attrset.write(w);
        w.u32(3).u32(0); // OPEN_DELEGATE_NONE_EXT, WND4_NOT_WANTED
        Ok(OK)
    }

    async fn op_close(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let _seqid = r.u32()?;
        let sid = Sid::read(r)?;
        let sid = if sid.is_current() { cx.cur_sid.unwrap_or(sid) } else { sid };
        let mut rel = Released::default();
        let res = {
            let mut s = self.v4.lock();
            match s.states.get(&sid.other) {
                Some(st) if Some(st.client) == cx.client && matches!(st.kind, StKind::Open { .. }) => {
                    if sid.seq != 0 && sid.seq < st.seq {
                        Err(OLD_STATEID)
                    } else {
                        let st = s.states.remove(&sid.other).unwrap();
                        rel.closes.push(st.ino);
                        // Lock stateids under this open go with it.
                        let locks: Vec<[u8; 12]> = s
                            .states
                            .iter()
                            .filter(|(_, x)| matches!(&x.kind, StKind::Lock { open, .. } if *open == sid.other))
                            .map(|(k, _)| *k)
                            .collect();
                        for k in locks {
                            if let Some(St { ino, kind: StKind::Lock { owner, .. }, .. }) = s.states.remove(&k) {
                                rel.locks.push((ino, owner));
                            }
                        }
                        Ok(())
                    }
                }
                _ => Err(BAD_STATEID),
            }
        };
        if let Err(e) = res {
            return err(w, e);
        }
        self.release(rel).await;
        cx.cur_sid = None;
        w.u32(OK).u32(u32::MAX).fixed(&[0; 12]); // the invalid special stateid
        Ok(OK)
    }

    async fn op_open_downgrade(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let sid = Sid::read(r)?;
        let _seqid = r.u32()?;
        let acc = r.u32()? & 3;
        let deny = r.u32()?;
        let sid = if sid.is_current() { cx.cur_sid.unwrap_or(sid) } else { sid };
        let mut s = self.v4.lock();
        let Some(st) = s.states.get_mut(&sid.other).filter(|st| Some(st.client) == cx.client) else {
            return err(w, BAD_STATEID);
        };
        let StKind::Open { access: a, deny: d, .. } = &mut st.kind else { return err(w, BAD_STATEID) };
        if acc == 0 || acc & !*a != 0 || deny & !*d != 0 {
            return err(w, INVAL);
        }
        *a = acc;
        *d = deny;
        st.seq += 1;
        let out = Sid { seq: st.seq, other: sid.other };
        drop(s);
        cx.cur_sid = Some(out);
        w.u32(OK);
        out.write(w);
        Ok(OK)
    }

    // ------------------------------------------------------------ locks

    fn lock_range(off: u64, len: u64) -> Result<(u64, u64), u32> {
        if len == 0 {
            return Err(INVAL);
        }
        if len == u64::MAX {
            return Ok((off, 0));
        }
        if off.checked_add(len).is_none() {
            return Err(INVAL);
        }
        Ok((off, len))
    }

    fn denied(w: &mut Writer, l: &Lock) {
        w.u32(DENIED).u64(l.start).u64(if l.len == 0 { u64::MAX } else { l.len });
        w.u32(if l.kind == LockKind::Write { 2 } else { 1 });
        let cid = l.owner.client.get(..8).map(|b| u64::from_be_bytes(b.try_into().unwrap())).unwrap_or(0);
        w.u64(cid).opaque(&l.owner.owner);
    }

    async fn op_lock(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let ltype = r.u32()?;
        let reclaim = r.bool()?;
        let off = r.u64()?;
        let len = r.u64()?;
        let new_owner = r.bool()?;
        let (open_sid, lock_sid, owner_bytes) = if new_owner {
            let _open_seq = r.u32()?;
            let os = Sid::read(r)?;
            let _lock_seq = r.u32()?;
            let _cid = r.u64()?;
            (Some(os), None, Some(r.opaque_max(1024)?.to_vec()))
        } else {
            let ls = Sid::read(r)?;
            let _seq = r.u32()?;
            (None, Some(ls), None)
        };
        let Some(client) = cx.client else { return err(w, SERVERFAULT) };
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        if o.attr.kind != FileType::File {
            return err(w, if o.attr.kind == FileType::Dir { ISDIR } else { INVAL });
        }
        let (start, l) = match Self::lock_range(off, len) {
            Ok(x) => x,
            Err(e) => return err(w, e),
        };
        let kind = match ltype {
            1 | 3 => LockKind::Read,
            2 | 4 => LockKind::Write,
            _ => return err(w, INVAL),
        };
        // Find or make the lock stateid.
        let (other, owner) = {
            let mut s = self.v4.lock();
            let grace = in_grace(&mut s);
            if reclaim && !grace {
                return err(w, NO_GRACE);
            }
            if !reclaim && grace {
                return err(w, GRACE);
            }
            match (open_sid, lock_sid) {
                (Some(os), _) => {
                    let os = if os.is_current() { cx.cur_sid.unwrap_or(os) } else { os };
                    let open_access = match s.states.get(&os.other) {
                        Some(St { client: c, ino, kind: StKind::Open { access, .. }, .. }) if *c == client && *ino == o.attr.ino => *access,
                        _ => return err(w, BAD_STATEID),
                    };
                    if kind == LockKind::Write && open_access & 2 == 0 {
                        return err(w, OPENMODE);
                    }
                    let owner = LockOwner { client: client.to_be_bytes().to_vec(), owner: owner_bytes.unwrap() };
                    let found = s
                        .states
                        .iter()
                        .find(|(_, st)| st.ino == o.attr.ino && matches!(&st.kind, StKind::Lock { owner: x, .. } if *x == owner))
                        .map(|(k, _)| *k);
                    let other = match found {
                        Some(k) => k,
                        None => {
                            let k = self.v4.new_other(&mut s);
                            s.states.insert(k, St { client, ino: o.attr.ino, seq: 0, kind: StKind::Lock { owner: owner.clone(), open: os.other } });
                            k
                        }
                    };
                    (other, owner)
                }
                (None, Some(ls)) => {
                    let ls = if ls.is_current() { cx.cur_sid.unwrap_or(ls) } else { ls };
                    match s.states.get(&ls.other) {
                        Some(St { client: c, ino, kind: StKind::Lock { owner, .. }, seq }) if *c == client && *ino == o.attr.ino => {
                            if ls.seq != 0 && ls.seq < *seq {
                                return err(w, OLD_STATEID);
                            }
                            (ls.other, owner.clone())
                        }
                        _ => return err(w, BAD_STATEID),
                    }
                }
                _ => unreachable!(),
            }
        };
        let lock = Lock { owner, kind, start, len: l };
        match self.vfs.lock(o.attr.ino, lock).await {
            Ok(()) => {
                let mut s = self.v4.lock();
                let Some(st) = s.states.get_mut(&other) else { return err(w, BAD_STATEID) };
                st.seq += 1;
                let sid = Sid { seq: st.seq, other };
                drop(s);
                cx.cur_sid = Some(sid);
                w.u32(OK);
                sid.write(w);
                Ok(OK)
            }
            Err(VfsError::LockConflict(h)) => {
                // Forget a lock stateid that never held anything.
                let mut s = self.v4.lock();
                if s.states.get(&other).is_some_and(|st| st.seq == 0) {
                    s.states.remove(&other);
                }
                drop(s);
                Self::denied(w, &h);
                Ok(DENIED)
            }
            Err(e) => err(w, status(&e)),
        }
    }

    async fn op_lockt(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let ltype = r.u32()?;
        let off = r.u64()?;
        let len = r.u64()?;
        let cid = r.u64()?;
        let owner = r.opaque_max(1024)?.to_vec();
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        if o.attr.kind != FileType::File {
            return err(w, if o.attr.kind == FileType::Dir { ISDIR } else { INVAL });
        }
        let (start, l) = match Self::lock_range(off, len) {
            Ok(x) => x,
            Err(e) => return err(w, e),
        };
        let kind = if ltype == 1 || ltype == 3 { LockKind::Read } else { LockKind::Write };
        let lock = Lock { owner: LockOwner { client: cid.to_be_bytes().to_vec(), owner }, kind, start, len: l };
        match self.vfs.test_lock(o.attr.ino, lock).await {
            Ok(None) => ok(w),
            Ok(Some(h)) => {
                Self::denied(w, &h);
                Ok(DENIED)
            }
            Err(e) => err(w, status(&e)),
        }
    }

    async fn op_locku(&self, cx: &mut Cx<'_>, r: &mut Reader<'_>, w: &mut Writer) -> OpResult {
        let _ltype = r.u32()?;
        let _seq = r.u32()?;
        let sid = Sid::read(r)?;
        let off = r.u64()?;
        let len = r.u64()?;
        let Some(o) = cx.cur.clone() else { return err(w, NOFILEHANDLE) };
        let (start, l) = match Self::lock_range(off, len) {
            Ok(x) => x,
            Err(e) => return err(w, e),
        };
        let sid = if sid.is_current() { cx.cur_sid.unwrap_or(sid) } else { sid };
        let owner = {
            let s = self.v4.lock();
            match s.states.get(&sid.other) {
                Some(St { client, ino, kind: StKind::Lock { owner, .. }, seq }) if Some(*client) == cx.client && *ino == o.attr.ino => {
                    if sid.seq != 0 && sid.seq < *seq {
                        return err(w, OLD_STATEID);
                    }
                    owner.clone()
                }
                _ => return err(w, BAD_STATEID),
            }
        };
        if let Err(e) = self.vfs.unlock(o.attr.ino, &owner, start, l).await {
            return err(w, status(&e));
        }
        let mut s = self.v4.lock();
        let Some(st) = s.states.get_mut(&sid.other) else { return err(w, BAD_STATEID) };
        st.seq += 1;
        let out = Sid { seq: st.seq, other: sid.other };
        drop(s);
        cx.cur_sid = Some(out);
        w.u32(OK);
        out.write(w);
        Ok(OK)
    }
}

enum SeqOutcome {
    New([u8; 16], usize),
    Replay(Vec<u8>),
    Err(u32),
}

fn ok(w: &mut Writer) -> OpResult {
    w.u32(OK);
    Ok(OK)
}

fn err(w: &mut Writer, st: u32) -> OpResult {
    w.u32(st);
    Ok(st)
}
