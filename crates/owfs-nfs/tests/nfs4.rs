//! NFSv4.1 COMPOUNDs over TCP against MemFs.

use owfs_nfs::rpc::{Client, Cred};
use owfs_nfs::xdr::{Reader, Writer};
use owfs_nfs::{ExportConfig, NfsServer};
use owfs_vfs::{Caller, MemFs, Vfs};
use std::net::SocketAddr;
use std::sync::Arc;

const NFS: u32 = 100003;
const ROOT: Cred = Cred::None;

fn sys(uid: u32) -> Cred {
    Cred::Sys { stamp: 0, machine: "t".into(), uid, gid: uid, gids: vec![] }
}

async fn start_with(fs: Arc<MemFs>, exports: &[&str]) -> SocketAddr {
    let ex = exports.iter().map(|e| ExportConfig::parse(e).unwrap()).collect();
    let srv = Arc::new(NfsServer::new(fs, ex).await.unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(owfs_nfs::rpc::serve(srv, l));
    addr
}

/// One NFSv4.1 client: connection, client id, session, slot 0 sequence.
struct C4 {
    rpc: Client,
    cred: Cred,
    clientid: u64,
    session: [u8; 16],
    seq: u32,
}

/// Op encoders append (opcode, args) to a COMPOUND.
struct Ops {
    w: Writer,
    n: u32,
}

impl Ops {
    fn new() -> Self {
        Ops { w: Writer::new(), n: 0 }
    }
    fn op(&mut self, code: u32) -> &mut Writer {
        self.n += 1;
        self.w.u32(code);
        &mut self.w
    }
}

/// The reply of a COMPOUND: overall status and a reader positioned at the
/// first op result.
struct Res {
    status: u32,
    body: Vec<u8>,
    at: usize,
}

impl Res {
    fn reader(&self) -> Reader<'_> {
        Reader::new(&self.body[self.at..])
    }
}

async fn compound(rpc: &mut Client, cred: &Cred, ops: Ops) -> Res {
    let mut w = Writer::new();
    w.string("t").u32(1).u32(ops.n);
    w.buf.extend_from_slice(&ops.w.buf);
    let body = rpc.call(NFS, 4, 1, cred, &w.buf).await.unwrap();
    let mut r = Reader::new(&body);
    let status = r.u32().unwrap();
    r.opaque().unwrap();
    r.u32().unwrap();
    let at = r.pos();
    Res { status, body, at }
}

/// Expect op `code` with status OK next.
fn expect(r: &mut Reader, code: u32) {
    assert_eq!(r.u32().unwrap(), code, "op code");
    assert_eq!(r.u32().unwrap(), 0, "status of op {code}");
}

fn sequence_args(w: &mut Writer, sid: &[u8; 16], seq: u32) {
    w.fixed(sid).u32(seq).u32(0).u32(0).bool(true);
}

fn skip_sequence(r: &mut Reader) {
    expect(r, 53);
    r.array::<16>().unwrap();
    for _ in 0..5 {
        r.u32().unwrap();
    }
}

impl C4 {
    async fn connect(addr: SocketAddr, owner: &str, cred: Cred) -> C4 {
        let mut rpc = Client::connect(addr).await.unwrap();
        let mut ops = Ops::new();
        let w = ops.op(42);
        w.fixed(&[1; 8]).opaque(owner.as_bytes()).u32(0).u32(0).u32(0);
        let res = compound(&mut rpc, &cred, ops).await;
        assert_eq!(res.status, 0);
        let mut r = res.reader();
        expect(&mut r, 42);
        let clientid = r.u64().unwrap();
        let csseq = r.u32().unwrap();
        let mut ops = Ops::new();
        let w = ops.op(43);
        w.u64(clientid).u32(csseq).u32(0);
        for _ in 0..2 {
            w.u32(0).u32(1 << 20).u32(1 << 20).u32(4096).u32(16).u32(8).u32(0);
        }
        w.u32(0x40000000).u32(1).u32(0); // cb program, one AUTH_NONE sec parm
        let res = compound(&mut rpc, &cred, ops).await;
        assert_eq!(res.status, 0);
        let mut r = res.reader();
        expect(&mut r, 43);
        let session = r.array::<16>().unwrap();
        let mut c = C4 { rpc, cred, clientid, session, seq: 0 };
        // RECLAIM_COMPLETE, as Linux does.
        let mut ops = c.seq_ops();
        ops.op(58).bool(false);
        assert_eq!(c.run(ops).await.status, 0);
        c
    }

    fn seq_ops(&mut self) -> Ops {
        self.seq += 1;
        let mut ops = Ops::new();
        let sid = self.session;
        let seq = self.seq;
        sequence_args(ops.op(53), &sid, seq);
        ops
    }

    async fn run(&mut self, ops: Ops) -> Res {
        compound(&mut self.rpc, &self.cred.clone(), ops).await
    }

    /// PUTROOTFH + LOOKUP path components + GETFH.
    async fn fh(&mut self, path: &[&str]) -> Result<Vec<u8>, u32> {
        let mut ops = self.seq_ops();
        ops.op(24);
        for p in path {
            ops.op(15).string(p);
        }
        ops.op(10);
        let res = self.run(ops).await;
        if res.status != 0 {
            return Err(res.status);
        }
        let mut r = res.reader();
        skip_sequence(&mut r);
        expect(&mut r, 24);
        for _ in path {
            expect(&mut r, 15);
        }
        expect(&mut r, 10);
        Ok(r.opaque().unwrap().to_vec())
    }

    /// OPEN (create unchecked or plain) → (stateid, filehandle).
    async fn open(&mut self, dir: &[u8], name: &str, owner: &str, access: u32, deny: u32, create: bool) -> Result<([u8; 16], Vec<u8>), u32> {
        let mut ops = self.seq_ops();
        ops.op(22).opaque(dir);
        let w = ops.op(18);
        w.u32(0).u32(access).u32(deny).u64(self.clientid).opaque(owner.as_bytes());
        if create {
            w.u32(1).u32(0); // OPEN4_CREATE, UNCHECKED4
            w.u32(2).u32(0).u32(1 << (33 - 32)); // bitmap {0, MODE}
            let mut l = Writer::new();
            l.u32(0o644);
            w.opaque(&l.buf);
        } else {
            w.u32(0);
        }
        w.u32(0).string(name); // CLAIM_NULL
        ops.op(10);
        let res = self.run(ops).await;
        if res.status != 0 {
            return Err(res.status);
        }
        let mut r = res.reader();
        skip_sequence(&mut r);
        expect(&mut r, 22);
        expect(&mut r, 18);
        let sid = r.array::<16>().unwrap();
        r.bool().unwrap();
        r.u64().unwrap();
        r.u64().unwrap();
        r.u32().unwrap(); // rflags
        let n = r.u32().unwrap();
        for _ in 0..n {
            r.u32().unwrap();
        }
        assert_eq!(r.u32().unwrap(), 3); // OPEN_DELEGATE_NONE_EXT
        r.u32().unwrap();
        expect(&mut r, 10);
        Ok((sid, r.opaque().unwrap().to_vec()))
    }

    async fn write(&mut self, fh: &[u8], sid: &[u8; 16], off: u64, data: &[u8]) -> u32 {
        let mut ops = self.seq_ops();
        ops.op(22).opaque(fh);
        ops.op(38).fixed(sid).u64(off).u32(2).opaque(data);
        self.run(ops).await.status
    }

    async fn read(&mut self, fh: &[u8], sid: &[u8; 16], off: u64, n: u32) -> Result<Vec<u8>, u32> {
        let mut ops = self.seq_ops();
        ops.op(22).opaque(fh);
        ops.op(25).fixed(sid).u64(off).u32(n);
        let res = self.run(ops).await;
        if res.status != 0 {
            return Err(res.status);
        }
        let mut r = res.reader();
        skip_sequence(&mut r);
        expect(&mut r, 22);
        expect(&mut r, 25);
        r.bool().unwrap();
        Ok(r.opaque().unwrap().to_vec())
    }

    async fn close(&mut self, fh: &[u8], sid: &[u8; 16]) -> u32 {
        let mut ops = self.seq_ops();
        ops.op(22).opaque(fh);
        ops.op(4).u32(0).fixed(sid);
        self.run(ops).await.status
    }

    /// LOCK with a new lock owner; Ok(lock stateid) or Err(status).
    async fn lock(&mut self, fh: &[u8], open: &[u8; 16], owner: &str, write: bool, off: u64, len: u64) -> Result<[u8; 16], u32> {
        let mut ops = self.seq_ops();
        ops.op(22).opaque(fh);
        let w = ops.op(12);
        w.u32(if write { 2 } else { 1 }).bool(false).u64(off).u64(len);
        w.bool(true).u32(0).fixed(open).u32(0).u64(self.clientid).opaque(owner.as_bytes());
        let res = self.run(ops).await;
        if res.status != 0 {
            return Err(res.status);
        }
        let mut r = res.reader();
        skip_sequence(&mut r);
        expect(&mut r, 22);
        expect(&mut r, 12);
        Ok(r.array::<16>().unwrap())
    }
}

#[tokio::test]
async fn session_open_io_close() {
    let fs = Arc::new(MemFs::new());
    let addr = start_with(fs.clone(), &["/:no_root_squash"]).await;
    let mut c = C4::connect(addr, "client-a", sys(0)).await;
    let root = c.fh(&[]).await.unwrap();
    let (sid, fh) = c.open(&root, "f", "o1", 3, 0, true).await.unwrap();
    assert_eq!(c.write(&fh, &sid, 0, b"hello v4").await, 0);
    assert_eq!(c.read(&fh, &sid, 6, 10).await.unwrap(), b"v4");
    // The file is in the shared namespace.
    let a = fs.lookup(&Caller::root(), fs.root(), "f").await.unwrap();
    assert_eq!(a.size, 8);
    assert_eq!(c.close(&fh, &sid).await, 0);
    // The stateid is gone; anonymous stateid reads still work.
    assert_eq!(c.read(&fh, &sid, 0, 1).await.unwrap_err(), 10025);
    assert_eq!(c.read(&fh, &[0; 16], 0, 5).await.unwrap(), b"hello");
    // Lookups of missing names.
    assert_eq!(c.fh(&["nope"]).await.unwrap_err(), 2);

    // GETATTR type/size/mode/change.
    let mut ops = c.seq_ops();
    ops.op(22).opaque(&fh);
    let w = ops.op(9);
    w.u32(2).u32((1 << 1) | (1 << 3) | (1 << 4)).u32(1 << (33 - 32));
    let res = c.run(ops).await;
    assert_eq!(res.status, 0);
    let mut r = res.reader();
    skip_sequence(&mut r);
    expect(&mut r, 22);
    expect(&mut r, 9);
    let n = r.u32().unwrap();
    for _ in 0..n {
        r.u32().unwrap();
    }
    let list = r.opaque().unwrap();
    let mut l = Reader::new(list);
    assert_eq!(l.u32().unwrap(), 1); // NF4REG
    let change = l.u64().unwrap();
    assert!(change > 0);
    assert_eq!(l.u64().unwrap(), 8);
    assert_eq!(l.u32().unwrap(), 0o644);

    // mkdir via CREATE, READDIR sees both.
    let mut ops = c.seq_ops();
    ops.op(22).opaque(&root);
    let w = ops.op(6);
    w.u32(2).string("d").u32(0).opaque(&[]);
    assert_eq!(c.run(ops).await.status, 0);
    let mut ops = c.seq_ops();
    ops.op(22).opaque(&root);
    ops.op(26).u64(0).fixed(&[0; 8]).u32(4096).u32(8192).u32(1).u32(1 << 20); // FILEID
    let res = c.run(ops).await;
    assert_eq!(res.status, 0);
    let mut r = res.reader();
    skip_sequence(&mut r);
    expect(&mut r, 22);
    expect(&mut r, 26);
    r.array::<8>().unwrap();
    let mut names = Vec::new();
    while r.bool().unwrap() {
        r.u64().unwrap();
        names.push(r.string().unwrap().to_string());
        let n = r.u32().unwrap();
        for _ in 0..n {
            r.u32().unwrap();
        }
        r.opaque().unwrap();
    }
    assert!(r.bool().unwrap());
    names.sort();
    assert_eq!(names, ["d", "f"]);

    // RENAME (SAVEFH source dir, current = target dir) and REMOVE.
    let d = c.fh(&["d"]).await.unwrap();
    let mut ops = c.seq_ops();
    ops.op(22).opaque(&root);
    ops.op(32);
    ops.op(22).opaque(&d);
    ops.op(29).string("f").string("g");
    assert_eq!(c.run(ops).await.status, 0);
    assert!(c.fh(&["d", "g"]).await.is_ok());
    let mut ops = c.seq_ops();
    ops.op(22).opaque(&d);
    ops.op(28).string("g");
    assert_eq!(c.run(ops).await.status, 0);
}

#[tokio::test]
async fn replay_cache_and_sequencing() {
    let addr = start_with(Arc::new(MemFs::new()), &["/:no_root_squash"]).await;
    let mut c = C4::connect(addr, "client-r", sys(0)).await;
    let root = c.fh(&[]).await.unwrap();
    // A non-idempotent op, then the exact same request again (same seq):
    // the cached reply comes back instead of EXIST.
    let build = |c: &C4, seq: u32| {
        let mut ops = Ops::new();
        sequence_args(ops.op(53), &c.session, seq);
        ops.op(22).opaque(&root);
        let w = ops.op(6);
        w.u32(2).string("once").u32(0).opaque(&[]);
        ops
    };
    c.seq += 1;
    let seq = c.seq;
    let first = c.run(build(&c, seq)).await;
    assert_eq!(first.status, 0);
    let again = c.run(build(&c, seq)).await;
    assert_eq!(again.body, first.body);
    // Skipping ahead is misordered.
    let res = c.run(build(&c, seq + 5)).await;
    assert_eq!(res.status, 10063);
    // A fresh request with the next seq really runs: EXIST.
    c.seq += 1;
    let seq = c.seq;
    assert_eq!(c.run(build(&c, seq)).await.status, 17);
    // Ops outside a session are refused.
    let mut ops = Ops::new();
    ops.op(24);
    assert_eq!(compound(&mut c.rpc, &sys(0), ops).await.status, 10071);
    // Minor version 0 isn't offered.
    let mut w = Writer::new();
    w.string("").u32(0).u32(0);
    let b = c.rpc.call(NFS, 4, 1, &ROOT, &w.buf).await.unwrap();
    assert_eq!(Reader::new(&b).u32().unwrap(), 10021);
}

#[tokio::test]
async fn locks_and_shares_between_clients() {
    let addr = start_with(Arc::new(MemFs::new()), &["/:no_root_squash"]).await;
    let mut a = C4::connect(addr, "client-a", sys(0)).await;
    let mut b = C4::connect(addr, "client-b", sys(0)).await;
    let root = a.fh(&[]).await.unwrap();
    let (asid, fh) = a.open(&root, "f", "oa", 3, 0, true).await.unwrap();
    let (bsid, _) = b.open(&root, "f", "ob", 3, 0, false).await.unwrap();
    let la = a.lock(&fh, &asid, "la", true, 0, 100).await.unwrap();
    // b conflicts on an overlapping write lock, not on a disjoint one.
    assert_eq!(b.lock(&fh, &bsid, "lb", true, 50, 10).await.unwrap_err(), 10010);
    let lb = b.lock(&fh, &bsid, "lb", true, 100, 10).await.unwrap();
    // LOCKU frees a's range; b can take it now.
    let mut ops = a.seq_ops();
    ops.op(22).opaque(&fh);
    ops.op(14).u32(2).u32(0).fixed(&la).u64(0).u64(100);
    assert_eq!(a.run(ops).await.status, 0);
    let mut ops = b.seq_ops();
    ops.op(22).opaque(&fh);
    let w = ops.op(12);
    w.u32(2).bool(false).u64(0).u64(u64::MAX).bool(false).fixed(&lb).u32(0);
    let res = b.run(ops).await;
    // a's lock is gone and b's own lock at 100..110 merges: b now holds 0..EOF.
    assert_eq!(res.status, 0);
    assert_eq!(a.lock(&fh, &asid, "la", false, 5, 1).await.unwrap_err(), 10010);
    // Closing b's open releases its locks: a can lock everything.
    assert_eq!(b.close(&fh, &bsid).await, 0);
    a.lock(&fh, &asid, "la2", true, 0, u64::MAX).await.unwrap();

    // Share deny: a opens with DENY_WRITE; b's write open is refused.
    let (_s, _) = a.open(&root, "g", "oa", 1, 2, true).await.unwrap();
    assert_eq!(b.open(&root, "g", "ob", 2, 0, false).await.unwrap_err(), 10015);
    assert!(b.open(&root, "g", "ob", 1, 0, false).await.is_ok());
}

#[tokio::test]
async fn pseudo_filesystem() {
    let fs = Arc::new(MemFs::new());
    let r = Caller::root();
    let a = fs.mkdir(&r, fs.root(), "a", 0o755).await.unwrap();
    fs.mkdir(&r, fs.root(), "secret", 0o755).await.unwrap();
    let b = fs.mkdir(&r, a.ino, "b", 0o755).await.unwrap();
    fs.mkdir(&r, a.ino, "hidden", 0o755).await.unwrap();
    fs.create(&r, b.ino, "inside", 0o644, true).await.unwrap();
    let addr = start_with(fs, &["/a/b:no_root_squash"]).await;
    let mut c = C4::connect(addr, "client-p", sys(0)).await;
    // Only the path to the export is visible above it.
    assert!(c.fh(&["a"]).await.is_ok());
    assert_eq!(c.fh(&["secret"]).await.unwrap_err(), 2);
    assert_eq!(c.fh(&["a", "hidden"]).await.unwrap_err(), 2);
    assert!(c.fh(&["a", "b", "inside"]).await.is_ok());
    // The pseudo filesystem is read-only.
    let pa = c.fh(&["a"]).await.unwrap();
    let mut ops = c.seq_ops();
    ops.op(22).opaque(&pa);
    let w = ops.op(6);
    w.u32(2).string("x").u32(0).opaque(&[]);
    assert_eq!(c.run(ops).await.status, 30);
}
