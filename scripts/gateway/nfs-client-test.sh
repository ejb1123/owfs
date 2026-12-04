#!/usr/bin/env bash
# Linux kernel NFS client against owfs-nfsd (in-memory backend) on 127.0.0.1.
#
#   scripts/remote.sh run 'cargo build --release -p owfs-nfs && sudo scripts/gateway/nfs-client-test.sh'
#
# Uses the kernel's own mount option parsing (`mount -i`), so neither
# nfs-common nor rpcbind is needed: explicit port= / mountport=. Port is
# per worktree so several agents can run it at once. Cleans up after itself.
set -euo pipefail
cd "$(dirname "$0")/../.."
BIN=${BIN:-target/release/owfs-nfsd}
BACKEND=${BACKEND:-mem}   # or owfs:<meta url> (scripts/gateway/cluster-e2e.sh)
PORT=${PORT:-$((20000 + $(echo -n "$PWD" | cksum | cut -d' ' -f1) % 10000))}
WORK=$(mktemp -d /tmp/owfs-nfs-test.XXXXXX); chmod 755 "$WORK"
MNT=$WORK/mnt
LOG=$WORK/nfsd.log
PID=
fail() { echo "FAIL: $*" >&2; exit 1; }
cleanup() {
  for m in "$MNT"/*; do mountpoint -q "$m" 2>/dev/null && umount -f -l "$m" || true; done
  [ -n "$PID" ] && kill "$PID" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT
modprobe nfs 2>/dev/null || true
modprobe nfsv3 2>/dev/null || true
modprobe nfsv4 2>/dev/null || true

RUST_LOG=${RUST_LOG:-info} "$BIN" --listen 127.0.0.1:$PORT --export /:no_root_squash --backend "$BACKEND" >"$LOG" 2>&1 &
PID=$!
for _ in $(seq 50); do grep -q serving "$LOG" && break; sleep 0.1; done
grep -q serving "$LOG" || { cat "$LOG"; fail "owfs-nfsd didn't start"; }

# Run the same workload on one mount; $1 = label, $2 = mount dir.
workload() {
  local t=$1 d=$2
  echo "== $t: basic file ops"
  mkdir -p "$d/$t/sub/deep"
  echo hello >"$d/$t/a.txt"
  [ "$(cat "$d/$t/a.txt")" = hello ] || fail "$t read back"
  dd if=/dev/urandom of="$WORK/$t.big" bs=1M count=24 status=none
  cp "$WORK/$t.big" "$d/$t/big"
  sync
  cmp "$WORK/$t.big" "$d/$t/big" || fail "$t big file differs"
  # Random overwrites with O_DIRECT reads to bypass the client cache.
  python3 - "$d/$t/big" "$WORK/$t.big" <<'EOF'
import os, random, sys
nfs, ref = sys.argv[1], sys.argv[2]
random.seed(7)
fn, fr = os.open(nfs, os.O_RDWR), os.open(ref, os.O_RDWR)
size = os.fstat(fr).st_size
for i in range(300):
    off = random.randrange(0, size + 65536)
    n = random.randrange(1, 70000)
    data = os.urandom(n)
    os.pwrite(fn, data, off); os.pwrite(fr, data, off)
    if i % 50 == 0:
        t = random.randrange(0, size)
        os.ftruncate(fn, t); os.ftruncate(fr, t)
os.fsync(fn); os.close(fn); os.close(fr)
EOF
  echo 3 >/proc/sys/vm/drop_caches
  cmp "$WORK/$t.big" "$d/$t/big" || fail "$t random writes differ"
  echo "== $t: rename / link / symlink / chmod / truncate"
  mv "$d/$t/a.txt" "$d/$t/sub/b.txt"
  ln "$d/$t/sub/b.txt" "$d/$t/hard"
  [ "$(stat -c %h "$d/$t/hard")" = 2 ] || fail "$t link count"
  ln -s sub/b.txt "$d/$t/sym"
  [ "$(cat "$d/$t/sym")" = hello ] || fail "$t symlink"
  [ "$(readlink "$d/$t/sym")" = sub/b.txt ] || fail "$t readlink"
  chmod 600 "$d/$t/hard"
  [ "$(stat -c %a "$d/$t/sub/b.txt")" = 600 ] || fail "$t chmod via link"
  truncate -s 3 "$d/$t/hard"
  [ "$(cat "$d/$t/sub/b.txt")" = hel ] || fail "$t truncate"
  mkfifo "$d/$t/fifo"
  [ -p "$d/$t/fifo" ] || fail "$t mkfifo"
  echo "== $t: many files + readdir"
  for i in $(seq 1 600); do : >"$d/$t/sub/deep/f$i"; done
  [ "$(ls "$d/$t/sub/deep" | wc -l)" = 600 ] || fail "$t readdir count"
  rm -f "$d/$t/sub/deep"/f1*
  [ "$(ls "$d/$t/sub/deep" | wc -l)" = $((600 - 111)) ] || fail "$t after rm"
  echo "== $t: permissions as an unprivileged user"
  mkdir "$d/$t/pub" && chmod 1777 "$d/$t/pub"
  setpriv --reuid=1000 --regid=1000 --clear-groups sh -c "echo mine >'$d/$t/pub/u'" || fail "$t user write"
  [ "$(stat -c %u "$d/$t/pub/u")" = 1000 ] || fail "$t owner"
  if setpriv --reuid=1001 --regid=1001 --clear-groups rm -f "$d/$t/pub/u" 2>/dev/null; then fail "$t sticky"; fi
  if setpriv --reuid=1001 --regid=1001 --clear-groups sh -c "echo x >'$d/$t/sub/b.txt'" 2>/dev/null; then fail "$t perm"; fi
  echo "== $t: rm -r"
  rm -rf "$d/$t"
  [ ! -e "$d/$t" ] || fail "$t rm -r"
}

mkdir -p "$MNT/v3" "$MNT/v41" "$MNT/v42"
mount -i -t nfs -o vers=3,proto=tcp,port=$PORT,mountport=$PORT,mountproto=tcp,nolock,addr=127.0.0.1,mountaddr=127.0.0.1 \
  127.0.0.1:/ "$MNT/v3" || { cat "$LOG"; fail "v3 mount"; }
workload v3 "$MNT/v3"

mount -i -t nfs4 -o vers=4.1,proto=tcp,port=$PORT,addr=127.0.0.1,clientaddr=127.0.0.1 127.0.0.1:/ "$MNT/v41" \
  || { cat "$LOG"; dmesg | tail -5; fail "v4.1 mount"; }
workload v41 "$MNT/v41"

echo "== v4.1: byte-range locks between two processes"
touch "$MNT/v41/lockf"
python3 - "$MNT/v41/lockf" <<'EOF'
import fcntl, os, sys, time
p = sys.argv[1]
r, w = os.pipe()
if os.fork() == 0:
    f = open(p, "r+"); fcntl.lockf(f, fcntl.LOCK_EX, 100, 0)
    os.write(w, b"x"); time.sleep(2); os._exit(0)
os.read(r, 1)
f = open(p, "r+")
try:
    fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB, 10, 50); print("FAIL: lock not exclusive"); sys.exit(1)
except OSError:
    pass
fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB, 10, 200)   # disjoint range: fine
fcntl.lockf(f, fcntl.LOCK_EX, 10, 50)                     # blocks until the child exits
os.wait(); print("locks ok")
EOF

mount -i -t nfs4 -o vers=4.2,proto=tcp,port=$PORT,addr=127.0.0.1,clientaddr=127.0.0.1 127.0.0.1:/ "$MNT/v42" \
  || { cat "$LOG"; fail "v4.2 mount"; }
echo "== cross-version: v3 writes, v4.2 reads"
echo shared >"$MNT/v3/x"; sync
[ "$(cat "$MNT/v42/x")" = shared ] || fail "cross-version read"
rm "$MNT/v42/x"
echo 3 >/proc/sys/vm/drop_caches
[ ! -e "$MNT/v3/x" ] || fail "cross-version delete"
echo "ALL NFS CLIENT TESTS PASSED"
