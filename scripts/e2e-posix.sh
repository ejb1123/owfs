#!/usr/bin/env bash
# POSIX conformance through the FUSE mount: a private cluster (6 chunk
# servers on image files in tmpfs, one metadata server with its journal on an
# image file), mounted as root with --allow-other, then pjdfstest.
#
#   scripts/remote.sh run 'cargo build --release -q -p owfs-meta -p owfs-chunkserver -p owfs-fuse && scripts/e2e-posix.sh [tests/subdir ...]'
#
# Ports 173xx and /tmp/owfs-posix-$USER only: safe next to the shared cluster
# and other agents. pjdfstest is built from source into $PJD (see below).
# Exit status: 0 if every test file passed. Writes a summary of failing test
# files and assertions to $W/summary.txt.
set -uo pipefail

BIN=${BIN:-./target/release}
PJD=${PJD:-/var/lib/posixfs/pjdfstest}
W=/tmp/owfs-posix-$USER
MNT=$W/mnt
BASE=${OWFS_POSIX_PORT:-17460}
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
# WRITEBACK=1: mount with the kernel writeback cache.
FUSE_FLAGS=""
[ "${WRITEBACK:-0}" = 1 ] && FUSE_FLAGS="--writeback-cache"
PIDS=()

cleanup() {
  sudo fusermount3 -u "$MNT" 2>/dev/null || sudo umount -l "$MNT" 2>/dev/null || true
  [ -n "${FUSE_PID:-}" ] && sudo kill "$FUSE_PID" 2>/dev/null
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT
wait_http() { curl -sf -H "Authorization: Bearer $OWFS_TOKEN" --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }

if [ ! -x "$PJD/pjdfstest" ]; then
  echo "building pjdfstest in $PJD"
  sudo mkdir -p "$(dirname "$PJD")" && sudo chown "$USER": "$(dirname "$PJD")"
  [ -d "$PJD" ] || git clone -q https://github.com/pjd/pjdfstest "$PJD"
  # No autoconf on the server: the one C file builds with a hand-written config.h.
  cat > "$PJD/config.h" <<'EOF'
#define _GNU_SOURCE 1
#define HAVE_SYS_SYSMACROS_H 1
#define HAVE_FACCESSAT 1
#define HAVE_FCHMODAT 1
#define HAVE_FCHOWNAT 1
#define HAVE_FSTATAT 1
#define HAVE_LINKAT 1
#define HAVE_MKDIRAT 1
#define HAVE_MKFIFOAT 1
#define HAVE_MKNODAT 1
#define HAVE_OPENAT 1
#define HAVE_POSIX_FALLOCATE 1
#define HAVE_READLINKAT 1
#define HAVE_RENAMEAT 1
#define HAVE_SYMLINKAT 1
#define HAVE_UNLINKAT 1
#define HAVE_UTIMENSAT 1
#define HAVE_STRUCT_STAT_ST_ATIM 1
#define HAVE_STRUCT_STAT_ST_MTIM 1
#define HAVE_STRUCT_STAT_ST_CTIM 1
EOF
  gcc -O2 -o "$PJD/pjdfstest" "$PJD/pjdfstest.c" || exit 1
fi

cleanup 2>/dev/null
for p in $(seq $BASE $((BASE + 6))); do
  if ss -ltn | grep -q ":$p "; then echo "port $p is in use: set OWFS_POSIX_PORT"; exit 1; fi
done
rm -rf "$W" && mkdir -p "$MNT"
CS=()
for i in 1 2 3 4 5 6; do
  port=$((BASE + i))
  $BIN/owfs-chunkserver --listen 127.0.0.1:$port --device $W/cs$i.img --create-size 256M >$W/cs$i.log 2>&1 &
  PIDS+=($!)
  CS+=(--chunkserver "http://127.0.0.1:$port")
done
for i in 1 2 3 4 5 6; do wait_http "http://127.0.0.1:$((BASE + i))/health" || { echo "chunk server $i did not start"; tail $W/cs$i.log; exit 1; }; done
truncate -s 256M $W/meta.img
$BIN/owfs-meta --listen 127.0.0.1:$BASE --device $W/meta.img --format "${CS[@]}" --layout 4+2 --chunk-size 64K >$W/meta.log 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$BASE/config" || { echo "metadata server did not start"; tail $W/meta.log; exit 1; }

sudo env OWFS_TOKEN="$OWFS_TOKEN" $BIN/owfs-fuse --meta http://127.0.0.1:$BASE --allow-other $FUSE_FLAGS "$MNT" >$W/fuse.log 2>&1 &
FUSE_PID=$!
for _ in $(seq 100); do mountpoint -q "$MNT" && break; sleep 0.1; done
mountpoint -q "$MNT" || { echo "mount did not appear"; tail $W/fuse.log; exit 1; }
echo "mounted $MNT (fuse pid $FUSE_PID)"

# Two mounts (W7: reader caching revoked by the first write elsewhere).
MNT2=$W/mnt2
mkdir -p "$MNT2"
sudo env OWFS_TOKEN="$OWFS_TOKEN" $BIN/owfs-fuse --meta http://127.0.0.1:$BASE --allow-other $FUSE_FLAGS "$MNT2" >$W/fuse2.log 2>&1 &
FUSE2_PID=$!
for _ in $(seq 100); do mountpoint -q "$MNT2" && break; sleep 0.1; done
two_ok=1
w7() { if [ "$2" = "$3" ]; then echo "  ok   $1"; else echo "  FAIL $1: got [$2], want [$3]"; two_ok=0; fi; }
echo "== two mounts"
if [ "${WRITEBACK:-0}" = 1 ]; then
  # A writeback-cache mount keeps a cached file's size (the kernel ignores
  # the server's), so cross-mount rewrites aren't coherent: documented,
  # not checked.
  echo "  skip (writeback cache: single-client mode)"
else
echo v1 | sudo tee "$MNT/shared" >/dev/null
w7 "second mount reads" "$(sudo cat "$MNT2/shared")" v1
w7 "cached read" "$(sudo cat "$MNT2/shared")" v1
echo v2-longer | sudo tee "$MNT/shared" >/dev/null
w7 "write on one mount is seen by the other's cache" "$(sudo cat "$MNT2/shared")" v2-longer
sudo bash -c "exec 3<'$MNT2/shared'; read -r a <&3; echo v3-held | tee '$MNT/shared' >/dev/null; cat '$MNT2/shared'" > $W/held.txt
w7 "reader holding the file open sees the new data" "$(cat $W/held.txt)" v3-held
for i in $(seq 20); do echo "round $i" | sudo tee "$MNT/shared" >/dev/null; got=$(sudo cat "$MNT2/shared"); [ "$got" = "round $i" ] || break; done
w7 "20 alternating write/read rounds" "$got" "round 20"
fi
sudo fusermount3 -u "$MNT2" 2>/dev/null; sudo kill $FUSE2_PID 2>/dev/null

TESTS=("$@")
[ ${#TESTS[@]} -eq 0 ] && TESTS=(tests)
ARGS=()
for t in "${TESTS[@]}"; do ARGS+=("$PJD/$t"); done
sudo mkdir -p "$MNT/pjd"
# pjdfstest runs as root and switches uids itself.
(cd "$MNT/pjd" && sudo prove -r "${ARGS[@]}") >$W/prove.log 2>&1
rc=$?
grep -E "^/.*\.t \.\." $W/prove.log | grep -v " ok$" > $W/summary.txt
grep -E "^Failed|^Result|^Files=" $W/prove.log >> $W/summary.txt
tail -n 40 $W/prove.log
echo "--- failing files: $(grep -c '\.t \.\.' $W/summary.txt)"
[ $two_ok = 1 ] || { echo "two-mount checks failed"; exit 1; }
exit $rc
