#!/usr/bin/env bash
# Check the gateway packaging on Linux, without installing anything:
# - systemd-analyze verify on the gateway units,
# - owfs-nfsd / owfs-s3d stop cleanly (exit 0) on SIGTERM, as systemd stops them,
# - owfs-nfsd reads --exports-file (comments, blank lines; a bad line fails),
# - packaging/build-deb.sh puts the gateway files in the owfs deb.
# Run in the tree after `cargo build --release`:
#   scripts/remote.sh run 'cargo build --release && scripts/gateway/packaging-check.sh'
set -euo pipefail
cd "$(dirname "$0")/../.."
BIN=target/release
WORK=$(mktemp -d)
PIDS=()
cleanup() {
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  rm -rf "$WORK"
}
trap cleanup EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

# 1. Unit files. Point ExecStart at the built binaries so verify can stat them.
if command -v systemd-analyze >/dev/null; then
  for u in owfs-nfsd owfs-s3d; do
    sed "s#/usr/bin/#$PWD/$BIN/#" packaging/systemd/$u.service > "$WORK/$u.service"
    # verify also loads the host's other units and prints their warnings;
    # keep only lines about our unit (minus the not-installed config files).
    systemd-analyze verify "$WORK/$u.service" 2>&1 | grep -F "$u.service" | grep -v 'EnvironmentFile\|/etc/owfs' | tee "$WORK/verify.$u" || true
    [ -s "$WORK/verify.$u" ] && fail "systemd-analyze verify $u"
  done
  echo "ok: units verify"
fi

# wait_log FILE PATTERN: wait up to 10 s for PATTERN in FILE.
wait_log() {
  for _ in $(seq 100); do grep -q "$2" "$1" 2>/dev/null && return 0; sleep 0.1; done
  cat "$1" >&2; fail "no '$2' in $1"
}
# stop PID LOG: SIGTERM, expect exit 0 and the shutdown log line.
stop() {
  kill -TERM "$1"
  local rc=0
  wait "$1" || rc=$?
  [ "$rc" = 0 ] || { cat "$2" >&2; fail "exit $rc after SIGTERM"; }
  grep -q 'shutting down' "$2" || fail "no shutdown log in $2"
}

# 2. owfs-nfsd: exports file + SIGTERM.
cat > "$WORK/exports" <<'EOF'
# comment line

/:rw,clients=127.0.0.1/32   # trailing comment
EOF
"$BIN/owfs-nfsd" --listen 127.0.0.1:0 --exports-file "$WORK/exports" --state-dir "$WORK/nfs" --backend mem >"$WORK/nfsd.log" 2>&1 &
PIDS+=($!)
wait_log "$WORK/nfsd.log" 'owfs-nfsd serving'
stop "${PIDS[-1]}" "$WORK/nfsd.log"
echo "ok: owfs-nfsd exports file, SIGTERM exit 0"

echo '/:bogus_option' > "$WORK/bad"
if "$BIN/owfs-nfsd" --listen 127.0.0.1:0 --exports-file "$WORK/bad" --backend mem >"$WORK/bad.log" 2>&1; then
  fail "bad exports file accepted"
fi
"$BIN/owfs-nfsd" --listen 127.0.0.1:0 --exports-file "$WORK/missing" --backend mem >"$WORK/missing.log" 2>&1 \
  && fail "missing exports file accepted"
grep -q missing "$WORK/missing.log" || fail "missing exports file: error doesn't name the file"
echo "ok: owfs-nfsd rejects bad/missing exports files"

# 3. owfs-s3d: SIGTERM.
"$BIN/owfs-s3d" --listen 127.0.0.1:0 --anonymous 0:0 --backend mem >"$WORK/s3d.log" 2>&1 &
PIDS+=($!)
wait_log "$WORK/s3d.log" 'owfs-s3d serving'
stop "${PIDS[-1]}" "$WORK/s3d.log"
echo "ok: owfs-s3d SIGTERM exit 0"

# 4. The deb (build-deb.sh needs the whole release build and dpkg-deb).
if command -v dpkg-deb >/dev/null && [ -x "$BIN/owfs-meta" ]; then
  OUT="$WORK/deb" packaging/build-deb.sh >/dev/null
  DEB=$(ls "$WORK"/deb/owfs-storage_*.deb)
  dpkg-deb -c "$DEB" > "$WORK/contents"
  for f in usr/bin/owfs-nfsd usr/bin/owfs-s3d usr/lib/libowfs_gw.so usr/include/owfs_gw.h \
           lib/systemd/system/owfs-nfsd.service lib/systemd/system/owfs-s3d.service \
           usr/share/doc/owfs/nfs-exports.example usr/share/doc/owfs/s3d-users.example \
           usr/share/doc/owfs/smb.conf.owfs.example; do
    grep -q "\./$f\$" "$WORK/contents" || fail "deb lacks $f"
  done
  grep -q 'vfs_owfs\|/vfs/owfs.so' "$WORK/contents" && fail "deb contains the GPLv3 Samba module"
  dpkg-deb -I "$DEB" prerm | grep -q 'owfs-nfsd owfs-s3d' || fail "prerm doesn't stop the gateways"
  echo "ok: deb has the gateway files and no GPLv3 module"
fi
echo "packaging-check: all passed"
