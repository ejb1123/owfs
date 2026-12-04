#!/usr/bin/env bash
# Samba + vfs_owfs (in-memory backend) on 127.0.0.1, exercised with
# smbclient and the kernel CIFS client.
#
#   scripts/remote.sh run 'cargo build --release -p owfs-capi && sudo scripts/gateway/build-samba.sh && sudo scripts/gateway/smb-client-test.sh'
#
# smbd binds 127.0.0.1 only, on a per-worktree port; its config, passdb
# and logs live in a temp dir that is removed afterwards. The SMB user is
# $SMB_USER (an existing local account, default: the sudo caller), with a
# throwaway password in the temp passdb only.
set -euo pipefail
cd "$(dirname "$0")/../.."
PREFIX=${PREFIX:-/var/lib/gateway/samba}
BACKEND=${BACKEND:-mem}      # or owfs:<meta url>
SHARE_PATH=${SHARE_PATH:-/}  # must exist and be writable by $SMB_USER
PORT=${PORT:-$((40000 + $(echo -n "$PWD" | cksum | cut -d' ' -f1) % 10000))}
USER_=${SMB_USER:-${SUDO_USER:?set SMB_USER to an existing local account}}
PASS=owfs-smb-test-$$
# vfs_owfs links the libowfs_gw.so that build-samba.sh installed under
# $PREFIX. Refresh it from this tree's release build so the module runs the
# current client (its C ABI is stable; the module needn't be rebuilt). A
# stale copy speaks an old metadata protocol and fails to connect (EIO).
if [ -f target/release/libowfs_gw.so ] && [ -d "$PREFIX/owfs/lib" ]; then
  install -m 0755 target/release/libowfs_gw.so "$PREFIX/owfs/lib/"
fi
WORK=$(mktemp -d /tmp/owfs-smb-test.XXXXXX)
chmod 755 "$WORK"
PID=
fail() { echo "FAIL: $*" >&2; grep -n -i "owfs\|vfs_\|BAD_NETWORK\|make_connection\|error\|fail" "$WORK/smbd.out" | tail -40 >&2; exit 1; }
cleanup() {
  mountpoint -q "$WORK/mnt" 2>/dev/null && umount -f -l "$WORK/mnt" || true
  [ -n "$PID" ] && kill "$PID" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT
mkdir -p "$WORK"/{priv,lock,state,cache,log,run,mnt,ncalrpc}
cat >"$WORK/smb.conf" <<CONF
[global]
  interfaces = 127.0.0.1
  bind interfaces only = yes
  smb ports = $PORT
  disable netbios = yes
  server role = standalone server
  private dir = $WORK/priv
  lock directory = $WORK/lock
  state directory = $WORK/state
  cache directory = $WORK/cache
  pid directory = $WORK/run
  ncalrpc dir = $WORK/ncalrpc
  log file = $WORK/log/log.%m
  log level = 1 vfs:3
  passdb backend = tdbsam
  load printers = no
  printing = bsd
  printcap name = /dev/null
  server min protocol = SMB2_10
  kernel share modes = no
  kernel oplocks = no
  posix locking = yes
  store dos attributes = yes

[data]
  path = $SHARE_PATH
  vfs objects = owfs
  owfs:backend = $BACKEND
  read only = no
  create mask = 0644
  directory mask = 0755
CONF
S="$PREFIX/sbin/smbd"
printf '%s\n%s\n' "$PASS" "$PASS" | "$PREFIX/bin/smbpasswd" -c "$WORK/smb.conf" -s -a "$USER_" >/dev/null
setsid "$S" -F --no-process-group -s "$WORK/smb.conf" --debug-stdout -d 3 >"$WORK/smbd.out" 2>&1 &
PID=$!
for _ in $(seq 100); do (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 0.1; done
SMBC() { "$PREFIX/bin/smbclient" -s "$WORK/smb.conf" -p "$PORT" -U "$USER_%$PASS" //127.0.0.1/data -c "$1"; }

echo "== smbclient: put/get/mkdir/rename/ls/rm in one session"
dd if=/dev/urandom of="$WORK/big" bs=1M count=20 status=none
echo hello >"$WORK/small"
SMBC "mkdir d; put $WORK/small d/small.txt; put $WORK/big big.bin; rename d/small.txt d/renamed.txt; get d/renamed.txt $WORK/small.back; get big.bin $WORK/big.back; ls d/*; allinfo big.bin" >"$WORK/out1" 2>&1 \
  || { cat "$WORK/out1"; fail "smbclient session"; }
cmp "$WORK/small" "$WORK/small.back" || fail "small round trip"
cmp "$WORK/big" "$WORK/big.back" || fail "big round trip"
grep -q renamed.txt "$WORK/out1" || { cat "$WORK/out1"; fail "ls after rename"; }

echo "== kernel CIFS client (one connection = one smbd = one in-memory fs)"
modprobe cifs 2>/dev/null || true
mount -t cifs //127.0.0.1/data "$WORK/mnt" -o "port=$PORT,username=$USER_,password=$PASS,vers=3.1.1,uid=0,gid=0,noserverino,cache=none" \
  || { dmesg | tail -5; fail "cifs mount"; }
M="$WORK/mnt"
mkdir -p "$M/x/y"
echo data >"$M/x/y/f"
[ "$(cat "$M/x/y/f")" = data ] || fail "cifs read back"
cp "$WORK/big" "$M/x/big" && cmp "$WORK/big" "$M/x/big" || fail "cifs big file"
python3 - "$M/x/big" "$WORK/big" <<'PY'
import os, random, sys
a, b = sys.argv[1], sys.argv[2]
random.seed(3)
fa, fb = os.open(a, os.O_RDWR), os.open(b, os.O_RDWR)
size = os.fstat(fb).st_size
for i in range(200):
    off = random.randrange(0, size + 4096); n = random.randrange(1, 50000); d = os.urandom(n)
    os.pwrite(fa, d, off); os.pwrite(fb, d, off)
os.fsync(fa); os.close(fa); os.close(fb)
PY
cmp "$WORK/big" "$M/x/big" || fail "cifs random writes"
mv "$M/x/y/f" "$M/x/g"
[ ! -e "$M/x/y/f" ] && [ -f "$M/x/g" ] || fail "cifs rename"
for i in $(seq 1 300); do : >"$M/x/y/n$i"; done
[ "$(ls "$M/x/y" | wc -l)" = 300 ] || fail "cifs readdir"
truncate -s 100 "$M/x/big"
[ "$(stat -c %s "$M/x/big")" = 100 ] || fail "cifs truncate"
python3 - "$M/x/g" <<'PY'
import fcntl, sys
f = open(sys.argv[1], "r+")
fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB, 10, 0)
fcntl.lockf(f, fcntl.LOCK_UN, 10, 0)
print("lock ok")
PY
rm -rf "$M/x"
[ ! -e "$M/x" ] || fail "cifs rm -r"
umount "$M"
echo "ALL SMB CLIENT TESTS PASSED"
