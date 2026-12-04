#!/usr/bin/env bash
# The protocol gateways on a real owfs cluster: starts a private cluster
# (6 chunk servers on image files, 4+2, metadata on an image file, random
# cluster token, ports per worktree, all on 127.0.0.1), then runs the NFS,
# S3 and SMB real-client suites with --backend owfs:<meta>.
#
#   scripts/remote.sh run 'cargo build --release && sudo scripts/gateway/cluster-e2e.sh'
#
# SMB needs scripts/gateway/build-samba.sh first (skipped if missing).
set -euo pipefail
cd "$(dirname "$0")/../.."
BIN=${BIN:-target/release}
BASE=${BASE:-$((22000 + $(echo -n "$PWD" | cksum | cut -d' ' -f1) % 4000 * 10))}
W=$(mktemp -d /tmp/owfs-gw-cluster.XXXXXX)
chmod 755 "$W"
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
PIDS=()
cleanup() {
  mountpoint -q "$W/mnt" 2>/dev/null && umount -f -l "$W/mnt" || true
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$W"
}
trap cleanup EXIT
wait_http() { curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null -H "Authorization: Bearer $OWFS_TOKEN" "$1"; }

echo "== cluster on 127.0.0.1:$BASE.. ($W)"
CS=()
for i in 1 2 3 4 5 6; do
  $BIN/owfs-chunkserver --listen 127.0.0.1:$((BASE + i)) --device "$W/cs$i.img" --create-size 1G --slot-size 64K >"$W/cs$i.log" 2>&1 &
  PIDS+=($!)
  CS+=(--chunkserver "http://127.0.0.1:$((BASE + i))")
done
for i in 1 2 3 4 5 6; do wait_http "http://127.0.0.1:$((BASE + i))/health"; done
truncate -s 256M "$W/meta.img"
$BIN/owfs-meta --listen 127.0.0.1:$BASE --device "$W/meta.img" "${CS[@]}" --layout 4+2 --chunk-size 64K --format >"$W/meta.log" 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$BASE/config"
export BACKEND="owfs:http://127.0.0.1:$BASE"

echo "== NFS (kernel client) on the cluster"
scripts/gateway/nfs-client-test.sh

echo "== S3 (boto3) on the cluster"
scripts/gateway/s3-client-test.sh

if [ -x /var/lib/gateway/samba/sbin/smbd ]; then
  echo "== SMB (smbclient + cifs) on the cluster"
  # A share directory the SMB user may write in, made over NFS.
  NP=$((BASE + 9))
  target/release/owfs-nfsd --listen 127.0.0.1:$NP --export /:no_root_squash --backend "$BACKEND" >"$W/nfsd.log" 2>&1 &
  NPID=$!
  PIDS+=($NPID)
  sleep 0.5
  mkdir -p "$W/mnt"
  mount -i -t nfs -o vers=4.1,proto=tcp,port=$NP,addr=127.0.0.1 127.0.0.1:/ "$W/mnt"
  mkdir -p "$W/mnt/smb" && chmod 1777 "$W/mnt/smb"
  umount "$W/mnt"
  kill $NPID
  SHARE_PATH=/smb scripts/gateway/smb-client-test.sh
fi
echo "ALL GATEWAY CLUSTER TESTS PASSED"
