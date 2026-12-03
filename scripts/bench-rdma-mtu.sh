#!/usr/bin/env bash
# RoCE MTU 1024 vs 4096 (port netdev MTU 1500 vs 9000), this worktree's build.
# Run from the laptop, on its own (NOT inside remote.sh bench):
#   scripts/bench-rdma-mtu.sh
# It changes the storage port's MTU for a few minutes, so it needs the
# Proxmox lab idle and nothing else running: it takes the deploy lock
# exclusively, then the dev lock exclusively (the documented order, same as
# deploy-server.sh and the lab), each with a bounded wait, and runs the
# benchmark without either lock fd. MTU restored on exit.
set -euo pipefail
HOST=${OWFS_DEV_HOST:-$OWFS_DEV_HOST}
NAME=$(basename "$(git rev-parse --show-toplevel)")
WAIT=${LOCK_WAIT:-900}
# Sync and build under the shared lock first (short).
"$(dirname "$0")/remote.sh" run 'cargo build --release -q && cargo build --release -q -p owfs-chunkserver --example wirebench'
exec ssh -o BatchMode=yes "$HOST" "IF=\${IF:-ens3f0np0} WAIT=$WAIT DEST=dev/$NAME bash -s" <<'REMOTE'
set -euo pipefail
exec 8>/tmp/owfs-deploy.lock
flock -w "$WAIT" -x 8 || { echo "deploy lock busy (Proxmox lab?) for ${WAIT}s: skipped"; exit 1; }
exec 9>/tmp/owfs-dev.lock
flock -w "$WAIT" -x 9 || { echo "server lock busy for ${WAIT}s: skipped"; exit 1; }
cd "$DEST"
run() { ( exec 8>&- 9>&-; "$@" ); }   # children never hold a lock
DEV=$(rdma link show | awk -v i="$IF" '$0 ~ "netdev "i"( |$)" {split($2,a,"/"); print a[1]}')
orig=$(cat /sys/class/net/$IF/mtu)
trap 'sudo ip link set $IF mtu $orig' EXIT
for mtu in 9000 1500; do
  sudo ip link set $IF mtu $mtu
  sleep 3
  echo "######## netdev MTU $mtu: $DEV$(ibv_devinfo -d $DEV | grep active_mtu | tr -s ' \t' ' ')"
  run sudo SECS=5 scripts/bench-rdma.sh 172.16.1.12 mem 2>&1 | grep Rdma || true
  run sudo TRANSPORTS=rdma SIZE=2G ONLY_SEQ=1 scripts/bench-cpu-rdma.sh 4 | grep -E "^rdma|pinned" || echo "FAILED (mtu $mtu)"
done
REMOTE
