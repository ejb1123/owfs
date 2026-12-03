#!/usr/bin/env bash
# RoCE MTU 1024 vs 4096 (netdev MTU 1500 vs 9000 on the port), this build,
# run alone and short:  scripts/remote.sh bench 'scripts/bench-rdma-mtu.sh'
# Changes the port's MTU for a few minutes, so it needs the Proxmox lab idle:
# it takes the deploy lock without waiting and skips if the lab holds it
# (never waits for it while holding the server lock). MTU restored on exit.
set -euo pipefail
source ~/.cargo/env
IF=${IF:-ens3f0np0}
cargo build --release -q
cargo build --release -q -p owfs-chunkserver --example wirebench
exec 8>/tmp/owfs-deploy.lock
flock -n -x 8 || { echo "Proxmox lab is running (deploy lock held): skipped, try later"; exit 0; }
DEV=$(rdma link show | awk -v i="$IF" '$0 ~ "netdev "i"( |$)" {split($2,a,"/"); print a[1]}')
orig=$(cat /sys/class/net/$IF/mtu)
trap 'sudo ip link set $IF mtu $orig' EXIT
for mtu in 9000 1500; do
  sudo ip link set $IF mtu $mtu
  sleep 3
  echo "######## netdev MTU $mtu: $DEV$(ibv_devinfo -d $DEV | grep active_mtu | tr -s ' \t' ' ')"
  sudo SECS=5 scripts/bench-rdma.sh 172.16.1.12 mem 2>&1 | grep Rdma || true
  sudo TRANSPORTS=rdma SIZE=2G ONLY_SEQ=1 scripts/bench-cpu-rdma.sh 4 | grep -E "^rdma|pinned" || echo "FAILED (mtu $mtu)"
done
