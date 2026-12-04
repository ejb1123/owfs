#!/usr/bin/env bash
# TCP vs owx (AF_XDP) on the data path over a veth pair between two network
# namespaces: a wirebench chunk server in owx-b (owxb0, 10.234.0.2/30) and the
# client in owx-a (owxa0, 10.234.0.1/30), PUT/GET/GET_RANGE at a fixed queue
# depth. Prints throughput and CPU-seconds per GiB for client and server.
# Touches no host interface; the namespaces (and with them the veths and XDP
# programs) are removed on exit. Run it alone:
#   scripts/remote.sh bench scripts/bench-xdp.sh [mem|store]
# MTU=3498 (veth only: native XDP on veth takes up to ~3.5K without
# multi-buffer) sets both veth ends; owx follows the interface MTU.
# A veth is not a NIC: both ends share this host's CPUs and memory, so the
# numbers compare the transports' CPU cost, not a wire's line rate.
set -euo pipefail
cd "$(dirname "$0")/.."
BACKEND=${1:-mem}
SECS=${SECS:-10}
MTU=${MTU:-1500}
SPECS=${SPECS:-"put 1M 32;get 1M 32;put 64K 64;get 64K 64;range 64K 64"}
cargo build --release -q -p owfs-chunkserver --features xdp --example wirebench
BIN=$PWD/target/release/examples/wirebench
IMG=/var/tmp/owfs-xdpbench-$$.img
STORE=()
[ "$BACKEND" = store ] && STORE=(--store "$IMG" --store-size 4G)
SP=
cleanup() {
  [ -n "$SP" ] && sudo kill "$SP" 2>/dev/null && sleep 1
  sudo ip netns del owx-a 2>/dev/null || true
  sudo ip netns del owx-b 2>/dev/null || true
  sudo rm -f "$IMG"
}
trap cleanup EXIT
cleanup
sudo ip netns add owx-a
sudo ip netns add owx-b
sudo ip link add owxa0 netns owx-a type veth peer name owxb0 netns owx-b
sudo ip -n owx-a addr add 10.234.0.1/30 dev owxa0
sudo ip -n owx-b addr add 10.234.0.2/30 dev owxb0
for ns in owx-a owx-b; do sudo ip -n $ns link set lo up; done
sudo ip -n owx-a link set owxa0 mtu "$MTU"
sudo ip -n owx-b link set owxb0 mtu "$MTU"
sudo ip -n owx-a link set owxa0 up
sudo ip -n owx-b link set owxb0 up
sudo ip netns exec owx-a ping -q -c1 -W2 10.234.0.2 >/dev/null  # neighbours resolved
sudo ip netns exec owx-b "$BIN" serve --listen 10.234.0.2:7700 --xdp-listen owxb0 "${STORE[@]}" &
sleep 2
SP=$(pgrep -f "^$BIN serve --listen 10.234.0.2:7700" | head -1)
[ -n "$SP" ] || { echo "server did not start"; exit 1; }
echo "backend $BACKEND, veth owx-a -> owx-b, MTU $MTU, ${SECS}s per run, client and server on this host"
IFS=';' read -ra RUNS <<<"$SPECS"
for spec in "${RUNS[@]}"; do
  read -r op sz qd <<<"$spec"
  for t in tcp xdp; do
    sudo ip netns exec owx-a env RUST_LOG="${RUST_LOG:-warn}" "$BIN" run --addr 10.234.0.2:7700 --transport "$t" \
      --op "$op" --size "$sz" --qd "$qd" --secs "$SECS" --server-pid "$SP"
  done
done
