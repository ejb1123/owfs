#!/usr/bin/env bash
# AF_XDP tests (owfs-wire `xdp` feature) over veth pairs between two network
# namespaces: owx-a (owxa0, 10.234.0.1/30) and owx-b (owxb0, 10.234.0.2/30),
# plus a 4-queue pair (owxa1 10.234.0.5/30, owxb1 10.234.0.6/30).
# Builds as the calling user, then runs the ignored xdp:: tests as root and
# removes the namespaces (and with them the veths and XDP programs) on exit.
# Touches no host interface.
#   scripts/remote.sh run scripts/test-xdp.sh
set -euo pipefail
cd "$(dirname "$0")/.."
BIN=$(cargo test --release -p owfs-wire --features xdp --lib --no-run 2>&1 | tee /dev/stderr | sed -n 's/.*Executable .*(\(.*\))$/\1/p' | head -1)
[ -n "$BIN" ] || { echo "no test binary"; exit 1; }
cleanup() { sudo ip netns del owx-a 2>/dev/null || true; sudo ip netns del owx-b 2>/dev/null || true; }
trap cleanup EXIT
cleanup
sudo ip netns add owx-a
sudo ip netns add owx-b
sudo ip link add owxa0 netns owx-a type veth peer name owxb0 netns owx-b
sudo ip -n owx-a addr add 10.234.0.1/30 dev owxa0
sudo ip -n owx-b addr add 10.234.0.2/30 dev owxb0
# A second pair with 4 queues each way (multi-queue: one socket per queue).
sudo ip link add owxa1 netns owx-a numtxqueues 4 numrxqueues 4 type veth peer name owxb1 netns owx-b numtxqueues 4 numrxqueues 4
sudo ip -n owx-a addr add 10.234.0.5/30 dev owxa1
sudo ip -n owx-b addr add 10.234.0.6/30 dev owxb1
for ns in owx-a owx-b; do sudo ip -n $ns link set lo up; done
sudo ip -n owx-a link set owxa1 up
sudo ip -n owx-b link set owxb1 up
sudo ip -n owx-a link set owxa0 up
sudo ip -n owx-b link set owxb0 up
sudo ip netns exec owx-a ping -q -c1 -W2 10.234.0.2 >/dev/null  # neighbours resolved
sudo ip netns exec owx-a ping -q -c1 -W2 10.234.0.6 >/dev/null
sudo "$BIN" xdp:: --include-ignored --test-threads=1 --nocapture "$@"
