#!/usr/bin/env bash
# owx over DPDK (owfs-wire feature `dpdk`) on a veth pair inside one network
# namespace, owx-d: owxd0 (the kernel's, 10.234.1.1/24) and owxd1 (no kernel
# address). The test's DPDK ports are net_af_packet vdevs on them: no PCI, no
# hugepages, no NIC. Builds as the calling user against the DPDK build in
# target/dpdk (DPDK_PKG_CONFIG_PATH overrides), runs the ignored
# xdp::tests::dpdk tests as root, and removes the namespace on exit.
#   scripts/remote.sh run scripts/test-dpdk.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export DPDK_PKG_CONFIG_PATH=${DPDK_PKG_CONFIG_PATH:-$PWD/target/dpdk/install/lib/x86_64-linux-gnu/pkgconfig}
[ -f "$DPDK_PKG_CONFIG_PATH/libdpdk.pc" ] || { echo "no DPDK build at $DPDK_PKG_CONFIG_PATH (docs/design-afxdp.md \"DPDK\")"; exit 1; }
BIN=$(cargo test --release -p owfs-wire --features dpdk --lib --no-run 2>&1 | tee /dev/stderr | sed -n 's/.*Executable .*(\(.*\))$/\1/p' | head -1)
[ -n "$BIN" ] || { echo "no test binary"; exit 1; }
cleanup() { sudo ip netns del owx-d 2>/dev/null || true; }
trap cleanup EXIT
cleanup
sudo ip netns add owx-d
sudo ip -n owx-d link add owxd0 type veth peer name owxd1
sudo ip -n owx-d addr add 10.234.1.1/24 dev owxd0
for i in lo owxd0 owxd1; do sudo ip -n owx-d link set $i up; done
sudo "$BIN" xdp::tests::dpdk --include-ignored --test-threads=1 --nocapture "$@"
