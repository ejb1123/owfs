#!/usr/bin/env bash
# Soft-RoCE for RDMA tests on any Linux box (no RDMA NIC needed): a dummy
# interface with an rxe device on top. Client and server both use it
# (rxe loops back packets addressed to its own GID).
#   sudo scripts/rdma-rxe-setup.sh          # create (idempotent)
#   sudo scripts/rdma-rxe-setup.sh remove
# Tests find it by itself (owfs-wire picks an active rxe device's IPv4
# address) or take OWFS_RDMA_TEST_IP.
set -euo pipefail
IF=${OWFS_RXE_IF:-owfsrxe0}
ADDR=${OWFS_RXE_ADDR:-10.233.0.1/24}
DEV=rxe_$IF
if [ "${1:-}" = remove ]; then
  rdma link delete "$DEV" 2>/dev/null || true
  ip link delete "$IF" 2>/dev/null || true
  exit 0
fi
modprobe rdma_rxe
modprobe rdma_ucm
ip link show "$IF" >/dev/null 2>&1 || ip link add "$IF" type dummy
ip addr show dev "$IF" | grep -q "${ADDR%/*}/" || ip addr add "$ADDR" dev "$IF"
ip link set "$IF" up
rdma link show "$DEV/1" >/dev/null 2>&1 || rdma link add "$DEV" type rxe netdev "$IF"
rdma link show "$DEV/1"
