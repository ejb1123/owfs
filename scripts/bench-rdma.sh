#!/usr/bin/env bash
# TCP vs RDMA on the data path: one wirebench chunk server and one client
# process on this host, PUT/GET/GET_RANGE at a fixed queue depth. Prints
# throughput and CPU-seconds per GiB for client and server separately.
# Run it alone, as root (registered memory needs an unlimited memlock):
#   scripts/remote.sh bench 'cargo build --release -q -p owfs-chunkserver --example wirebench \
#       && sudo scripts/bench-rdma.sh [ip] [mem|store]'
# ip: an address on an RDMA device (default 172.16.1.12, ens3f0np0 = rocep65s0f0).
# mem: in-memory chunks (transport cost only); store: a real chunk store on
# an image file in /var/tmp (adds the store's own CPU).
set -euo pipefail
IP=${1:-172.16.1.12}
BACKEND=${2:-mem}
SECS=${SECS:-10}
BIN=target/release/examples/wirebench
IMG=/var/tmp/owfs-wirebench-$$.img
STORE=()
[ "$BACKEND" = store ] && STORE=(--store "$IMG" --store-size 4G)
$BIN serve --listen "$IP:7700" --rdma-listen "$IP:8700" "${STORE[@]}" &
SP=$!
trap 'kill $SP 2>/dev/null; wait $SP 2>/dev/null; rm -f "$IMG"' EXIT
sleep 1
echo "backend $BACKEND, server $IP, ${SECS}s per run, client and server on this host"
for spec in "put 1M 32" "get 1M 32" "put 64K 64" "get 64K 64" "range 64K 64"; do
  for t in tcp rdma; do
    read -r op sz qd <<<"$spec"
    $BIN run --addr "$IP:7700" --transport "$t" --op "$op" --size "$sz" --qd "$qd" --secs "$SECS" --server-pid "$SP"
  done
done
