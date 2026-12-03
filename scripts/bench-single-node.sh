#!/usr/bin/env bash
# Throughput/IOPS benchmark of an owfs volume through QEMU's NBD client, on a
# cluster set up by owfs-setup-single-node. Run as root on the storage server.
#   scripts/bench-single-node.sh [volume-size]
set -euo pipefail
SIZE=${1:-2G}
VOL=bench-$$
owfsctl volume create $VOL --size $SIZE >/dev/null
trap 'owfsctl volume delete $VOL >/dev/null 2>&1 || true' EXIT
U="nbd+unix:///$VOL?socket=/run/owfs/nbd.sock"
rate() { grep -o "([^)]*)" | head -1 | sed 's/ and.*//; s/(//'; }

echo "== sequential, 1 request at a time (qemu-io)"
for i in 1 2; do
  echo "  write 512M: $(qemu-io -f raw -c 'write -P 0x11 0 512M' -c flush "$U" | rate)"
  echo "  read  512M: $(qemu-io -f raw -r -c 'read -P 0x11 0 512M' "$U" | rate)"
done
echo "  read 64k (one op, latency): $(qemu-io -f raw -r -c 'read -P 0x11 4M 64k' "$U" | grep -o '[0-9.]* ops/sec')"

echo "== queue depth 16 (qemu-img bench)"
bench() { qemu-img bench -f raw -t none "$@" "$U" 2>&1 | grep -o "Run completed in [0-9.]* seconds"; }
for bs in 4k 64k 1M; do
  if [ $bs = 1M ]; then n=400; else n=4000; fi
  T=$(bench -d 16 -c $n -s $bs -S $bs | grep -o "[0-9.]*" | tail -1)
  echo "  read  $bs x$n: ${T}s  -> $(echo "$n / $T" | bc) IOPS"
done
T=$(bench -w -d 16 -c 400 -s 1M -S 1M | grep -o "[0-9.]*" | tail -1)
echo "  write 1M x400: ${T}s  -> $(echo "400 / $T" | bc) IOPS ($(echo "400 / $T" | bc) MiB/s)"
