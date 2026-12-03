#!/usr/bin/env bash
# kTLS vs plaintext on the OWD1 data path: wirebench server (chunk store on tmpfs) + client, loopback.
set -u
B=${WIREBENCH:-/tmp/owfs-security-target/release/examples/wirebench}
P=${PKI:-/tmp/owfs-sec-pki/node}   # owfsctl tls init-ca + issue --name localhost --san 127.0.0.1
cleanup() { [ -n "${SRV:-}" ] && kill $SRV 2>/dev/null; wait 2>/dev/null; rm -f /dev/shm/owfs-sec-bench.img; }
trap cleanup EXIT
for mode in off on; do
  export OWFS_TLS=$mode OWFS_TLS_DIR=$P
  rm -f /dev/shm/owfs-sec-bench.img
  $B serve --listen 127.0.0.1:7791 --store /dev/shm/owfs-sec-bench.img --store-size 6G 2>/dev/null & SRV=$!
  sleep 1
  for spec in "put 1M 16" "get 1M 16" "range 4K 64"; do
    set -- $spec
    echo "== TLS=$mode op=$1 size=$2 qd=$3"
    $B run --addr 127.0.0.1:7791 --op $1 --size $2 --qd $3 --secs 8 --keys 256 --server-pid $SRV 2>&1 | tail -3
  done
  kill $SRV; wait $SRV 2>/dev/null; SRV=
done
