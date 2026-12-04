#!/usr/bin/env bash
# A throwaway SPDK NVMe-over-TCP target on 127.0.0.1 for owfs-spdk tests and
# benchmarks. It touches no PCI device: the namespace is a malloc bdev (RAM),
# or with BDEV=uring:<file> an io_uring bdev on an image file.
#
#   scripts/spdk-target.sh start   # prints the trid for OWFS_TEST_SPDK
#   scripts/spdk-target.sh stop
#   scripts/spdk-target.sh trid
#   scripts/spdk-target.sh env     # LD_LIBRARY_PATH for SPDK's own tools
#
# Env: SPDK_DIR (SPDK build tree, default /var/lib/spdk/src), PORT (4520),
# MALLOC_MB (1024), BLOCK (4096), HUGE=1 (hugepages instead of --no-huge;
# reserve them first), SPIN=1 (poll a core instead of interrupt mode: use
# for benchmarks only), CORE (reactor core, default the last CPU), BDEV.
# State (pid, rpc socket, log) lives in /var/lib/spdk/target-$PORT.
set -euo pipefail
SPDK_DIR=${SPDK_DIR:-/var/lib/spdk/src}
PORT=${PORT:-4520}
MALLOC_MB=${MALLOC_MB:-1024}
BLOCK=${BLOCK:-4096}
CORE=${CORE:-$(($(nproc) - 1))}
NQN=nqn.2026-12.io.owfs:test$PORT
RUN=/var/lib/spdk/target-$PORT
SOCK=$RUN/rpc.sock
# The build tree's shared libraries (make install isn't used: it needs uv).
LIBS=$SPDK_DIR/build/lib:$SPDK_DIR/dpdk/build/lib:$SPDK_DIR/isa-l/.libs
rpc() { PYTHONPATH=$SPDK_DIR/python python3 "$SPDK_DIR/scripts/rpc.py" -s "$SOCK" "$@"; }
trid() { echo "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:$PORT subnqn:$NQN"; }

start() {
  mkdir -p "$RUN"
  if [ -f "$RUN/pid" ] && kill -0 "$(cat "$RUN/pid")" 2>/dev/null; then trid; return; fi
  local mem=(--no-huge -s $((MALLOC_MB + 512)))
  [ "${HUGE:-0}" = 1 ] && mem=(-s $((MALLOC_MB + 512)))
  local mode=(--interrupt-mode)
  [ "${SPIN:-0}" = 1 ] && mode=()
  rm -f "$SOCK"
  # sudo: the target needs to lock its memory; it never probes PCI (--no-pci).
  sudo -b env LD_LIBRARY_PATH="$LIBS" "$SPDK_DIR/build/bin/nvmf_tgt" -m "[$CORE]" "${mode[@]}" "${mem[@]}" --no-pci \
    -r "$SOCK" --shm-id -1 --disable-cpumask-locks >"$RUN/log" 2>&1
  for _ in $(seq 100); do [ -S "$SOCK" ] && break; sleep 0.1; done
  sudo chown "$(id -u)" "$SOCK"
  pgrep -f "nvmf_tgt .*-r $SOCK" | head -1 >"$RUN/pid"
  rpc framework_wait_init >/dev/null
  rpc nvmf_create_transport -t TCP >/dev/null
  case "${BDEV:-malloc}" in
    malloc) rpc bdev_malloc_create -b Owfs0 "$MALLOC_MB" "$BLOCK" >/dev/null ;;
    uring:*) rpc bdev_uring_create "${BDEV#uring:}" Owfs0 "$BLOCK" >/dev/null ;;
    *) echo "unknown BDEV=$BDEV" >&2; exit 2 ;;
  esac
  rpc nvmf_create_subsystem "$NQN" -a -s OWFS0000000000000001 -m 8 >/dev/null
  rpc nvmf_subsystem_add_ns "$NQN" Owfs0 >/dev/null
  rpc nvmf_subsystem_add_listener "$NQN" -t tcp -a 127.0.0.1 -s "$PORT" -f ipv4 >/dev/null
  trid
}

stop() {
  [ -f "$RUN/pid" ] || return 0
  local pid; pid=$(cat "$RUN/pid")
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null || sudo kill -0 "$pid" 2>/dev/null; then
    sudo kill -INT "$pid"
    for _ in $(seq 50); do sudo kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    sudo kill -0 "$pid" 2>/dev/null && sudo kill -KILL "$pid"
  fi
  rm -f "$RUN/pid" "$SOCK"
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  trid) trid ;;
  rpc) shift; rpc "$@" ;;
  env) echo "LD_LIBRARY_PATH=$LIBS" ;;
  *) echo "usage: $0 start|stop|trid|rpc <args>" >&2; exit 2 ;;
esac
