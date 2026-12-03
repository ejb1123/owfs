# Where benchmark clients (owfs-ublk + fio) run. Sourced by bench-cpu.sh and
# bench-aggregate.sh, which run as root on the storage server. Volumes are
# always created and deleted here with owfsctl; only the block devices, fio
# and the client-side CPU sampling move.
#
#   (default)               clients on this host, next to storage (shared CPUs)
#   CLIENT_CPUS=8-15,24-31  clients on this host, confined to these CPUs (taskset)
#   CLIENT_NETNS=offbox     clients on this host inside a network namespace (scripts/offbox-netns.sh:
#                           macvlan on the other port, so traffic crosses the switch); combine
#                           with CLIENT_CPUS
#   STORAGE_CPUS=0-7,16-23  the running owfs-* services confined to these CPUs for the
#                           run (systemd runtime property; undone on exit)
#   CLIENT_HOST=user@host   clients on another host over ssh. That host needs: owfs-ublk
#                           on PATH, fio, sysstat (pidstat), passwordless sudo, ublk_drv,
#                           /etc/owfs/owfs.env + /etc/owfs/token from this cluster, and a
#                           route (RDMA: RoCE) to the storage address. docs/hardware.md.
#   CLIENT_SSH_OPTS='...'   extra ssh options for CLIENT_HOST
#   CLIENT_HOST=offbox-vm   the VM of scripts/offbox-vm.sh (must be up): sets the ssh
#                           options and, unless given, STORAGE_CPUS = the cores it doesn't use
#
# CPU accounting: pidstat on this host always; on CLIENT_HOST too. A VM's
# whole cost (guest user + kernel + virtualization) is its qemu process here.

BENCH_SCRIPTS=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLIENT_HOST=${CLIENT_HOST:-}
CLIENT_SSH_OPTS=${CLIENT_SSH_OPTS:-}
CLIENT_CPUS=${CLIENT_CPUS:-}
CLIENT_NETNS=${CLIENT_NETNS:-}
STORAGE_CPUS=${STORAGE_CPUS:-}
CLIENT_VM_PID=
CT=/tmp/owfs-bench-client   # scratch dir on the client host
PINNED_UNITS=()

clients_init() {
  if [ "$CLIENT_HOST" = offbox-vm ]; then
    local s; s=$(STORAGE_CPUS= "$BENCH_SCRIPTS/offbox-vm.sh" env)
    CLIENT_HOST=$(sed -n "s/^export CLIENT_HOST=//p" <<<"$s")
    CLIENT_SSH_OPTS=$(sed -n "s/^export CLIENT_SSH_OPTS='\(.*\)'$/\1/p" <<<"$s")
    CLIENT_VM_PID=$(sed -n "s/^export CLIENT_VM_PID=//p" <<<"$s")
    [ -n "$STORAGE_CPUS" ] || STORAGE_CPUS=$(sed -n "s/^export STORAGE_CPUS=//p" <<<"$s")
    [ -n "$CLIENT_VM_PID" ] || { echo "offbox VM is not up (scripts/offbox-vm.sh up)" >&2; exit 1; }
  fi
  if [ -n "$CLIENT_HOST" ]; then
    [ -z "$CLIENT_CPUS$CLIENT_NETNS" ] || { echo "CLIENT_CPUS / CLIENT_NETNS are for clients on this host" >&2; exit 1; }
    on_client "command -v owfs-ublk fio pidstat >/dev/null && modprobe ublk_drv && mkdir -p $CT" \
      || { echo "client host $CLIENT_HOST: needs owfs-ublk, fio, pidstat, sudo, ublk_drv" >&2; exit 1; }
  else
    [ -z "$CLIENT_NETNS" ] || ip netns list | grep -qw "$CLIENT_NETNS" \
      || { echo "no network namespace $CLIENT_NETNS (scripts/offbox-netns.sh up)" >&2; exit 1; }
    command -v pidstat >/dev/null || DEBIAN_FRONTEND=noninteractive apt-get install -y -qq sysstat >/dev/null
    modprobe ublk_drv
    mkdir -p $CT
  fi
  if [ -n "$STORAGE_CPUS" ]; then
    local u
    for u in $(systemctl list-units --plain --no-legend --state=running 'owfs-*.service' | awk '{print $1}'); do
      systemctl set-property --runtime "$u" AllowedCPUs="$STORAGE_CPUS"
      PINNED_UNITS+=("$u")
    done
  fi
  echo "clients: ${CLIENT_HOST:-this host}${CLIENT_NETNS:+, netns $CLIENT_NETNS}${CLIENT_CPUS:+, CPUs $CLIENT_CPUS}${CLIENT_VM_PID:+ (VM, qemu pid $CLIENT_VM_PID)}; storage: ${STORAGE_CPUS:+CPUs $STORAGE_CPUS}${STORAGE_CPUS:-all CPUs}"
}

clients_done() {  # undo the storage pinning (call from the EXIT trap)
  local u
  for u in "${PINNED_UNITS[@]}"; do
    systemctl set-property --runtime "$u" AllowedCPUs= 2>/dev/null || true
    rm -f "/run/systemd/system.control/$u.d/50-AllowedCPUs.conf"
  done
  PINNED_UNITS=()
}

# Run a shell command (one string) as root where the clients live.
on_client() {
  if [ -n "$CLIENT_HOST" ]; then
    # shellcheck disable=SC2086
    ssh -o BatchMode=yes $CLIENT_SSH_OPTS "$CLIENT_HOST" "sudo bash -c $(printf %q "$1")"
  else
    local pre=()
    [ -z "$CLIENT_NETNS" ] || pre+=(ip netns exec "$CLIENT_NETNS")
    [ -z "$CLIENT_CPUS" ] || pre+=(taskset -c "$CLIENT_CPUS")
    "${pre[@]}" bash -c "$1"
  fi
}

client_map() { on_client "owfs-ublk map $(printf %q "$1")"; }       # prints the device
client_unmap() { on_client "owfs-ublk unmap $(printf %q "$1")" >/dev/null 2>&1 || true; }

# client_fio <local json out> <fio args...>: fio on the client, JSON copied back.
client_fio() {
  local out=$1; shift
  on_client "fio --direct=1 --ioengine=io_uring --group_reporting $(printf '%q ' "$@") --output-format=json --output=$CT/fio.json >/dev/null 2>&1"
  on_client "cat $CT/fio.json" > "$out"
}

# CPU sampling for one fio run: cpu_start <dir>; ...; cpu_stop <dir>
# leaves <dir>/storage.pidstat (this host) and <dir>/client.pidstat (remote client).
cpu_start() {
  stdbuf -oL pidstat -u -h 1 > "$1/storage.pidstat" &
  CPU_PS=$!
  [ -z "$CLIENT_HOST" ] || on_client "rm -f $CT/pidstat; nohup stdbuf -oL pidstat -u -h 1 > $CT/pidstat 2>/dev/null & echo \$! > $CT/pidstat.pid"
}
cpu_stop() {
  kill -INT "$CPU_PS"; wait "$CPU_PS" 2>/dev/null || true
  if [ -n "$CLIENT_HOST" ]; then
    on_client "kill -INT \$(cat $CT/pidstat.pid); sleep 0.5; cat $CT/pidstat" > "$1/client.pidstat"
  else
    : > "$1/client.pidstat"
  fi
}
cpu_report() {  # <label> <dir>: needs <dir>/fio.json and the pidstat files
  python3 "$BENCH_SCRIPTS/bench_cpu_report.py" "$1" "$2" "${CLIENT_HOST:+remote}"
}
