#!/usr/bin/env bash
# A separate client host on the storage server: a small KVM VM with its own
# CPU cores, memory and kernel, and an SR-IOV VF of a ConnectX-5 port passed
# through (VFIO), so clients reach the cluster over the VF (RDMA inside the
# VM) instead of the storage processes' own port. Stands in for a second machine until
# one arrives; the benchmark scripts talk to it like to any other host
# (CLIENT_HOST, see scripts/bench-clients.sh).
#
#   sudo scripts/offbox-vm.sh image     # once: download + provision the guest image
#   sudo scripts/offbox-vm.sh check     # boot the image without a device: modules, tools, pinning
#   sudo scripts/offbox-vm.sh up        # port -> VM, boot, push client binaries + cluster config
#   sudo scripts/offbox-vm.sh ssh [cmd] # shell / command in the guest (as root via sudo)
#   sudo scripts/offbox-vm.sh wirecheck # ib_write_bw guest -> cluster port (the wire's ceiling)
#   sudo scripts/offbox-vm.sh down      # stop the VM, give the port back to the host
#   sudo scripts/offbox-vm.sh status
#   scripts/offbox-vm.sh env            # CLIENT_HOST / CLIENT_SSH_OPTS / STORAGE_CPUS for the bench scripts
#
# Benchmark (one locked session, VM up only for the run):
#   scripts/remote.sh bench 'export OFFBOX_PCI=0000:41:00.2; sudo -E scripts/offbox-vm.sh up &&
#     sudo CLIENT_HOST=offbox-vm scripts/bench-cpu.sh 8; sudo -E scripts/offbox-vm.sh down'
#
# Env (defaults fit dev-server, docs/hardware.md):
#   OFFBOX_DIR=/var/lib/offbox      images, keys, logs
#   OFFBOX_PCI                      the device to pass through: an SR-IOV VF of a ConnectX port
#                                   (required; see docs/hardware.md: card 1 has SR-IOV off in firmware).
#                                   `none`: no device; clients reach the cluster over the slirp
#                                   NIC's NAT (TCP, no RDMA): for testing the multi-host path only
#   OFFBOX_CORES=8-15               physical cores for the VM; their SMT siblings come along,
#                                   one vCPU pinned per host thread (16 vCPUs, 8 cores x 2)
#   OFFBOX_MEM=16G                  guest RAM (VFIO pins all of it)
#   OFFBOX_SSH_PORT=2222            guest sshd, forwarded on 127.0.0.1 (management only, slirp)
#   OFFBOX_BIN=/usr/bin             where owfs-ublk / owfsctl to push come from (default: the
#                                   installed package, i.e. what the cluster runs)
#   OFFBOX_IMAGE_URL                Ubuntu cloud image (same release as the host: same glibc)
#
# Safety: only passes through a device the host doesn't use (an SR-IOV VF:
# no address, no route, not up, no RDMA queue pairs); never touches libvirt.
set -euo pipefail
DIR=${OFFBOX_DIR:-/var/lib/offbox}
PCI=${OFFBOX_PCI:-}
CORES=${OFFBOX_CORES:-8-15}
MEM=${OFFBOX_MEM:-16G}
PORT=${OFFBOX_SSH_PORT:-2222}
SRC_BIN=${OFFBOX_BIN:-/usr/bin}
IMAGE_URL=${OFFBOX_IMAGE_URL:-https://cloud-images.ubuntu.com/releases/resolute/release/ubuntu-26.04-server-cloudimg-amd64.img}
DEV=/sys/bus/pci/devices/$PCI
KEY=$DIR/id_ed25519
SSH_OPTS="-i $KEY -p $PORT -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=3 -o BatchMode=yes"
export LC_ALL=C.UTF-8

log() { echo "[offbox] $*" >&2; }
die() { log "error: $*"; exit 1; }

# "8-15" or "8,9,12-13" -> one number per line
expand() { local p a b; for p in ${1//,/ }; do a=${p%-*}; b=${p#*-}; seq "$a" "$b"; done; }

# Host CPUs for the VM in vCPU order: each core's threads next to each other,
# so the guest's (cores=N, threads=2) topology lands on real sibling pairs.
vm_cpus() {
  local c
  for c in $(expand "$CORES"); do
    expand "$(cat /sys/devices/system/cpu/cpu$c/topology/thread_siblings_list)"
  done | awk '!seen[$0]++'
}
# Every other online CPU: where storage goes while the VM runs.
storage_cpus() {
  local vm; vm=" $(vm_cpus | tr '\n' ' ')"
  expand "$(cat /sys/devices/system/cpu/online)" | while read -r c; do
    [[ $vm == *" $c "* ]] || echo "$c"
  done | paste -sd,
}

vm_ssh() { ssh $SSH_OPTS offbox@127.0.0.1 "$@"; }
running() { [ -f $DIR/qemu.pid ] && kill -0 "$(cat $DIR/qemu.pid)" 2>/dev/null; }
qmp() {  # one QMP command, prints the JSON reply
  python3 - "$DIR/qmp.sock" "$1" <<'EOF'
import json, socket, sys
s = socket.socket(socket.AF_UNIX); s.connect(sys.argv[1]); f = s.makefile("rw")
f.readline()
for cmd in ({"execute": "qmp_capabilities"}, {"execute": sys.argv[2]}):
    f.write(json.dumps(cmd) + "\n"); f.flush()
    while True:
        r = json.loads(f.readline())
        if "return" in r or "error" in r: break
print(json.dumps(r))
EOF
}

seed() {  # cloud-init NoCloud seed: user, key, packages, network
  local d=$DIR/seed; rm -rf $d; mkdir -p $d
  cat > $d/meta-data <<EOF
instance-id: offbox-1
local-hostname: offbox
EOF
  cat > $d/user-data <<EOF
#cloud-config
users:
  - name: offbox
    sudo: ALL=(ALL) NOPASSWD:ALL
    shell: /bin/bash
    ssh_authorized_keys: ["$(cat $KEY.pub)"]
ssh_pwauth: false
package_update: true
packages: [fio, sysstat, rdma-core, ibverbs-utils, perftest, python3, numactl, nbd-client]
runcmd:
  - DEBIAN_FRONTEND=noninteractive apt-get install -y -qq linux-modules-extra-\$(uname -r)
  - printf 'ublk_drv\nmlx5_ib\n' > /etc/modules-load.d/offbox.conf
  - systemctl disable --now unattended-upgrades.service apt-daily.timer apt-daily-upgrade.timer snapd.service snapd.socket || true
power_state: {mode: poweroff, condition: true}
EOF
  # Management NIC (virtio, slirp) and the passed-through ConnectX port.
  # The data port takes DHCP from the storage network, as the host's does.
  cat > $d/network-config <<EOF
version: 2
ethernets:
  mgmt: {match: {driver: virtio_net}, dhcp4: true}
  data: {match: {driver: mlx5_core}, dhcp4: true, optional: true, dhcp4-overrides: {use-routes: false, use-dns: false}}
EOF
  xorriso -as mkisofs -quiet -o $DIR/seed.iso -V cidata -J -r $d/user-data $d/meta-data $d/network-config 2>/dev/null
}

qemu() {  # $1 = disk image; rest: extra qemu args
  local disk=$1; shift
  local cpus; cpus=$(vm_cpus | paste -sd,)
  local n; n=$(vm_cpus | wc -l)
  taskset -c "$cpus" qemu-system-x86_64 -name offbox -machine q35,accel=kvm -cpu host,+topoext \
    -smp "$n,sockets=1,cores=$((n / 2)),threads=2" -m "$MEM" \
    -drive file="$disk",if=virtio,cache=none \
    -drive file=$DIR/seed.iso,if=virtio,format=raw,readonly=on \
    -netdev user,id=n0,hostfwd=tcp:127.0.0.1:$PORT-:22 -device virtio-net-pci,netdev=n0 \
    -display none -serial file:$DIR/console.log -qmp unix:$DIR/qmp.sock,server=on,wait=off \
    -pidfile $DIR/qemu.pid "$@"
}

cmd_image() {
  mkdir -p $DIR && chmod 700 $DIR
  for t in qemu-system-x86_64 qemu-img xorriso curl; do command -v $t >/dev/null || die "needs $t"; done
  [ -f $KEY ] || ssh-keygen -q -t ed25519 -N '' -C offbox -f $KEY
  if [ ! -f $DIR/cloudimg.img ]; then
    log "downloading $IMAGE_URL"
    curl -fsSL -o $DIR/cloudimg.img.part "$IMAGE_URL" && mv $DIR/cloudimg.img.part $DIR/cloudimg.img
  fi
  running && die "VM is running; 'down' first"
  seed
  rm -f $DIR/base.qcow2
  qemu-img create -q -f qcow2 -F qcow2 -b $DIR/cloudimg.img $DIR/base.qcow2 20G
  log "provisioning (packages, modules; powers off when done)"
  qemu $DIR/base.qcow2  # foreground: cloud-init powers the guest off
  grep -q "Cloud-init.*finished" $DIR/console.log || { tail -20 $DIR/console.log; die "provisioning did not finish"; }
  log "image ready: $DIR/base.qcow2"
}

port_guard() {
  # Only a device with no host networking on it may go to a VM: in practice
  # an SR-IOV VF. A PF carrying an address or a route (on dev-server both
  # card-1 ports carry default routes that the server's internet and remote
  # access depend on) is refused, whatever OFFBOX_PCI says.
  [ -e $DEV ] || die "no PCI device $PCI"
  local nd
  for nd in $(ls $DEV/net 2>/dev/null); do
    ip -4 -o addr show dev "$nd" | grep -q inet && die "$PCI ($nd) has an IPv4 address on the host: refusing"
    ip route show default | grep -qw "dev $nd" && die "$PCI ($nd) carries a default route: refusing"
    ip link show "$nd" | grep -q 'state UP' && [ -z "${OFFBOX_FORCE_UP:-}" ] && die "$PCI ($nd) is up on the host: refusing"
  done
  [ -e $DEV/physfn ] || [ -n "${OFFBOX_ALLOW_PF:-}" ] || die "$PCI is not an SR-IOV VF (set OFFBOX_ALLOW_PF=1 only for a PF nothing on the host uses)"
  local ib; ib=$(ls $DEV/infiniband 2>/dev/null | head -1 || true)
  if [ -n "$ib" ] && rdma res show qp link "$ib/1" 2>/dev/null | grep -v 'type GSI\|type SMI' | grep -q .; then
    die "$ib has open RDMA queue pairs (someone is using it)"
  fi
  log "taking $PCI from the host"
}

to_vfio() {
  modprobe vfio-pci
  [ "$(basename "$(readlink $DEV/driver 2>/dev/null)")" = vfio-pci ] && return 0
  port_guard
  echo vfio-pci > $DEV/driver_override
  [ -e $DEV/driver ] && echo $PCI > $DEV/driver/unbind
  echo $PCI > /sys/bus/pci/drivers_probe
  [ "$(basename "$(readlink $DEV/driver)")" = vfio-pci ] || die "could not bind $PCI to vfio-pci"
}

to_host() {
  local drv; drv=$(basename "$(readlink $DEV/driver 2>/dev/null)" 2>/dev/null || true)
  echo > $DEV/driver_override
  [ "$drv" = vfio-pci ] && echo $PCI > /sys/bus/pci/drivers/vfio-pci/unbind
  [ -e $DEV/driver ] || echo $PCI > /sys/bus/pci/drivers_probe
  local nd=
  for _ in $(seq 100); do nd=$(ls $DEV/net 2>/dev/null | head -1 || true); [ -n "$nd" ] && break; sleep 0.2; done
  [ -n "$nd" ] || die "$PCI came back without a netdev"
  for _ in $(seq 150); do ip -4 -o addr show dev "$nd" | grep -q inet && break; sleep 0.2; done
  log "$PCI back on the host: $nd $(ip -4 -br addr show dev "$nd" | awk '{print $3}')"
}

pin_vcpus() {  # vCPU i -> i-th host CPU of vm_cpus (1:1, siblings paired)
  local cpus; mapfile -t cpus < <(vm_cpus)
  qmp query-cpus-fast | python3 -c '
import json, sys
for c in json.load(sys.stdin)["return"]: print(c["cpu-index"], c["thread-id"])' |
  while read -r i tid; do taskset -pc "${cpus[$i]}" "$tid" >/dev/null; done
}

guest_data_ip() {  # IPv4 of the guest's mlx5 port
  vm_ssh 'for n in /sys/class/net/*; do
    [ "$(basename "$(readlink $n/device/driver)")" = mlx5_core ] || continue
    ip -4 -o addr show dev "$(basename $n)" | awk "{split(\$4,a,\"/\"); print a[1]}"
  done 2>/dev/null | head -1'
}

cmd_up() {
  [ -n "$PCI" ] || die "set OFFBOX_PCI to an SR-IOV VF (e.g. 0000:41:00.2), or none"
  [ -f $DIR/base.qcow2 ] || die "no image: run 'image' first"
  running && { log "already running"; return 0; }
  local dev=()
  if [ "$PCI" != none ]; then
    to_vfio
    dev=(-device pcie-root-port,id=rp1,chassis=1,slot=1 -device vfio-pci,host=$PCI,bus=rp1)
  fi
  rm -f $DIR/run.qcow2 $DIR/console.log
  qemu-img create -q -f qcow2 -F qcow2 -b $DIR/base.qcow2 $DIR/run.qcow2
  qemu $DIR/run.qcow2 "${dev[@]}" -daemonize || { [ "$PCI" = none ] || to_host; die "qemu failed"; }
  pin_vcpus
  local t0=$SECONDS
  until vm_ssh true 2>/dev/null; do
    [ $((SECONDS - t0)) -lt 180 ] || { tail -20 $DIR/console.log; die "guest ssh not up after 180 s"; }
    sleep 1
  done
  local ip="none (slirp NAT, TCP)"
  if [ "$PCI" != none ]; then
    ip=
    for _ in $(seq 60); do ip=$(guest_data_ip || true); [ -n "$ip" ] && break; sleep 1; done
    [ -n "$ip" ] || die "guest data port got no address"
  fi
  # The client side: owfs binaries + cluster config (metadata URLs, token).
  # The token goes file to file, never through a command line or the log.
  tar -C "$SRC_BIN" -cf - owfs-ublk owfs-nbd owfsctl | vm_ssh 'sudo tar -C /usr/local/bin -xf -'
  vm_ssh 'sudo install -d -m 755 /etc/owfs'
  vm_ssh 'sudo tee /etc/owfs/owfs.env >/dev/null' < /etc/owfs/owfs.env
  vm_ssh 'sudo install -m 600 /dev/stdin /etc/owfs/token' < /etc/owfs/token
  vm_ssh 'command -v nbd-client >/dev/null || sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nbd-client >/dev/null'
  vm_ssh 'sudo modprobe ublk_drv && sudo modprobe nbd && sudo modprobe mlx5_ib'
  log "up in $((SECONDS - t0)) s: $(vm_cpus | wc -l) vCPUs on host CPUs $(vm_cpus | paste -sd,), $MEM, data port $ip ($(vm_ssh 'ls /sys/class/infiniband | paste -sd,'))"
}

cmd_down() {
  [ -n "$PCI" ] || die "set OFFBOX_PCI"
  if running; then
    vm_ssh 'for d in $(ls /sys/block | grep ^nbd); do [ -e /sys/block/$d/pid ] && sudo nbd-client -d /dev/$d; done' 2>/dev/null || true
    vm_ssh 'for d in $(ls /dev/ublkb* 2>/dev/null); do sudo owfs-ublk unmap $d; done' 2>/dev/null || true
    qmp system_powerdown >/dev/null 2>&1 || true
    for _ in $(seq 60); do running || break; sleep 1; done
    if running; then qmp quit >/dev/null 2>&1 || kill "$(cat $DIR/qemu.pid)"; sleep 2; fi
  fi
  rm -f $DIR/qemu.pid
  [ "$PCI" = none ] || to_host
}

cmd_check() {  # the image works as a client host (no device passed through)
  [ -f $DIR/base.qcow2 ] || die "no image: run 'image' first"
  running && die "VM is running"
  rm -f $DIR/check.qcow2 $DIR/console.log
  qemu-img create -q -f qcow2 -F qcow2 -b $DIR/base.qcow2 $DIR/check.qcow2
  qemu $DIR/check.qcow2 -daemonize
  pin_vcpus
  local t0=$SECONDS ok=1
  until vm_ssh true 2>/dev/null; do
    [ $((SECONDS - t0)) -lt 180 ] || { tail -20 $DIR/console.log; qmp quit >/dev/null; die "guest ssh not up"; }
    sleep 1
  done
  log "ssh up after $((SECONDS - t0)) s"
  vm_ssh 'for m in ublk_drv nbd mlx5_core mlx5_ib; do modinfo -n $m >/dev/null 2>&1 && echo "module $m: ok" || echo "module $m: MISSING"; done
          for t in fio pidstat nbd-client ib_write_bw rdma; do command -v $t >/dev/null && echo "tool $t: ok" || echo "tool $t: MISSING"; done
          echo "guest: $(nproc) CPUs, $(lscpu | awk "/Thread\(s\) per core/ {print \$NF}") threads/core, $(free -g | awk "/Mem:/ {print \$2}") GiB, kernel $(uname -r)"' | tee $DIR/check.txt
  grep -q MISSING $DIR/check.txt && ok=0
  local pinned; pinned=$(qmp query-cpus-fast | python3 -c '
import json, sys, os
print(" ".join(str(sorted(os.sched_getaffinity(c["thread-id"]))) for c in json.load(sys.stdin)["return"]))')
  log "vCPU affinity: $pinned"
  qmp system_powerdown >/dev/null; for _ in $(seq 60); do running || break; sleep 1; done
  running && qmp quit >/dev/null
  rm -f $DIR/check.qcow2 $DIR/qemu.pid
  [ $ok = 1 ] || die "image is missing pieces (above)"
  log "image ok"
}

cmd_wirecheck() {  # RDMA write bandwidth guest -> the cluster's port, over the switch
  local ip nd ib
  ip=$(grep -o 'OWFS_META=.*' /etc/owfs/owfs.env | grep -oE '[0-9]+(\.[0-9]+){3}' | head -1)
  nd=$(ip -4 -o addr | awk -v ip="$ip" '$4 ~ "^"ip"/" {print $2}' | head -1)
  ib=$(ls /sys/class/net/$nd/device/infiniband | head -1)
  log "ib_write_bw (rdma_cm, 4 QPs, 1 MiB) guest -> $ip ($nd, $ib)"
  timeout 40 ib_write_bw -R -d "$ib" -q 4 -s 1048576 -D 5 --report_gbits >/dev/null 2>&1 &
  sleep 2
  vm_ssh "ib_write_bw -R -d \$(ls /sys/class/infiniband | head -1) -q 4 -s 1048576 -D 5 --report_gbits $ip" | tail -2
  wait || true
}

case "${1:-status}" in
  image) cmd_image ;;
  check) cmd_check ;;
  up) cmd_up ;;
  down) cmd_down ;;
  ssh) shift; if [ $# -gt 0 ]; then vm_ssh "$@"; else exec ssh -t $SSH_OPTS offbox@127.0.0.1; fi ;;
  wirecheck) cmd_wirecheck ;;
  status)
    if running; then echo "running (pid $(cat $DIR/qemu.pid)), host CPUs $(vm_cpus | paste -sd,)"; else echo "stopped"; fi
    echo "$PCI driver: $(basename "$(readlink $DEV/driver 2>/dev/null)" 2>/dev/null || echo none)" ;;
  env)
    echo "export CLIENT_HOST=offbox@127.0.0.1"
    echo "export CLIENT_SSH_OPTS='$SSH_OPTS'"
    echo "export STORAGE_CPUS=$(storage_cpus)"
    echo "export CLIENT_VM_PID=$(cat $DIR/qemu.pid 2>/dev/null || true)" ;;
  *) sed -n '2,30p' "$0"; exit 2 ;;
esac
