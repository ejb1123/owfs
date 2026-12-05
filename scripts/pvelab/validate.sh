#!/usr/bin/env bash
# Validate the owfs Proxmox plugin on the lab cluster (scripts/pvelab/up.sh,
# install-owfs.sh). Runs on the dev server:
#
#   scripts/remote.sh run true    # sync the tree, then (no lock held for the whole run):
#   ssh $OWFS_DEV_HOST 'cd dev/open-weka-pvelab && sudo scripts/pvelab/validate.sh [owfs|owfs-seg|lxc|storage]...'
#   sudo scripts/pvelab/validate.sh cleanup     # destroy the lab's VMs/CTs (ids 9100-9399)
#
# Suites: owfs owfs-seg owfs-segnbd lxc (= lxc-owfs lxc-owfs-seg lxc-owfs-segnbd) storage redeploy. Default: everything but redeploy. Results: $LAB_DIR/results/<time>/summary.md (one row
# per check) and one log per check; failures include the task log and the
# nodes' journal. VM ids: 91xx on 'owfs' (stripes, NBD), 92xx on 'owfs-seg'
# (segments, ublk; 921x on 'owfs-segnbd', segments over NBD), 93xx containers/misc. Guests get 10.77.0.1xx and are
# reached from the server over ssh (cloud-init user 'debian', lab key).
set -uo pipefail
cd "$(dirname "$0")"
source ./lab.env
[ "$(id -u)" = 0 ] || { echo "run as root (sudo)" >&2; exit 1; }

IMG_URL=https://cloud.debian.org/images/cloud/trixie/latest/debian-13-genericcloud-amd64.qcow2
IMG=/root/debian-13-genericcloud-amd64.qcow2      # on the nodes
RUN=$LAB_DIR/results/$(date +%Y%m%d-%H%M%S)
mkdir -p "$RUN"
SUMMARY=$RUN/summary.md
LOCKF=/tmp/owfs-dev.lock
# Nobody redeploys the server cluster under a run: deploy-server.sh takes this
# lock exclusively. Opened read-only (root can't open ej's /tmp files for
# writing: fs.protected_regular).
DEPLOY_LOCK=/tmp/owfs-deploy.lock

gssh() { local ip=$1; shift; ssh -i "$SSH_KEY" -o BatchMode=yes -o IdentitiesOnly=yes -o StrictHostKeyChecking=no \
  -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5 "debian@$ip" "$@"; }
guest_ip() { echo "$NET_PREFIX.$((100 + $1 % 100 + ($1 / 100 % 10 - 1) * 20))"; }  # 9101->.101, 9201->.121

# where a VM/CT lives now
where() { local id=$1; for n in "${NODES[@]}"; do
  nssh "$n" "test -e /etc/pve/nodes/$n/qemu-server/$id.conf -o -e /etc/pve/nodes/$n/lxc/$id.conf" && { echo "$n"; return; }
done; echo "${NODES[0]}"; }
on() { local id=$1; shift; nssh "$(where "$id")" "$@"; }   # run on the VM's node

CUR=""; T0=0
# step <id> <description> <command...>: run, log, record. The command runs on
# the server (use nssh/on/gssh inside). EXPECT_FAIL=1 records a failure as
# "expected" (documented limitation) and a success as "PASS (unexpected)".
step() {
  local id=$1 desc=$2; shift 2
  local log=$RUN/$id.log since; since=$(date '+%Y-%m-%d %H:%M:%S')
  log "$id: $desc"
  T0=$SECONDS
  { echo "# $desc"; echo "\$ $*"; } > "$log"
  ( eval "$*" ) >> "$log" 2>&1 < /dev/null
  local rc=$? dt=$((SECONDS - T0)) res
  if [ $rc = 0 ]; then res=PASS; [ "${EXPECT_FAIL:-0}" = 1 ] && res="PASS (unexpected)"
  else
    res=FAIL; [ "${EXPECT_FAIL:-0}" = 1 ] && res="FAIL (expected)"
    { echo; echo "## last task logs"; for n in "${NODES[@]}"; do
        echo "### $n"; nssh "$n" 'for u in $(ls -t /var/log/pve/tasks/*/* 2>/dev/null | head -3); do echo "-- $u"; tail -20 "$u"; done'
      done
      echo "## journal since $since"; for n in "${NODES[@]}"; do
        echo "### $n"; nssh "$n" "journalctl --since '$since' --no-pager -q -u pvedaemon -u pveproxy -u owfs-nbd -u 'qemu-server*' -t pvedaemon -t qm -t pct -t kernel -t owfs-ublk -t pve-ha-lrm | tail -60"
      done; } >> "$log" 2>&1
  fi
  local detail; detail=$(grep -v '^#\|^\$ ' "$log" | grep -iE 'error|fail|refus|not supported|unable|cannot|died|timeout' | head -1 | cut -c1-160 | tr '|' '/')
  [ $rc = 0 ] && detail=$(grep -v '^#\|^\$ ' "$log" | grep '^RESULT' | tail -1 | cut -c8-160 | tr '|' '/')
  printf '| %s | %s | %s | %ss | %s |\n' "$id" "$desc" "$res" "$dt" "$detail" >> "$SUMMARY"
  printf '  -> %s (%ss)\n' "$res" "$dt" >&2
  return $rc
}

# ---------------------------------------------------------------- helpers run inside steps

wait_guest() {  # ip [timeout]
  local ip=$1 t0=$SECONDS; until gssh "$ip" true 2>/dev/null; do
    sleep 5; [ $((SECONDS - t0)) -lt ${2:-420} ] || { echo "guest $ip: no ssh after $((SECONDS - t0))s"; return 1; }; done
  echo "guest $ip up after $((SECONDS - t0))s"
}
guest_io() {  # ip: write 64 MiB with fsync, drop caches, read back, compare
  gssh "$1" 'set -e; sudo dd if=/dev/urandom of=/var/tmp/owfs-t bs=1M count=64 conv=fsync status=none
    a=$(sha256sum < /var/tmp/owfs-t); sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
    b=$(sha256sum < /var/tmp/owfs-t); [ "$a" = "$b" ] && echo "RESULT write/fsync/read 64 MiB ok"'
}
marker() { gssh "$1" "echo $2 | sudo tee /var/tmp/marker >/dev/null && sync"; }
check_marker() { local got; got=$(gssh "$1" 'cat /var/tmp/marker'); echo "marker=$got want=$2"; [ "$got" = "$2" ]; }
# Wait until nothing holds the VM's config lock. After a rollback with RAM
# state, qmeventd runs 'qm cleanup' for the old QEMU process; it holds the
# lock for up to 30 s ("VM is still running after 30 seconds").
settle() { on "$1" "for i in \$(seq 60); do fuser /var/lock/qemu-server/lock-$1.conf >/dev/null 2>&1 || exit 0; sleep 1; done; echo 'lock-$1 still held'"; }
vm_stop() { settle "$1"; on "$1" "qm status $1 | grep -q stopped || qm stop $1 --timeout 60"; }
vm_start() { settle "$1"; on "$1" "qm start $1"; wait_guest "$(guest_ip "$1")"; }
disk_of() { on "$1" "qm config $1 | sed -n 's/^scsi0: \([^,]*\).*/\1/p'"; }

create_vm() {  # id storage
  local id=$1 s=$2 ip; ip=$(guest_ip "$id")
  nssh "${NODES[0]}" "qm create $id --name owfs-t$id --memory 1024 --cores 2 --cpu host \
    --net0 virtio,bridge=vmbr0 --scsihw virtio-scsi-single --serial0 socket --vga serial0 \
    --scsi0 $s:0,import-from=$IMG,discard=on --ide2 $s:cloudinit --boot order=scsi0 \
    --ciuser debian --sshkeys /root/pvelab.pub --ipconfig0 ip=$ip/24,gw=$NET_PREFIX.1 --nameserver $NET_PREFIX.1" || return 1
  nssh "${NODES[0]}" "qm config $id" || return 1
  echo "RESULT created $id ($(disk_of "$id"))"
}

writer_start() {  # ip: append a counter line + fsync every 50 ms
  gssh "$1" "sudo rm -f /var/tmp/seq; sudo nohup sh -c 'i=0; while :; do i=\$((i+1)); echo \$i >> /var/tmp/seq; sync /var/tmp/seq; sleep 0.05; done' >/dev/null 2>&1 &"
}
writer_check() {  # ip: counter lines are 1..N without gaps, N grows
  local a b; a=$(gssh "$1" 'tail -1 /var/tmp/seq'); sleep 2; b=$(gssh "$1" 'tail -1 /var/tmp/seq')
  gssh "$1" 'awk "\$1 != NR {print \"gap at line \" NR \": \" \$1; bad=1} END {exit bad}" /var/tmp/seq' || return 1
  echo "RESULT writer: $a -> $b lines, no gaps"; [ "$b" -gt "$a" ]
}

# ---------------------------------------------------------------- suites

prepare() {
  for n in "${NODES[@]}"; do
    nssh "$n" "test -s $IMG" || {
      log "$n: download Debian 13 genericcloud"
      nssh "$n" "curl -fsSL -o $IMG.part $IMG_URL && mv $IMG.part $IMG"
    }
    nscp "$SSH_KEY.pub" "root@${NODE_IP[$n]}:/root/pvelab.pub"
  done
  local pv; pv=$(nssh "${NODES[0]}" pveversion)
  local ov; ov=$(nssh "${NODES[0]}" "dpkg-query -W -f='\${Package} \${Version}  ' owfs-storage libpve-storage-owfs-perl")
  cat > "$SUMMARY" <<MD
# owfs Proxmox validation $(date '+%Y-%m-%d %H:%M')

- $pv, nodes: ${NODES[*]} (nested KVM on the dev server)
- owfs packages: $ov, built from $(cat "$LAB_DIR/owfs-commit" 2>/dev/null || echo '?')
- storages: owfs (stripes, NBD), owfs-seg (segments, ublk)

| id | check | result | time | detail |
|---|---|---|---|---|
MD
}

suite_vm() {  # storage base-id
  local S=$1 B=$2 L=$(( $2 + 1 )) C=$(( $2 + 2 )) R=$(( $2 + 3 )) ip
  ip=$(guest_ip "$B")
  # attach mode from this storage's own stanza in storage.cfg (it ends at the next "type: name" line)
  local ublk=0; nssh "${NODES[0]}" "awk -v s='$S' '/^[a-z]+: /{on=(\$0==\"owfs: \" s)} on && /^[[:space:]]+owfs-attach ublk/{f=1} END{exit !f}' /etc/pve/storage.cfg" && ublk=1
  # first-run image import holds the shared server lock (I/O on the shared cluster)
  exec 8<"$LOCKF"; flock -s -w 600 8 || log "dev lock busy for 10 min (deadlocked waiter?); continuing without it"
  step "$S-create" "$S: create VM $B, import Debian cloud image to $S" create_vm "$B" "$S" || { flock -u 8; return; }
  flock -u 8
  step "$S-boot" "$S: boot, guest write/fsync/read" "vm_start $B && guest_io $ip" || return
  step "$S-snap" "$S: snapshot without RAM (s1)" "marker $ip before-s1 && on $B 'qm snapshot $B s1' && marker $ip after-s1 && echo RESULT ok"
  step "$S-snap-ram" "$S: snapshot with RAM (s2, --vmstate 1)" "marker $ip at-s2 && on $B 'qm snapshot $B s2 --vmstate 1' && on $B 'qm config $B --snapshot s2 | grep vmstate' && marker $ip after-s2 && echo RESULT ok"
  step "$S-rollback-ram" "$S: rollback to s2 (RAM): VM resumes running" "on $B 'qm rollback $B s2 --start 1' && sleep 5 && on $B 'qm status $B' | grep -q running && check_marker $ip at-s2 && settle $B && echo RESULT running, marker at-s2"
  step "$S-rollback" "$S: rollback to s1 (disk only), boot" "vm_stop $B && on $B 'qm rollback $B s1' && vm_start $B && check_marker $ip before-s1 && echo RESULT marker before-s1"
  step "$S-delsnap" "$S: delete snapshots s1, s2" "settle $B && on $B 'qm delsnapshot $B s2 && qm delsnapshot $B s1 && ! qm listsnapshot $B | grep -E \"s1|s2\"' && echo RESULT ok"
  step "$S-migrate-live" "$S: live migration ${NODES[0]}->${NODES[1]} while the guest writes" \
    "writer_start $ip && sleep 3 && on $B 'qm migrate $B ${NODES[1]} --online' && [ \$(where $B) = ${NODES[1]} ] && writer_check $ip"
  step "$S-migrate-offline" "$S: offline migration back to ${NODES[0]}" \
    "vm_stop $B && on $B 'qm migrate $B ${NODES[0]}' && [ \$(where $B) = ${NODES[0]} ] && vm_start $B && check_marker $ip before-s1 && echo RESULT ok"
  step "$S-resize-offline" "$S: resize +1G while stopped" \
    "vm_stop $B && on $B 'qm resize $B scsi0 +1G' && vm_start $B && gssh $ip 'lsblk -bno SIZE /dev/sda | head -1' && echo RESULT \$(gssh $ip 'lsblk -no SIZE /dev/sda | head -1')"
  EXPECT_FAIL=$((1 - ublk)) step "$S-resize-online" "$S: resize +1G while running (expected only with ublk)" \
    "a=\$(gssh $ip 'lsblk -bno SIZE /dev/sda | head -1'); on $B 'qm resize $B scsi0 +1G' && sleep 3 && \
     gssh $ip 'echo 1 | sudo tee /sys/class/block/sda/device/rescan >/dev/null'; b=\$(gssh $ip 'lsblk -bno SIZE /dev/sda | head -1'); \
     echo \"guest size \$a -> \$b\"; [ \"\$b\" -gt \"\$a\" ] && echo RESULT guest sees \$a -> \$b"
  step "$S-move-disk" "$S: move-disk (running) $S -> local-lvm -> $S" \
    "on $B 'qm disk move $B scsi0 local-lvm --delete 1' && on $B 'qm disk move $B scsi0 $S --delete 1' && guest_io $ip && echo RESULT \$(disk_of $B)"
  exec 8<"$LOCKF"; flock -s -w 600 8 || log "dev lock busy for 10 min (deadlocked waiter?); continuing without it"
  step "$S-vzdump" "$S: vzdump (snapshot mode) to local, restore onto $S as $R, boot" \
    "on $B 'vzdump $B --storage local --mode snapshot --compress zstd --remove 0' && \
     f=\$(on $B 'ls -t /var/lib/vz/dump/vzdump-qemu-$B-*.vma.zst | head -1') && on $B \"qmrestore \$f $R --storage $S --unique 1\" && \
     on $R 'qm set $R --ipconfig0 ip=$(guest_ip "$R")/24,gw=$NET_PREFIX.1' && vm_start $R && guest_io $(guest_ip "$R") && on $B \"rm -f \$f\""
  flock -u 8
  step "$S-clone-full" "$S: full clone $B -> $C, boot" \
    "on $B 'qm clone $B $C --full 1 --storage $S --name owfs-t$C' && on $C 'qm set $C --ipconfig0 ip=$(guest_ip "$C")/24,gw=$NET_PREFIX.1' && vm_start $C && guest_io $(guest_ip "$C")"
  vm_stop "$C" >/dev/null 2>&1
  step "$S-template" "$S: convert $C to a template" "on $C 'qm template $C' && echo RESULT \$(on $C 'qm config $C | grep ^scsi0')"
  step "$S-clone-linked" "$S: linked clone of template $C -> $L, boot" \
    "on $C 'qm clone $C $L --name owfs-t$L' && on $L 'qm config $L | grep ^scsi0' && on $L 'qm set $L --ipconfig0 ip=$(guest_ip "$L")/24,gw=$NET_PREFIX.1' && vm_start $L && guest_io $(guest_ip "$L")"
  step "$S-status" "$S: pvesm status / list" "on $B 'pvesm status --storage $S && pvesm list $S' && echo RESULT \$(on $B 'pvesm list $S | tail -n +2 | wc -l') volumes"
  step "$S-destroy" "$S: destroy $L $R $C $B, volumes gone" "destroy_vms $L $R $C $B && ! nssh ${NODES[0]} 'pvesm list $S' | grep -E 'vm-($B|$L|$C|$R)-' && echo RESULT ok"
  step "$S-leaks" "$S: no nbd/ublk devices or volumes left on any node" "no_leaks $S"
}

no_leaks() {  # storage: no host block devices or lab volumes left behind
  local bad=0
  for n in "${NODES[@]}"; do
    nssh "$n" 'owfs-ublk list; for d in /sys/block/nbd*; do [ -e $d/pid ] && echo "$(basename $d) connected (pid $(cat $d/pid))"; done; true' > /tmp/leaks.$$ 2>&1
    [ -s /tmp/leaks.$$ ] && { echo "$n:"; cat /tmp/leaks.$$; bad=1; }
  done; rm -f /tmp/leaks.$$
  nssh "${NODES[0]}" "pvesm list $1" | grep -E 'vm-9[1-3][0-9]{2}-' && bad=1
  [ $bad = 0 ] && echo "RESULT no devices or volumes left"
}

destroy_vms() {
  for id in "$@"; do
    local n; n=$(where "$id")
    if nssh "$n" "test -e /etc/pve/nodes/$n/qemu-server/$id.conf"; then
      nssh "$n" "qm stop $id --skiplock 1 >/dev/null 2>&1; qm destroy $id --purge 1 --destroy-unreferenced-disks 1"
    elif nssh "$n" "test -e /etc/pve/nodes/$n/lxc/$id.conf"; then
      nssh "$n" "pct stop $id >/dev/null 2>&1; pct destroy $id --purge 1"
    fi
  done
}

suite_lxc() {  # storage id
  local S=$1 id=$2 t
  t=$(nssh "${NODES[0]}" "pveam update >/dev/null 2>&1; pveam available --section system | awk '/debian-13-standard.*amd64/ {print \$2}' | tail -1")
  nssh "${NODES[0]}" "test -e /var/lib/vz/template/cache/$t || pveam download local $t" >/dev/null
  step "lxc-$S-create" "$S: LXC container $id with rootfs on $S (4G)" \
    "nssh ${NODES[0]} 'pct create $id local:vztmpl/$t --rootfs $S:4 --hostname owfs-ct$id --memory 512 --net0 name=eth0,bridge=vmbr0,ip=$(guest_ip "$id")/24,gw=$NET_PREFIX.1 --unprivileged 1' && on $id 'pct config $id | grep rootfs'" || return
  step "lxc-$S-io" "$S: start container, write/fsync/read inside" \
    "on $id 'pct start $id' && sleep 3 && on $id \"pct exec $id -- sh -c 'dd if=/dev/urandom of=/root/t bs=1M count=32 conv=fsync status=none && sha256sum /root/t && sync'\" && echo RESULT \$(on $id 'pct exec $id -- df -h / | tail -1')"
  step "lxc-$S-snap" "$S: container snapshot + rollback" \
    "on $id 'pct exec $id -- sh -c \"echo a > /root/m; sync\"' && on $id 'pct snapshot $id c1' && on $id 'pct exec $id -- sh -c \"echo b > /root/m; sync\"' && \
     on $id 'pct stop $id && pct rollback $id c1 && pct start $id' && sleep 3 && [ \"\$(on $id 'pct exec $id -- cat /root/m')\" = a ] && on $id 'pct delsnapshot $id c1' && echo RESULT ok"
  step "lxc-$S-migrate" "$S: container restart-migration to ${NODES[1]} and back" \
    "on $id 'pct migrate $id ${NODES[1]} --restart 1' && [ \$(where $id) = ${NODES[1]} ] && on $id 'pct migrate $id ${NODES[0]} --restart 1' && on $id 'pct exec $id -- cat /root/m' && echo RESULT ok"
  step "lxc-$S-destroy" "$S: destroy container" "destroy_vms $id && ! nssh ${NODES[0]} 'pvesm list $S' | grep -q 'vm-$id-' && echo RESULT ok"
  step "lxc-$S-leaks" "$S: no nbd/ublk devices or volumes left on any node" "no_leaks $S"
}

suite_storage() {
  step "storage-add-remove" "pvesm add/status/list/remove of a third entry (owfs-tmp)" \
    "nssh ${NODES[0]} 'pvesm add owfs owfs-tmp --owfs-meta $OWFS_META_URLS --content images --shared 1' && \
     nssh ${NODES[1]} 'sleep 2; pvesm status --storage owfs-tmp && pvesm list owfs-tmp >/dev/null' && \
     nssh ${NODES[0]} 'pvesm remove owfs-tmp' && ! nssh ${NODES[0]} 'grep -q owfs-tmp /etc/pve/storage.cfg' && echo RESULT ok"
  # Which layout does a storage entry without owfs-layout create, and does it
  # list what it created? (Track A flips the default to segments: a disk that
  # is created but not listed would vanish from Proxmox.)
  step "storage-default-layout" "storage without owfs-layout: new disk's layout, and it is listed" \
    "nssh ${NODES[0]} 'pvesm add owfs owfs-tmp2 --owfs-meta $OWFS_META_URLS --content images --shared 1' && \
     v=\$(nssh ${NODES[0]} 'pvesm alloc owfs-tmp2 9399 vm-9399-disk-0 1G' | grep -o 'owfs-tmp2:vm-9399-disk-0') && \
     l=\$(nssh ${NODES[0]} 'owfsctl --meta $OWFS_META_URLS volume list --json' | python3 -c 'import json,sys; d=json.load(sys.stdin); d=d.get(\"volumes\",d) if isinstance(d,dict) else d; print(next((x.get(\"layout\",\"stripes\") for x in d if x.get(\"name\")==\"vm-9399-disk-0\"),\"?\"))') && \
     listed=\$(nssh ${NODES[0]} 'pvesm list owfs-tmp2' | grep -c vm-9399-disk-0); \
     nssh ${NODES[0]} 'pvesm free owfs-tmp2:vm-9399-disk-0; pvesm remove owfs-tmp2'; \
     echo \"created \$v layout \$l listed \$listed\"; [ \"\$listed\" = 1 ] && echo RESULT default layout \$l, listed"
  step "storage-status" "pvesm status on every node" "for n in ${NODES[*]}; do nssh \$n 'pvesm status' || exit 1; done; echo RESULT ok"
}

# Guests write through a rolling redeploy of the server cluster (run WITHOUT the
# deploy lock; the deploy is started by hand). Stop with: touch /tmp/pvelab-redeploy-done
suite_redeploy() {
  local ids=(9150 9250) stor=(owfs owfs-seg) i
  for i in 0 1; do
    step "redeploy-${stor[$i]}-create" "${stor[$i]}: VM ${ids[$i]} for the redeploy test" \
      "create_vm ${ids[$i]} ${stor[$i]} && vm_start ${ids[$i]} && writer_start $(guest_ip ${ids[$i]})"
  done
  rm -f /tmp/pvelab-redeploy-done
  log "READY: both guests write + fsync every 50 ms; start the redeploy, then touch /tmp/pvelab-redeploy-done"
  local t0=$SECONDS; declare -A last=() maxstall=() since=()
  for i in 0 1; do last[$i]=0; maxstall[$i]=0; since[$i]=$SECONDS; done
  until [ -e /tmp/pvelab-redeploy-done ] || [ $((SECONDS - t0)) -gt 3600 ]; do
    for i in 0 1; do
      local n; n=$(gssh "$(guest_ip ${ids[$i]})" 'tail -1 /var/tmp/seq' 2>/dev/null || echo "${last[$i]}")
      if [ "$n" != "${last[$i]}" ]; then
        local st=$((SECONDS - since[$i])); [ $st -gt "${maxstall[$i]}" ] && maxstall[$i]=$st
        [ $st -gt 2 ] && log "${stor[$i]}: writer stalled ${st}s (now at $n)"
        last[$i]=$n; since[$i]=$SECONDS
      fi
    done
    sleep 1
  done
  for i in 0 1; do
    local ip; ip=$(guest_ip ${ids[$i]})
    step "redeploy-${stor[$i]}-writer" "${stor[$i]}: guest writer through the redeploy (longest stall ${maxstall[$i]}s)" \
      "writer_check $ip && ! gssh $ip 'sudo dmesg' | grep -iE 'I/O error|blk_update_request|EXT4-fs error|Buffer I/O' && echo RESULT longest stall ${maxstall[$i]}s, no gaps, no guest I/O errors"
  done
  step "redeploy-destroy" "destroy the redeploy VMs" "destroy_vms ${ids[*]} && no_leaks owfs"
}

cleanup() {
  for n in "${NODES[@]}"; do
    for id in $(nssh "$n" "ls /etc/pve/nodes/$n/qemu-server/ /etc/pve/nodes/$n/lxc/ 2>/dev/null" | grep -oE '^9[1-3][0-9]{2}'); do
      log "destroy $id"; destroy_vms "$id"
    done
  done
}

[ "${1:-}" = cleanup ] && { cleanup; exit 0; }
# The node disks are qcow2 files on the server's root fs: if it fills up,
# libvirt pauses the nodes mid-run (I/O error). Don't start below 10 GiB.
free_gb=$(( $(df --output=avail -k "$LAB_DIR" | tail -1) / 1048576 ))
[ "$free_gb" -ge 10 ] || { echo "only ${free_gb} GiB free on $(df --output=target "$LAB_DIR" | tail -1): not starting" >&2; exit 1; }
suites=("$@"); [ ${#suites[@]} -gt 0 ] || suites=(owfs owfs-seg owfs-segnbd lxc storage)
if [ "${suites[*]}" = redeploy ]; then prepare; suite_redeploy; echo; cat "$SUMMARY"; echo; echo "logs: $RUN"; exit 0; fi
[ -e "$DEPLOY_LOCK" ] || install -m 0666 /dev/null "$DEPLOY_LOCK"
exec 7<"$DEPLOY_LOCK"
flock -n -s 7 || { log "waiting for $DEPLOY_LOCK (a deploy is running)"; flock -s 7; }
prepare
for s in "${suites[@]}"; do
  case $s in
    owfs) suite_vm owfs 9101 ;;
    owfs-seg) suite_vm owfs-seg 9201 ;;
    owfs-segnbd) suite_vm owfs-segnbd 9211 ;;
    lxc) suite_lxc owfs 9301; suite_lxc owfs-seg 9311; suite_lxc owfs-segnbd 9321 ;;
    lxc-owfs-segnbd) suite_lxc owfs-segnbd 9321 ;;
    lxc-owfs) suite_lxc owfs 9301 ;;
    lxc-owfs-seg) suite_lxc owfs-seg 9311 ;;
    storage) suite_storage ;;
    *) echo "unknown suite $s" >&2 ;;
  esac
done
echo; cat "$SUMMARY"
echo; echo "logs: $RUN"
