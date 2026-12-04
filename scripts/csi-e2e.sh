#!/usr/bin/env bash
# Kubernetes end-to-end tests for the owfs CSI driver. Runs inside csi-k1
# (scripts/csi-vm.sh e2e copies and starts it) against the deployed driver:
# filesystem and block volumes, a pod moving to the other node, online
# expansion, snapshots + restore, clones, segment volumes on xfs, a node
# plugin restart under a mounted volume, and clean teardown.
set -euo pipefail
K="sudo k3s kubectl"
NS=csi-e2e
OWFS="sudo owfsctl"
T0=$(date +%s)

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mok\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; diag; exit 1; }
eq()   { if [ "$2" = "$3" ]; then pass "$1"; else fail "$1: got [$2], want [$3]"; fi; }
diag() {
  $K -n $NS get pvc,pod,volumesnapshot -o wide 2>/dev/null || true
  $K get volumeattachments 2>/dev/null || true
  $K -n $NS get events --sort-by=.lastTimestamp 2>/dev/null | tail -15 || true
  $K -n owfs-csi logs deploy/owfs-csi-controller -c owfs-csi --tail=30 2>/dev/null || true
  for p in $($K -n owfs-csi get pod -l app=owfs-csi-node -o name); do $K -n owfs-csi logs $p -c owfs-csi --tail=20 || true; done
}
ex() { $K -n $NS exec "$1" -- sh -c "$2"; }

pod() {  # pod <name> <pvc> <node> [block]
  local dev
  if [ "${4:-}" = block ]; then
    dev="volumeDevices: [{name: v, devicePath: /dev/xvda}]"
  else
    dev="volumeMounts: [{name: v, mountPath: /data}]"
  fi
  $K -n $NS apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  nodeSelector: {kubernetes.io/hostname: $3}  # not nodeName: that skips the scheduler, and WaitForFirstConsumer PVCs then never bind
  terminationGracePeriodSeconds: 1
  containers:
    - name: c
      image: busybox:1.36
      command: [sleep, "100000"]
      $dev
  volumes:
    - name: v
      persistentVolumeClaim: {claimName: $2}
EOF
  $K -n $NS wait --for=condition=Ready pod/$1 --timeout=180s >/dev/null || fail "pod $1 did not start"
}

pvc() {  # pvc <name> <class> <size> [Block] [datasource-yaml]
  $K -n $NS apply -f - >/dev/null <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec:
  storageClassName: $2
  accessModes: [ReadWriteOnce]
  volumeMode: ${4:-Filesystem}
  resources: {requests: {storage: $3}}
  ${5:-}
EOF
}

delpod() { $K -n $NS delete pod "$@" --wait=true --timeout=120s >/dev/null; }
wait_until() {  # wait_until <what> <seconds> <command...>
  local what=$1 secs=$2; shift 2
  for _ in $(seq $secs); do "$@" >/dev/null 2>&1 && { pass "$what"; return; }; sleep 1; done
  fail "$what (timed out)"
}

$K delete ns $NS --wait=true --timeout=180s >/dev/null 2>&1 || true
$K create ns $NS >/dev/null
N1=csi-k1; N2=csi-k2

say "filesystem volume (ext4, stripes): write on $N2, read on $N1"
pvc fs1 owfs 1Gi
pod w1 fs1 $N2
ex w1 'echo hello-from-k2 > /data/f && dd if=/dev/urandom of=/data/big bs=1M count=64 2>/dev/null && md5sum /data/big > /data/big.md5 && sync'
eq "filesystem is ext4 of ~1Gi" "$(ex w1 "df -k /data | awk 'NR==2 {print (\$2 > 900000 && \$2 < 1100000)}'")" 1
VOL=$($K -n $NS get pvc fs1 -o jsonpath='{.spec.volumeName}')
eq "owfs volume exists" "$($OWFS volume list | grep -c "^$VOL " || true)" 1
delpod w1
wait_until "detached from $N2" 60 sh -c "! $K get volumeattachments -o jsonpath='{.items[*].spec.source.persistentVolumeName}' | grep -q $VOL"
pod r1 fs1 $N1
eq "data written on $N2 is read on $N1" "$(ex r1 'cat /data/f')" hello-from-k2
eq "64 MiB file intact" "$(ex r1 'md5sum -c /data/big.md5 >/dev/null && echo ok')" ok

say "online expansion"
if [ "${ATTACH:-ublk}" = nbd ]; then
  # A connected NBD device doesn't grow (design-csi.md): NodeExpand refuses
  # while staged instead of growing a filesystem past the device's end.
  echo "  skip online expansion on NBD (grows when restaged)"
else
$K -n $NS patch pvc fs1 -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}' >/dev/null
wait_until "PVC capacity is 2Gi" 120 sh -c "[ \"\$($K -n $NS get pvc fs1 -o jsonpath='{.status.capacity.storage}')\" = 2Gi ]"
wait_until "filesystem grew in the running pod" 120 sh -c "$K -n $NS exec r1 -- sh -c \"df -k /data | awk 'NR==2 {exit !(\\\$2 > 1900000)}'\""
fi

say "snapshot and restore"
$K -n $NS apply -f - >/dev/null <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: snap1}
spec:
  volumeSnapshotClassName: owfs
  source: {persistentVolumeClaimName: fs1}
EOF
wait_until "snapshot ready" 120 sh -c "[ \"\$($K -n $NS get volumesnapshot snap1 -o jsonpath='{.status.readyToUse}')\" = true ]"
ex r1 'echo changed-after-snapshot > /data/f && sync'
pvc restored owfs 2Gi Filesystem "dataSource: {name: snap1, kind: VolumeSnapshot, apiGroup: snapshot.storage.k8s.io}"
pod r2 restored $N2
eq "restored volume has the snapshot's data" "$(ex r2 'cat /data/f')" hello-from-k2
eq "big file intact in the restore" "$(ex r2 'md5sum -c /data/big.md5 >/dev/null && echo ok')" ok
eq "source unaffected" "$(ex r1 'cat /data/f')" changed-after-snapshot

say "clone of a volume in use"
pvc clone1 owfs 2Gi Filesystem "dataSource: {name: fs1, kind: PersistentVolumeClaim}"
pod r3 clone1 $N2
eq "clone has the source's data" "$(ex r3 'cat /data/f')" changed-after-snapshot
ex r3 'echo clone-only > /data/f && sync'
eq "source unaffected by clone writes" "$(ex r1 'cat /data/f')" changed-after-snapshot

say "raw block volume"
pvc blk1 owfs 256Mi Block
pod b1 blk1 $N2 block
ex b1 'dd if=/dev/urandom of=/tmp/x bs=1M count=16 2>/dev/null && dd if=/tmp/x of=/dev/xvda bs=1M oflag=direct 2>/dev/null && md5sum < /tmp/x > /tmp/x.md5'
eq "block device size" "$(ex b1 'blockdev --getsize64 /dev/xvda')" 268435456
eq "block data reads back" "$(ex b1 'dd if=/dev/xvda bs=1M count=16 iflag=direct 2>/dev/null | md5sum')" "$(ex b1 'cat /tmp/x.md5')"

say "segment volume on xfs"
pvc seg1 owfs-segments 1Gi
pod s1 seg1 $N1
ex s1 'for i in $(seq 200); do echo $i > /data/f$i; done; sync'
eq "xfs" "$(ex s1 "awk '\$2==\"/data\" {print \$3}' /proc/mounts")" xfs
eq "200 small files" "$(ex s1 'cat /data/f* | wc -l')" 200
SVOL=$($K -n $NS get pvc seg1 -o jsonpath='{.spec.volumeName}')
eq "owfs volume uses segments" "$($OWFS --json volume list | tr '}' '\n' | grep "\"$SVOL\"" | grep -c '"layout":"segments"' || true)" 1

say "node plugin restart under mounted volumes ($N2)"
NP=$($K -n owfs-csi get pod -l app=owfs-csi-node --field-selector spec.nodeName=$N2 -o name)
$K -n owfs-csi delete $NP --wait=true >/dev/null
$K -n owfs-csi rollout status ds/owfs-csi-node --timeout=120s >/dev/null
ex r2 'echo still-writable > /data/after-restart && sync && cat /data/after-restart' >/dev/null
eq "volume still served after the plugin restarted" "$(ex r2 'cat /data/after-restart')" still-writable
eq "block volume too" "$(ex b1 'dd if=/dev/xvda bs=1M count=16 iflag=direct 2>/dev/null | md5sum')" "$(ex b1 'cat /tmp/x.md5')"

say "teardown"
$K -n $NS delete pod --all --wait=true --timeout=180s >/dev/null
$K -n $NS delete volumesnapshot --all --wait=true --timeout=120s >/dev/null
$K -n $NS delete pvc --all --wait=true --timeout=180s >/dev/null
wait_until "all PVs gone" 120 sh -c "[ -z \"\$($K get pv -o name | grep -v '^$' || true)\" ]"
wait_until "no VolumeAttachments" 60 sh -c "[ -z \"\$($K get volumeattachments -o name)\" ]"
wait_until "no owfs volumes left" 60 sh -c "[ -z \"\$($OWFS volume list)\" ]"
eq "no ublk/nbd devices left on csi-k1" "$(ls /dev/ublkb* /sys/block/nbd*/pid 2>/dev/null | wc -l)" 0
$K delete ns $NS --wait=true >/dev/null
printf '\n\033[32mall Kubernetes e2e tests passed\033[0m (%ss)\n' $(( $(date +%s) - T0 ))
