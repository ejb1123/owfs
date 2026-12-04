#!/usr/bin/env bash
# csi-sanity against `owfs-csi --mode all` (direct launcher). Runs inside
# csi-k1; scripts/csi-vm.sh sanity copies it there.
#   csi-sanity.sh <meta url> <ublk|nbd> [extra csi-sanity args]
# Cleanup touches only what this run's driver started (its state files and
# its own owfs-nbd), never the DaemonSet's devices or servers on the node.
set -euo pipefail
META=$1 ATTACH=$2; shift 2
W=/var/lib/csi-sanity

if [ ! -x ~/go/bin/csi-sanity ]; then
  command -v go >/dev/null || { sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq golang-go git >/dev/null; }
  GOFLAGS=-buildvcs=false go install github.com/kubernetes-csi/csi-test/v5/cmd/csi-sanity@v5.3.1
fi

sudo rm -rf $W; sudo mkdir -p $W; sudo chown "$(id -u)" $W
sudo env OWFS_TOKEN_FILE=/etc/owfs/token /usr/local/bin/owfs-csi --mode all --node-id sanity-node \
  --endpoint unix://$W/csi.sock --meta "$META" --state-dir $W/state --bin-dir /usr/local/bin \
  --attach "$ATTACH" >$W/driver.log 2>&1 &
P=$!

cleanup() {
  sudo kill $P 2>/dev/null || true
  wait $P 2>/dev/null || true
  # Devices this driver left staged (a failed spec): from its state files.
  for f in $W/state/state/*.json; do
    [ -e "$f" ] || continue
    read -r kind dev < <(python3 -c 'import json,sys; s=json.load(open(sys.argv[1])); print(s["kind"], s["device"])' "$f")
    sudo umount -q "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["staging"])' "$f")" 2>/dev/null || true
    case $kind in
      ublk) [ -e "$dev" ] && sudo owfs-ublk unmap "$dev" || true ;;
      nbd) [ -e "/sys/block/$(basename "$dev")/pid" ] && sudo nbd-client -d "$dev" >/dev/null || true ;;
    esac
  done
  sudo pkill -f "owfs-nbd .*--socket $W/" || true
}
trap cleanup EXIT

for _ in $(seq 50); do [ -S $W/csi.sock ] && break; sleep 0.2; done
rc=0
sudo ~/go/bin/csi-sanity --csi.endpoint $W/csi.sock --csi.stagingdir $W/staging --csi.mountdir $W/target \
  --csi.testvolumesize 67108864 --csi.testvolumeexpandsize 134217728 \
  --ginkgo.junit-report=$W/junit.xml "$@" >$W/sanity.log 2>&1 || rc=$?
tail -40 $W/sanity.log
echo "--- skipped specs (from $W/junit.xml) ---"
grep -o '<skipped message="[^"]*' $W/junit.xml | sed 's/<skipped message="//' | sort | uniq -c || true
echo "--- driver log (errors) ---"
grep -E 'ERROR|WARN' $W/driver.log | tail -20 || true
exit $rc
