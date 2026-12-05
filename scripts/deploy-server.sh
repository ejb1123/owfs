#!/usr/bin/env bash
# Deploy the current worktree to the dev server's running cluster: build,
# package, reinstall, rolling restart (one service at a time, waiting for
# each chunk server to report ready), then show health and feature level.
#
#   scripts/deploy-server.sh            # deploy
#   scripts/deploy-server.sh --upgrade  # ...and raise the cluster feature level
#
# Env: OWFS_DEV_HOST (user@host of the dev server; else the first line of
# .owfs-dev-host in the worktree root, which git ignores).
#
# The cluster is shared: the Proxmox lab holds /tmp/owfs-deploy.lock (shared)
# while a validation run uses it, and this script takes it exclusively, so a
# deploy waits for the run instead of restarting services under it. The
# deployed commit is recorded in /var/lib/owfs-deployed on the server.
set -euo pipefail
ROOT=$(git rev-parse --show-toplevel)
HOST=${OWFS_DEV_HOST:-$(head -n1 "$ROOT/.owfs-dev-host" 2>/dev/null || true)}
[ -n "$HOST" ] || { echo "set OWFS_DEV_HOST=user@host (or write it to $ROOT/.owfs-dev-host)" >&2; exit 2; }
UPGRADE=${1:-}
DEPLOYED="$(git -C "$ROOT" rev-parse --abbrev-ref HEAD)@$(git -C "$ROOT" rev-parse --short HEAD)$(git -C "$ROOT" diff --quiet HEAD || echo +dirty) from $(basename "$ROOT") at $(date -u +%FT%TZ)"
# Stage per source tree, then copy into ~/owfs only once the locks are held:
# rsyncing straight into ~/owfs before the lock let a waiting deploy's tree
# be overwritten by another deploy's (mixed-tree builds).
STAGE="owfs-stage-$(basename "$ROOT")"
rsync -az --delete --exclude target --exclude .git --exclude .claude "$ROOT/" "$HOST:$STAGE/"
ssh -o BatchMode=yes "$HOST" UPGRADE="$UPGRADE" DEPLOYED="'$DEPLOYED'" STAGE="$STAGE" 'bash -s' <<'EOF'
set -euo pipefail
export LC_ALL=C.UTF-8
# Exclusive: no benchmarks or tests while the cluster restarts.
# Lock order: deploy lock, then dev lock (the lab takes them in the same
# order). Bounded waits, so a deploy can't sit in the queue forever.
exec 8>/tmp/owfs-deploy.lock
flock -n -x 8 || { echo "[deploy] waiting: a Proxmox lab run is using the cluster" >&2;
  flock -w 1800 -x 8 || { echo "[deploy] gave up after 30 min (lab run still going); try later" >&2; exit 1; }; }
exec 9>/tmp/owfs-dev.lock
flock -n -x 9 || { echo "[deploy] waiting for the server lock" >&2;
  flock -w 1800 -x 9 || { echo "[deploy] gave up after 30 min waiting for the server lock" >&2; exit 1; }; }
mkdir -p ~/owfs
# No -t: changed files get a fresh mtime. `rsync -a` kept the laptop's
# mtimes, older than ~/owfs/target's artifacts, so cargo skipped rebuilding
# changed crates (a stale owfs-spdk rlib without `Admin`). -c: copy by content.
rsync -rlpc --delete --exclude target "$HOME/$STAGE/" "$HOME/owfs/"
cd ~/owfs && source ~/.cargo/env
cargo build --release -q
packaging/build-deb.sh >/dev/null
sudo DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l apt-get install -y -qq --reinstall ./target/debian/owfs-storage_*.deb >/dev/null 2>&1
echo "== installed $DEPLOYED"
for d in $(systemctl list-units --plain --no-legend 'owfs-chunkserver@*' | awk '{print $1}'); do
  t0=$(date +%s)
  sudo systemctl restart "$d"
  for _ in $(seq 600); do
    sudo journalctl -u "$d" --since "@$t0" --no-pager -q | grep -q "chunk server up" && break
    sleep 0.2
  done
  echo "  $d: $(systemctl is-active "$d") ($(( $(date +%s) - t0 ))s)"
  sleep 3 # let clients reconnect before the next one goes down
done
# Metadata servers: one at a time, and the next only once the restarted one
# has a leader and has applied everything the cluster had committed (else
# two down at once loses the Raft majority: clients stall, leases expire).
TOKEN=$(sudo cat /etc/owfs/token)
raft() { curl -sf -m 2 -H "Authorization: Bearer $TOKEN" "$1/raft/status"; }
for u in $(systemctl list-units --plain --no-legend 'owfs-meta@*' | awk '{print $1}'); do
  url=$(sudo systemctl cat "$u" | grep -o 'http://[0-9.:]*' | head -1 || true)
  [ -n "$url" ] || url="http://172.16.1.12:$((7000 + ${u//[!0-9]/}))"
  commit=$(for p in 7000 7001 7002; do raft "http://172.16.1.12:$p"; echo; done | python3 -c 'import sys,json
print(max([json.loads(l)["commit"] for l in sys.stdin if l.strip()] or [0]))')
  t0=$(date +%s)
  sudo systemctl restart "$u"
  ok=
  for _ in $(seq 300); do
    if raft "$url" | python3 -c "import sys,json; s=json.load(sys.stdin); sys.exit(0 if s.get('leader') and s['applied'] >= $commit else 1)" 2>/dev/null; then ok=1; break; fi
    sleep 0.2
  done
  state=$([ -n "$ok" ] && echo "caught up" || echo "NOT caught up after 60s")
  echo "  $u: $(systemctl is-active "$u") ($(( $(date +%s) - t0 ))s, $state)"
done
for u in owfs-manager owfs-nbd; do
  sudo systemctl restart "$u"; sleep 2; echo "  $u: $(systemctl is-active "$u")"
done
echo "$DEPLOYED" | sudo tee /var/lib/owfs-deployed >/dev/null
[ "$UPGRADE" = --upgrade ] && sudo owfsctl cluster upgrade >/dev/null
sudo owfsctl health
sudo owfsctl cluster level | head -1
EOF
