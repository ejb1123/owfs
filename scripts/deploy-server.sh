#!/usr/bin/env bash
# Deploy the current worktree to the dev server's running cluster: build,
# package, reinstall, rolling restart (one service at a time, waiting for
# each chunk server to report ready), then show health and feature level.
#
#   scripts/deploy-server.sh            # deploy
#   scripts/deploy-server.sh --upgrade  # ...and raise the cluster feature level
#
# Env: OWFS_DEV_HOST (default $OWFS_DEV_HOST).
set -euo pipefail
HOST=${OWFS_DEV_HOST:-$OWFS_DEV_HOST}
ROOT=$(git rev-parse --show-toplevel)
UPGRADE=${1:-}
rsync -az --delete --exclude target --exclude .git --exclude .claude "$ROOT/" "$HOST:owfs/"
ssh -o BatchMode=yes "$HOST" UPGRADE="$UPGRADE" 'bash -s' <<'EOF'
set -euo pipefail
export LC_ALL=C.UTF-8
# Exclusive: no benchmarks or tests while the cluster restarts.
exec 9>/tmp/owfs-dev.lock
flock -n -x 9 || { echo "[deploy] waiting for the server lock" >&2; flock -x 9; }
cd ~/owfs && source ~/.cargo/env
cargo build --release -q
packaging/build-deb.sh >/dev/null
sudo DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l apt-get install -y -qq --reinstall ./target/debian/owfs_*.deb >/dev/null 2>&1
echo "== installed $(git -C ~/owfs rev-parse --short HEAD 2>/dev/null || echo build)"
for d in $(systemctl list-units --plain --no-legend 'owfs-chunkserver@*' | awk '{print $1}'); do
  t0=$(date +%s)
  sudo systemctl restart "$d"
  for _ in $(seq 600); do
    sudo journalctl -u "$d" --since "@$t0" --no-pager -q | grep -q "chunk server up" && break
    sleep 0.2
  done
  echo "  $d: $(systemctl is-active "$d") ($(( $(date +%s) - t0 ))s)"
done
for u in $(systemctl list-units --plain --no-legend 'owfs-meta@*' | awk '{print $1}') owfs-manager owfs-nbd; do
  sudo systemctl restart "$u"; sleep 2; echo "  $u: $(systemctl is-active "$u")"
done
[ "$UPGRADE" = --upgrade ] && sudo owfsctl cluster upgrade >/dev/null
sudo owfsctl health
sudo owfsctl cluster level | head -1
EOF
