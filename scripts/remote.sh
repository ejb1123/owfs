#!/usr/bin/env bash
# Build/test on the Linux dev server instead of this machine.
#
#   scripts/remote.sh test                 # cargo test (whole workspace)
#   scripts/remote.sh test -p owfs-client  # any cargo test args
#   scripts/remote.sh cargo build --release
#   scripts/remote.sh run 'any shell command'   # in the synced tree
#
# The current working tree (whichever git worktree you run it from) is
# copied to ~/dev/<dir name>/ on the server, with its own target dir, so
# several worktrees can test at once. Tests use in-process clusters on temp
# files: they never touch the server's running owfs services or its drives
# (OWFS_TEST_DEVICE is left unset).
#
# Env: OWFS_DEV_HOST (default $OWFS_DEV_HOST), OWFS_DEV_JOBS (cargo -j).
set -euo pipefail
HOST=${OWFS_DEV_HOST:-$OWFS_DEV_HOST}
ROOT=$(git rev-parse --show-toplevel)
NAME=$(basename "$ROOT")
DEST="dev/$NAME"
JOBS=${OWFS_DEV_JOBS:-}

ssh -o BatchMode=yes "$HOST" "mkdir -p dev"
rsync -az --delete --exclude target --exclude .git --exclude .claude "$ROOT/" "$HOST:$DEST/"

cmd=${1:-test}; shift || true
case "$cmd" in
  test)  remote="cargo test ${JOBS:+-j $JOBS} $*" ;;
  cargo) remote="cargo $*" ;;
  run)   remote="$*" ;;
  *) echo "usage: $0 {test [args]|cargo <args>|run <cmd>}" >&2; exit 2 ;;
esac
# -tt only when we have a terminal (colors, Ctrl-C reaches the remote side).
TT=; [ -t 1 ] && TT=-tt
exec ssh $TT -o BatchMode=yes "$HOST" "cd $DEST && source ~/.cargo/env && unset OWFS_TEST_DEVICE && $remote"
