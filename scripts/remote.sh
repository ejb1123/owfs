#!/usr/bin/env bash
# Build/test on the Linux dev server instead of this machine.
#
#   scripts/remote.sh test                 # cargo test (whole workspace)
#   scripts/remote.sh test -p owfs-client  # any cargo test args
#   scripts/remote.sh cargo build --release
#   scripts/remote.sh run 'any shell command'   # in the synced tree
#   scripts/remote.sh e2e volumes|heal|ha|fuse   # an end-to-end suite (release build, sudo)
#   scripts/remote.sh bench 'cmd'              # a benchmark: runs ALONE on the server
#
# One lock on the server keeps agents from skewing each other's numbers:
# test/cargo/run take it shared (they may overlap each other), bench/e2e
# take it exclusive (they wait for running builds/tests, and nothing else
# starts until they finish). deploy-server.sh takes it exclusive too.
#
# The current working tree (whichever git worktree you run it from) is
# copied to ~/dev/<dir name>/ on the server, with its own target dir, so
# several worktrees can test at once. Tests use in-process clusters on temp
# files: they never touch the server's running owfs services or its drives
# (OWFS_TEST_DEVICE is left unset).
#
# Env: OWFS_DEV_HOST (user@host of the dev server; else the first line of
# .owfs-dev-host in the worktree root, which git ignores), OWFS_DEV_JOBS (cargo -j).
set -euo pipefail
ROOT=$(git rev-parse --show-toplevel)
HOST=${OWFS_DEV_HOST:-$(head -n1 "$ROOT/.owfs-dev-host" 2>/dev/null || true)}
[ -n "$HOST" ] || { echo "set OWFS_DEV_HOST=user@host (or write it to $ROOT/.owfs-dev-host)" >&2; exit 2; }
NAME=$(basename "$ROOT")
DEST="dev/$NAME"
JOBS=${OWFS_DEV_JOBS:-}

# One authenticated connection shared by every remote.sh run (and every
# agent): an SSH agent that asks to approve each signature sees one request
# per 8 h of activity instead of three per run (user decision 2026-12-04).
export RSYNC_RSH="ssh -o BatchMode=yes -o ControlMaster=auto -o ControlPath=$HOME/.ssh/cm-%C -o ControlPersist=8h"
SSH="$RSYNC_RSH"
$SSH "$HOST" "mkdir -p dev"
rsync -az --delete --exclude target --exclude .git --exclude .claude "$ROOT/" "$HOST:$DEST/"

cmd=${1:-test}; shift || true
LOCK=-s
case "$cmd" in
  test)  remote="cargo test ${JOBS:+-j $JOBS} $*" ;;
  cargo) remote="cargo $*" ;;
  run)   remote="$*" ;;
  bench) LOCK=-x; remote="$*" ;;
  e2e)   LOCK=-x  # fixed 127.0.0.1 ports: one suite at a time
         # Real processes on 127.0.0.1 (the live cluster listens elsewhere);
         # the metadata "device" is an image file.
         remote="cargo build --release -q && truncate -s 256M /tmp/owfs-e2e-meta-\$\$.img && \
           LC_ALL=C.UTF-8 scripts/e2e-${1:?suite}.sh /tmp/owfs-e2e-meta-\$\$.img; \
           rc=\$?; rm -f /tmp/owfs-e2e-meta-\$\$.img; exit \$rc" ;;
  *) echo "usage: $0 {test [args]|cargo <args>|run <cmd>|e2e <suite>|bench <cmd>}" >&2; exit 2 ;;
esac
# -tt only when we have a terminal (colors, Ctrl-C reaches the remote side).
TT=; [ -t 1 ] && TT=-tt
# Lock: see scripts/server-lock.sh (exclusive requests have priority; a
# waiter whose caller went away gives up).
LOCKED="cd $DEST && . scripts/server-lock.sh $LOCK && cd"
# Builds: no debug info and no incremental cache by default (22 worktrees'
# target dirs filled the server's root fs; backtraces keep function names).
# Override per call, e.g. CARGO_PROFILE_DEV_DEBUG=1 in the command. Tests
# open many sockets and files: raise the fd limit (1024 after a reboot made
# test chunk servers fail with EMFILE).
# The command runs in a subshell without fd 9: the wrapper shell holds the
# lock for exactly as long as the command runs, and nothing the command
# starts (a daemon left running, a deploy that then waits for the deploy
# lock) can inherit it. An inherited fd 9 once deadlocked the server: an
# orphaned deploy waiter held the dev lock exclusively while waiting for the
# deploy lock, which the lab held while waiting for the dev lock.
exec $SSH $TT "$HOST" "$LOCKED; cd $DEST && source ~/.cargo/env && unset OWFS_TEST_DEVICE && ulimit -n 65536 && export CARGO_PROFILE_DEV_DEBUG=\${CARGO_PROFILE_DEV_DEBUG:-0} CARGO_INCREMENTAL=\${CARGO_INCREMENTAL:-0} && ( exec 9>&-; $remote )"
