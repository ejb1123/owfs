# Sourced on the dev server by scripts/remote.sh: take /tmp/owfs-dev.lock on
# fd 9, shared (-s: tests, builds) or exclusive (-x: benchmarks, e2e).
#
# - Exclusive requests register an intent (/tmp/owfs-dev.excl/<pid>); new
#   shared requests wait while a live exclusive request is registered, so a
#   stream of tests can't starve benchmarks (flock alone isn't fair).
# - A waiter whose ssh session is gone (reparented to init) gives up instead
#   of running later with nobody attached.
_mode=${1:--s}
exec 9>/tmp/owfs-dev.lock
_want=/tmp/owfs-dev.excl
mkdir -p "$_want" 2>/dev/null; chmod 1777 "$_want" 2>/dev/null || true
if [ "$_mode" = -x ]; then
  : > "$_want/$$"
  trap 'rm -f "$_want/$$"' EXIT
fi
_said=
while :; do
  if [ "$_mode" = -x ]; then
    flock -n -x 9 && { rm -f "$_want/$$"; break; }
  else
    _live=
    for _f in "$_want"/*; do
      [ -e "$_f" ] || continue
      if kill -0 "${_f##*/}" 2>/dev/null; then _live=1; break; else rm -f "$_f"; fi
    done
    [ -z "$_live" ] && flock -n -s 9 && break
  fi
  [ -n "$_said" ] || { echo "[remote.sh] waiting for the server lock (benchmarks have priority over tests)" >&2; _said=1; }
  if [ "$(ps -o ppid= -p $$ | tr -d ' ')" = 1 ]; then
    echo "[remote.sh] the caller went away while waiting; giving up" >&2
    exit 3
  fi
  sleep 2
done
unset _mode _want _said _live _f
