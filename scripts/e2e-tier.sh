#!/usr/bin/env bash
# End-to-end test of tiering and snapshot-to-object with real processes:
# 6 chunk servers, a metadata server, a local S3 server (the owfs-s3 test
# server, memory only), and owfsctl / owfs-tier driving everything.
#
#   scripts/remote.sh run 'source ~/.cargo/env; scripts/e2e-tier.sh'
#
# No sudo, no devices: drives are image files under $W (tmpfs), ports are
# $BASE.. (default 17300; set BASE to run two at once). Debug build.
set -euo pipefail

export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
BASE=${BASE:-17300}
META=http://127.0.0.1:$BASE
S3PORT=$((BASE + 99))
W=${W:-/tmp/owfs-tier-e2e-$BASE}
BIN=${BIN:-$PWD/target/debug}
PIDS=()
export OWFS_S3_S3T_ACCESS_KEY_ID=e2e-ak OWFS_S3_S3T_SECRET_ACCESS_KEY=$(head -c 18 /dev/urandom | base64 | tr -d '/+=')
# Backups given by endpoint (DR) look credentials up under --creds NAME.
export OWFS_S3_DR_ACCESS_KEY_ID=$OWFS_S3_S3T_ACCESS_KEY_ID OWFS_S3_DR_SECRET_ACCESS_KEY=$OWFS_S3_S3T_SECRET_ACCESS_KEY

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mok\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; exit 1; }
eq() { if [ "$2" = "$3" ]; then pass "$1"; else fail "$1: got [$2], want [$3]"; fi; }
wait_http() { curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }
ctl() { $BIN/owfsctl --meta $META "$@"; }
sum() { sha256sum | cut -c1-16; }
cleanup() {
  # A check can fail while S3 is frozen (kill -STOP): resume it first, or it
  # never acts on the TERM and `wait` hangs (and so does the server lock).
  [ -n "${S3_PID:-}" ] && kill -CONT "$S3_PID" 2>/dev/null || true
  for p in "${PIDS[@]}" ${S3_PID:-}; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$W"
}
trap cleanup EXIT

say "build"
CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 cargo build -q --bin owfs-meta --bin owfs-chunkserver --bin owfsctl --bin owfs-tier
CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 cargo build -q -p owfs-s3 --features server --example s3server

say "cluster: 6 chunk servers (4+2, 64K), metadata, S3 on :$S3PORT"
rm -rf "$W" && mkdir -p "$W"
$BIN/examples/s3server 127.0.0.1:$S3PORT "$OWFS_S3_S3T_ACCESS_KEY_ID" "$OWFS_S3_S3T_SECRET_ACCESS_KEY" bkt >"$W/s3.log" 2>&1 &
S3_PID=$!
CS=()
for i in 1 2 3 4 5 6; do
  $BIN/owfs-chunkserver --listen 127.0.0.1:$((BASE + i)) --device "$W/cs$i.img" --create-size 512M --max-chunk 1M >"$W/cs$i.log" 2>&1 &
  PIDS+=($!)
  CS+=(--chunkserver "http://127.0.0.1:$((BASE + i))")
done
for i in 1 2 3 4 5 6; do wait_http http://127.0.0.1:$((BASE + i))/health; done
truncate -s 256M "$W/meta.img"
$BIN/owfs-meta --listen 127.0.0.1:$BASE --device "$W/meta.img" "${CS[@]}" --layout 4+2 --chunk-size 64K --format >"$W/meta.log" 2>&1 &
PIDS+=($!)
wait_http $META/config
wait_http http://127.0.0.1:$S3PORT/
eq "cluster level includes tiering" "$(ctl --json cluster level | python3 -c 'import json,sys; print(json.load(sys.stdin)["level"] >= 5)')" True

say "tier target"
ctl tier target add s3t --endpoint http://127.0.0.1:$S3PORT --bucket bkt --prefix e2e/
eq "target listed" "$(ctl tier target list | awk '{print $1}')" s3t
if OWFS_S3_BAD_ACCESS_KEY_ID=x OWFS_S3_BAD_SECRET_ACCESS_KEY=y ctl tier target add bad --endpoint http://127.0.0.1:$S3PORT --bucket bkt 2>/dev/null; then
  fail "a target with wrong credentials was accepted"
fi
pass "wrong credentials refused at add"

# Test data: 48 MiB, random 1 MiB pieces in a sea of zeros.
python3 - "$W" <<'EOF'
import os, sys, random
w = sys.argv[1]
r = random.Random(7)
a = bytearray(48 << 20)
for i in range(0, 48, 3):
    a[i << 20:(i + 1) << 20] = r.randbytes(1 << 20)
open(f"{w}/d1", "wb").write(a)
b = bytearray(a)
b[(13 << 20) + 5:(13 << 20) + 5 + 70000] = r.randbytes(70000)  # one 4 MiB backup chunk changes
open(f"{w}/d2", "wb").write(b)
EOF

for layout in segments stripes; do
  say "backups ($layout volume)"
  v=v-$layout
  ctl volume create $v --size 48M --layout $layout >/dev/null
  ctl volume import $v < "$W/d1"
  ctl volume snapshot create $v s1
  ctl backup --target s3t push $v s1 | tee "$W/push1"
  ctl volume import $v < "$W/d2"
  ctl volume snapshot create $v s2
  ctl backup --target s3t push $v s2 --incremental | tee "$W/push2"
  if [ $layout = segments ]; then
    grep -q "^read.*uploaded 4.0 MiB" "$W/push2" && pass "incremental uploaded one chunk" || fail "incremental: $(cat $W/push2)"
  else
    # Same data as the first volume: content addressing stores nothing new.
    grep -q "^read.*uploaded 0.0 B" "$W/push1" && grep -q "^read.*uploaded 0.0 B" "$W/push2" \
      && pass "dedup across volumes: nothing uploaded" || fail "dedup: $(cat $W/push1 $W/push2)"
  fi
  ids=($(ctl backup --target s3t list $v))
  eq "two pushes listed" "${#ids[@]}" 2
  ctl backup --target s3t verify "${ids[1]}" >/dev/null && pass "verify"
  ctl backup --target s3t restore "${ids[0]}" r1-$layout --layout segments >/dev/null
  ctl backup --endpoint http://127.0.0.1:$S3PORT --bucket bkt --prefix e2e --creds dr restore "${ids[1]}" r2-$layout >/dev/null
  eq "restore of s1 (into a segment volume)" "$(ctl volume export r1-$layout | sum)" "$(sum < "$W/d1")"
  eq "restore of s2 by endpoint (DR path, stripe volume)" "$(ctl volume export r2-$layout | sum)" "$(sum < "$W/d2")"

  say "mount a push ($layout volume)"
  ctl backup --target s3t mount "${ids[1]}" m-$layout
  eq "mounted push reads from S3" "$(ctl volume export m-$layout | sum)" "$(sum < "$W/d2")"
  ctl tier fetch m-$layout
  kill -STOP $S3_PID
  eq "after fetch, mounted volume readable with S3 frozen" "$(timeout 60 $BIN/owfsctl --meta $META volume export m-$layout | sum)" "$(sum < "$W/d2")"
  kill -CONT $S3_PID
  # Writes to a mounted push win over the backup: mount s1, overwrite with d2.
  # (S3 stays up: until fetched, opening a mounted volume reads its manifest.)
  ctl backup --target s3t mount "${ids[0]}" mw-$layout >/dev/null
  ctl volume import mw-$layout < "$W/d2"
  eq "writes to a mounted push read back over the backup" "$(ctl volume export mw-$layout | sum)" "$(sum < "$W/d2")"

  say "tiering ($layout volume)"
  # More writer sessions so the segment volume has sealed epochs.
  ctl volume import $v < "$W/d1"
  ctl volume import $v < "$W/d2"
  ctl tier policy set $v --target s3t --copy-after 0 --release-after 1s
  ctl tier policy show $v
  ctl tier run --no-heat --state "$W/run-state.json"
  sleep 2
  ctl tier run --no-heat --state "$W/run-state.json"
  ctl tier status $v | tee "$W/st"
  released=$(awk 'NR==2 {print $4}' "$W/st")
  [ "${released:-0}" -gt 0 ] && pass "$released units released to S3" || fail "nothing released: $(cat $W/st)"
  eq "contents with released data read from S3" "$(ctl volume export $v | sum)" "$(sum < "$W/d2")"
  eq "snapshot s1 still reads" "$(ctl volume export $v@s1 | sum)" "$(sum < "$W/d1")"
  ctl tier policy clear $v
  ctl tier fetch $v
  kill -STOP $S3_PID
  eq "after fetch, readable with S3 frozen" "$(timeout 60 $BIN/owfsctl --meta $META volume export $v | sum)" "$(sum < "$W/d2")"
  kill -CONT $S3_PID
done

say "owfs-tier daemon (one pass)"
ctl tier policy set v-stripes --target s3t --copy-after 0
$BIN/owfs-tier --meta $META --once --state "$W/tier-state.json" --no-heat >"$W/tier.log" 2>&1 || { cat "$W/tier.log"; fail "daemon pass"; }
[ -s "$W/tier-state.json" ] && pass "state file written" || fail "no state file"

say "encrypted volume backups"
export OWFS_KMS="file:$W/kek"
ctl kms new-key --dir "$W/kek" >/dev/null
ctl volume create v-enc --size 48M --layout segments --encrypt >/dev/null
ctl volume import v-enc < "$W/d1"
ctl volume snapshot create v-enc s
ctl backup --target s3t push v-enc s >/dev/null
eid=$(ctl backup --target s3t list v-enc)
sealed=$(ctl --json backup --target s3t show "$eid" | python3 -c 'import json,sys; m=json.load(sys.stdin); print(bool(m.get("crypt")) and all(h.startswith("x") for _, h in m["chunks"]))')
eq "push of an encrypted volume is sealed (wrapped keys, keyed chunk ids)" "$sealed" True
ctl backup --target s3t verify "$eid" >/dev/null && pass "verify without keys"
ctl backup --target s3t restore "$eid" r-enc --layout stripes >/dev/null
eq "encrypted restore reads back" "$(ctl volume export r-enc | sum)" "$(sum < "$W/d1")"
ctl volume info r-enc | grep -q "encrypted: key generations" && pass "restored volume is encrypted" || fail "r-enc not encrypted"
ctl backup --target s3t mount "$eid" m-enc >/dev/null
eq "encrypted mount reads back" "$(ctl volume export m-enc | sum)" "$(sum < "$W/d1")"
ctl volume info m-enc | grep -q "encrypted: key generations" && pass "mounted volume is encrypted" || fail "m-enc not encrypted"
# Without the key provider the push can't be read.
OWFS_KMS= $BIN/owfsctl --meta $META backup --target s3t restore "$eid" r-nokey >/dev/null 2>&1 && fail "restored without keys" || pass "no key provider, no restore"
unset OWFS_KMS

say "prune"
# A push whose data nothing else shares, then deleted.
ctl volume create v-x --size 8M >/dev/null
head -c 4M /dev/urandom | ctl volume import v-x
ctl volume snapshot create v-x s
ctl backup --target s3t push v-x s >/dev/null
for b in $(ctl backup --target s3t list v-segments) $(ctl backup --target s3t list v-x); do ctl backup --target s3t delete "$b"; done
ctl backup --target s3t prune --grace 0 | tee "$W/prune"
grep -q "deleted [1-9]" "$W/prune" && pass "unreferenced chunks pruned" || fail "prune: $(cat $W/prune)"
ids=($(ctl backup --target s3t list v-stripes))
ctl backup --target s3t verify "${ids[1]}" >/dev/null && pass "the other volume's pushes intact"

say "all tiering e2e checks passed"
