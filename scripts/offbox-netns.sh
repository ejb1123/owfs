#!/usr/bin/env bash
# Clients over the real wire without touching the NIC's configuration: a
# network namespace with a macvlan on a ConnectX port that is NOT the
# cluster's (dev-server: ens3f1np1, card 1 port 2). In the namespace the
# cluster's address (172.16.1.12, port 1) isn't local, so TCP and RoCE leave
# through port 2, cross the switch and come back in port 1, as from another
# host. RDMA devices are shared across namespaces (`rdma system`: netns
# shared), and mlx5 adds a RoCE GID for the macvlan's address.
#
# The parent stays bound to mlx5 and keeps its address and default route;
# only a child interface is added (and removed by `down`). Two pinned entries
# make the path symmetric, both undone by `down`:
# - in the namespace, the cluster address -> port 1's MAC (permanent
#   neighbour): with arp_ignore=0 port 2 also answers ARP for it, and frames
#   to port 2's MAC would land on the wrong RDMA device;
# - on the host, a /32 route to the namespace's address via port 1: the host
#   otherwise picks port 2 for the subnet, and a macvlan never receives what
#   its own parent transmits (the switch doesn't hairpin).
#
#   sudo scripts/offbox-netns.sh up       # namespace + macvlan + DHCP address
#   sudo scripts/offbox-netns.sh exec cmd # run in it
#   sudo scripts/offbox-netns.sh wirecheck  # ib_write_bw namespace -> cluster port
#   sudo scripts/offbox-netns.sh down
# Bench: sudo CLIENT_NETNS=offbox CLIENT_CPUS=8-15,24-31 STORAGE_CPUS=0-7,16-23 scripts/bench-cpu.sh 8
#
# Env: OFFBOX_PARENT=ens3f1np1, OFFBOX_NS=offbox, OFFBOX_MAC (fixed, locally
# administered, so DHCP hands out the same lease every run), OFFBOX_IP=a.b.c.d/nn
# (static instead of DHCP).
set -euo pipefail
PARENT=${OFFBOX_PARENT:-ens3f1np1}
NS=${OFFBOX_NS:-offbox}
MAC=${OFFBOX_MAC:-02:6f:66:62:6f:78}
IF=offbox0
export LC_ALL=C.UTF-8
log() { echo "[offbox-netns] $*" >&2; }
die() { log "error: $*"; exit 1; }
nsx() { ip netns exec "$NS" "$@"; }

cluster_ip() { grep -o 'OWFS_META=.*' /etc/owfs/owfs.env | grep -oE '[0-9]+(\.[0-9]+){3}' | head -1; }

cmd_up() {
  ip netns list | grep -qw "$NS" && { log "already up: $(nsx ip -4 -br addr show $IF)"; return 0; }
  local cip; cip=$(cluster_ip)
  ip -4 -o addr show dev "$PARENT" | grep -qw "$cip" && die "$PARENT carries the cluster address $cip: use the other port"
  ip netns add "$NS"
  trap 'ip netns del "$NS" 2>/dev/null' ERR
  ip link add "$IF" link "$PARENT" address "$MAC" type macvlan mode bridge
  ip link set "$IF" netns "$NS"
  nsx ip link set lo up
  nsx ip link set "$IF" up
  if [ -n "${OFFBOX_IP:-}" ]; then
    nsx ip addr add "$OFFBOX_IP" dev "$IF"
  else
    # busybox udhcpc with a script that only sets the address: no resolv.conf,
    # hostname or routes beyond the subnet (a namespace doesn't isolate those files).
    local s; s=$(mktemp /tmp/offbox-udhcpc.XXXX)
    cat > "$s" <<'EOF'
#!/bin/sh
[ "$1" = bound ] || [ "$1" = renew ] || exit 0
ip addr flush dev "$interface"
ip addr add "$ip/${mask:-24}" dev "$interface"
EOF
    chmod +x "$s"
    nsx busybox udhcpc -i "$IF" -n -q -t 5 -T 2 -s "$s" >/dev/null 2>&1 || { rm -f "$s"; die "no DHCP lease on $PARENT's network"; }
    rm -f "$s"
  fi
  local a; a=$(nsx ip -4 -o addr show dev "$IF" | awk '{print $4}')
  [ -n "$a" ] || die "no address"
  local cnd cmac
  cnd=$(ip -4 -o addr | awk -v ip="$cip" '$4 ~ "^"ip"/" {print $2}' | head -1)
  cmac=$(cat /sys/class/net/$cnd/address)
  nsx ip neigh replace "$cip" lladdr "$cmac" dev "$IF" nud permanent
  ip route replace "${a%/*}/32" dev "$cnd" src "$cip"
  echo "${a%/*}/32 $cnd" > "/run/offbox-netns.$NS.route"
  nsx ping -c1 -W2 "$cip" >/dev/null || { cmd_down; die "can't reach $cip from the namespace"; }
  trap - ERR
  log "up: $NS/$IF $a on $PARENT ($(ls /sys/class/net/$PARENT/device/infiniband)), cluster $cip reachable"
}

cmd_down() {
  ip netns list | grep -qw "$NS" || return 0
  local p
  for p in $(ip netns pids "$NS"); do
    case "$(cat /proc/$p/comm)" in owfs-ublk) die "owfs-ublk (pid $p) still runs in $NS: unmap its devices first";; esac
  done
  ip netns del "$NS"
  if [ -f "/run/offbox-netns.$NS.route" ]; then
    read -r dst dev < "/run/offbox-netns.$NS.route"
    ip route del "$dst" dev "$dev" 2>/dev/null || true
    rm -f "/run/offbox-netns.$NS.route"
  fi
  log "down"
}

cmd_wirecheck() {  # RDMA write bandwidth namespace (port 2) -> cluster port (port 1), over the switch
  local cip nd ib pib
  cip=$(cluster_ip)
  nd=$(ip -4 -o addr | awk -v ip="$cip" '$4 ~ "^"ip"/" {print $2}' | head -1)
  ib=$(ls /sys/class/net/$nd/device/infiniband | head -1)
  pib=$(ls /sys/class/net/$PARENT/device/infiniband | head -1)
  log "ib_write_bw -R, 4 QPs, 1 MiB: $NS ($pib) -> $cip ($ib)"
  timeout 40 ib_write_bw -R -d "$ib" -q 4 -s 1048576 -D 5 --report_gbits >/dev/null 2>&1 &
  sleep 2
  nsx ib_write_bw -R -d "$pib" -q 4 -s 1048576 -D 5 --report_gbits "$cip" | tail -2
  wait || true
}

case "${1:-}" in
  up) cmd_up ;;
  down) cmd_down ;;
  exec) shift; nsx "$@" ;;
  wirecheck) cmd_wirecheck ;;
  *) sed -n '2,26p' "$0"; exit 2 ;;
esac
