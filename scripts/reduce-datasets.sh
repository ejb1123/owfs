#!/usr/bin/env bash
# Realistic data sets for measuring data reduction (docs/design-reduce.md):
#   vm.raw     Ubuntu 24.04 cloud image, converted to a raw disk image
#   db.sqlite  a pgbench-shaped database (accounts/branches/tellers/history
#              plus an orders table with text), built with Python's sqlite3
#   logs.txt   this machine's journal + syslog/kern logs as text (stays on this host;
#              only ratios are reported)
# Then: cargo run --release -p owfs-client --example reducebench -- $DIR/*
#
# Usage: scripts/reduce-datasets.sh [DIR]   (default /var/lib/reduce)
set -euo pipefail
DIR=${1:-/var/lib/reduce}
sudo mkdir -p "$DIR"
sudo chown "$(id -u):$(id -g)" "$DIR"
cd "$DIR"

if [ ! -s vm.raw ]; then
  curl -fsSL -o vm.qcow2 https://cloud-images.ubuntu.com/noble/current/noble-server-cloudimg-amd64.img
  qemu-img convert -O raw vm.qcow2 vm.raw
  rm -f vm.qcow2
fi

if [ ! -s db.sqlite ]; then
  python3 - <<'EOF'
import sqlite3, random, datetime
random.seed(1)
db = sqlite3.connect("db.sqlite.tmp")
db.execute("PRAGMA page_size=4096")
db.execute("PRAGMA journal_mode=OFF")
db.execute("PRAGMA synchronous=OFF")
db.executescript("""
create table branches(bid integer primary key, bbalance integer, filler char(88));
create table tellers(tid integer primary key, bid integer, tbalance integer, filler char(84));
create table accounts(aid integer primary key, bid integer, abalance integer, filler char(84));
create table history(tid integer, bid integer, aid integer, delta integer, mtime timestamp, filler char(22));
create table orders(id integer primary key, customer text, email text, status text, total real, created text, note text);
""")
scale = 40
db.executemany("insert into branches values(?,?,?)", ((b, 0, " " * 88) for b in range(1, scale + 1)))
db.executemany("insert into tellers values(?,?,?,?)", ((t, (t - 1) // 10 + 1, 0, " " * 84) for t in range(1, scale * 10 + 1)))
db.executemany("insert into accounts values(?,?,?,?)",
               ((a, (a - 1) // 100000 + 1, random.randint(-5000, 5000), " " * 84) for a in range(1, scale * 100000 + 1)))
t0 = datetime.datetime(2026, 1, 1)
db.executemany("insert into history values(?,?,?,?,?,?)",
               ((random.randint(1, scale * 10), random.randint(1, scale), random.randint(1, scale * 100000),
                 random.randint(-5000, 5000), (t0 + datetime.timedelta(seconds=i * 3)).isoformat(), " " * 22)
                for i in range(1_000_000)))
first = ["anna", "ben", "chen", "dana", "eli", "fatima", "goran", "hana", "ivan", "jun", "kofi", "lena", "marta", "nils"]
last = ["smith", "garcia", "nguyen", "kowalski", "okafor", "tanaka", "muller", "rossi", "silva", "kim"]
status = ["new", "paid", "shipped", "delivered", "returned", "cancelled"]
words = "please leave at the front door call before delivery gift wrap fragile handle with care no substitutions".split()
def order(i):
    f, l = random.choice(first), random.choice(last)
    return (i, f"{f} {l}", f"{f}.{l}{random.randint(1, 999)}@example.com", random.choice(status),
            round(random.uniform(5, 900), 2), (t0 + datetime.timedelta(minutes=i)).isoformat(),
            " ".join(random.choices(words, k=random.randint(0, 12))))
db.executemany("insert into orders values(?,?,?,?,?,?,?)", (order(i) for i in range(1, 1_500_001)))
db.execute("create index orders_customer on orders(customer)")
db.execute("create index history_aid on history(aid)")
db.commit()
# Some churn, like a live database: updates and deletes leave free pages.
for _ in range(20):
    db.executemany("update accounts set abalance = abalance + ? where aid = ?",
                   ((random.randint(-100, 100), random.randint(1, scale * 100000)) for _ in range(50000)))
db.execute("delete from orders where status = 'cancelled' and id % 3 = 0")
db.commit()
db.close()
EOF
  mv db.sqlite.tmp db.sqlite
fi

if [ ! -s logs.txt ]; then
  { journalctl -o short-iso --no-pager 2>/dev/null
    sudo sh -c 'zcat -f /var/log/syslog* /var/log/kern.log* 2>/dev/null' ; } | head -c 1073741824 > logs.txt || true
fi
ls -la "$DIR"
