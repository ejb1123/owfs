#!/usr/bin/env python3
"""One line per fio run: throughput and CPU-seconds per GiB, storage side and
client side apart. Used by bench-cpu.sh via bench-clients.sh.

  bench_cpu_report.py <label> <dir> [remote]
  bench_cpu_report.py --self-test

<dir> holds fio.json, storage.pidstat (`pidstat -u -h 1` on the storage
host) and client.pidstat (same on the client host; empty when the clients
ran on the storage host). With clients on the storage host, kernel threads
can't be attributed to either side and are shown apart. A VM client's whole
cost is its qemu process on the storage host; the guest's own pidstat then
only says how that splits.
"""
import collections
import json
import sys


def load(path):
    """CPU-seconds per process name (pidstat samples are 1 s apart)."""
    cpu = collections.Counter()
    try:
        lines = open(path)
    except FileNotFoundError:
        return cpu
    for line in lines:
        f = line.split()
        if len(f) < 10 or not f[1].isdigit() or not f[2].isdigit():
            continue
        try:
            pct = float(f[-3])
        except ValueError:
            continue
        cpu[f[-1]] += pct / 100.0
    return cpu


def kind(cmd):
    if cmd.startswith("owfs-chunkserv"):
        return "chunk servers"
    if cmd.startswith("owfs-meta"):
        return "metadata"
    if cmd.startswith("owfs-"):
        if cmd.startswith("owfs-ublk"):
            return "owfs-ublk"
        # owfs-nbd: the benchmark's private NBD server is a client (the
        # cluster's own owfs-nbd service sits idle during a run).
        return "owfs-nbd" if cmd.startswith("owfs-nbd") else "other owfs"
    if cmd == "fio":
        return "fio"
    if cmd.startswith("qemu-system"):
        return "client VM"
    if cmd.startswith(("kworker", "ksoftirq", "irq/", "kthread", "rcu", "migration")):
        return "kernel threads"
    return "other"


def group(cpu):
    out = collections.Counter()
    for cmd, s in cpu.items():
        out[kind(cmd)] += s
    return out


def fmt(c, gib):
    return ", ".join(f"{k} {v / gib:.2f}" for k, v in c.most_common() if v / gib >= 0.005)


def main():
    label, d = sys.argv[1], sys.argv[2]
    remote = len(sys.argv) > 3 and sys.argv[3] == "remote"
    j = json.load(open(f"{d}/fio.json"))["jobs"][0]
    s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
    gib = s["io_bytes"] / 2**30
    here, there = group(load(f"{d}/storage.pidstat")), group(load(f"{d}/client.pidstat"))
    storage_keys = ("chunk servers", "metadata", "other owfs")
    storage = collections.Counter({k: here[k] for k in storage_keys})
    if remote:
        # Everything on the storage host except a client VM is storage's cost.
        storage["kernel threads"] = here["kernel threads"]
        storage["other"] = here["other"] + here["fio"] + here["owfs-ublk"] + here["owfs-nbd"]
        clients = collections.Counter({k: v for k, v in there.items()})
        vm = here["client VM"]
        client_total = vm if vm else sum(clients.values())
        shared = collections.Counter()
    else:
        clients = collections.Counter({k: here[k] for k in ("owfs-ublk", "owfs-nbd", "fio")})
        client_total = sum(clients.values())
        shared = collections.Counter({k: here[k] for k in ("kernel threads", "other")})
        vm = 0
    st = sum(storage.values())
    total = st + client_total + sum(shared.values())
    line = (f"{label}: {gib:.1f} GiB at {s['bw'] / 2**20:.2f} GiB/s, {s['iops']:.0f} IOPS"
            f" | CPU-s/GiB total {total / gib:.2f}"
            f" | storage {st / gib:.2f} ({fmt(storage, gib)})"
            f" | clients {client_total / gib:.2f}")
    if vm:
        line += f" (VM qemu; guest: {fmt(clients, gib)})"
    else:
        line += f" ({fmt(clients, gib)})"
    if shared and sum(shared.values()):
        line += f" | unattributed {sum(shared.values()) / gib:.2f} ({fmt(shared, gib)})"
    print(line)


def self_test():
    import os
    import tempfile

    def pidstat(rows):  # rows: (command, %CPU) for one 1-s sample each
        head = "# Time UID PID %usr %system %guest %wait %CPU CPU Command\n"
        return head + "".join(f"1700000000 0 {100 + i} 1.00 1.00 0.00 0.00 {pct:.2f} 3 {cmd}\n"
                              for i, (cmd, pct) in enumerate(rows))

    def run(storage, client, remote):
        with tempfile.TemporaryDirectory() as d:
            # 2 GiB written
            json.dump({"jobs": [{"write": {"io_bytes": 2 << 30, "bw": 1 << 20, "iops": 1024},
                                 "read": {"io_bytes": 0, "bw": 0, "iops": 0}}]}, open(f"{d}/fio.json", "w"))
            open(f"{d}/storage.pidstat", "w").write(pidstat(storage))
            open(f"{d}/client.pidstat", "w").write(pidstat(client))
            r, w = os.pipe()
            saved = os.dup(1)
            os.dup2(w, 1)
            try:
                sys.argv = ["x", "t", d] + (["remote"] if remote else [])
                main()
                sys.stdout.flush()
            finally:
                os.dup2(saved, 1)
                os.close(w)
            return os.read(r, 65536).decode()

    # Same host: 4 s chunk servers, 2 s ublk, 1 s fio, 1 s kworker -> /2 GiB
    out = run([("owfs-chunkserv", 400), ("owfs-ublk", 200), ("fio", 100), ("kworker/3:1", 100)], [], False)
    assert "total 4.00" in out and "storage 2.00" in out and "clients 1.50" in out and "unattributed 0.50" in out, out
    # VM: the client side is qemu, guest split shown, kernel threads are storage's
    out = run([("owfs-chunkserv", 400), ("qemu-system-x86", 300), ("ksoftirqd/3", 100)],
              [("owfs-ublk", 200), ("fio", 50)], True)
    assert "total 4.00" in out and "storage 2.50" in out and "clients 1.50 (VM qemu; guest: owfs-ublk 1.00, fio 0.25)" in out, out
    # Second machine: client side is everything sampled there
    out = run([("owfs-chunkserv", 400), ("owfs-meta", 20)], [("owfs-ublk", 200), ("fio", 40), ("kworker/1:0", 20)], True)
    assert "storage 2.10" in out and "clients 1.30" in out and "total 3.40" in out, out
    # NBD clients on the same host count as clients
    out = run([("owfs-chunkserv", 400), ("owfs-nbd", 200), ("fio", 100)], [], False)
    assert "storage 2.00" in out and "clients 1.50 (owfs-nbd 1.00, fio 0.50)" in out, out
    print("bench_cpu_report self-test: ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    else:
        main()
