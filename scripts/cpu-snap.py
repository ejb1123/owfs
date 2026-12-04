#!/usr/bin/env python3
"""CPU accounting for bench-poll.sh.

  cpu-snap.py snap OUT.json PID...        every thread's utime+stime (ticks), plus /proc/stat
  cpu-snap.py report LABEL BEFORE AFTER FIO_JSON [--threads]

The report prints IOPS, mean latency and CPU-microseconds per I/O, split
by process type (ublk, chunk servers, metadata) and whole box, and with
--threads by thread kind within each type (tokio workers, ublk queues, the
I/O driver, io_uring workers, ...). Threads that came and went between the
two snapshots are missed (io_uring workers can); the whole-box number
catches them.
"""
import collections, json, os, re, sys, time

HZ = os.sysconf("SC_CLK_TCK")


def task_ticks(pid, tid):
    with open(f"/proc/{pid}/task/{tid}/stat") as f:
        s = f.read()
    rest = s[s.rindex(")") + 2:].split()
    return int(rest[11]) + int(rest[12])  # utime, stime


def snap(out, pids):
    d = {"t": time.time(), "tasks": {}, "stat": None}
    for pid in pids:
        try:
            comm = open(f"/proc/{pid}/comm").read().strip()
            for tid in os.listdir(f"/proc/{pid}/task"):
                try:
                    name = open(f"/proc/{pid}/task/{tid}/comm").read().strip()
                    d["tasks"][f"{pid}/{tid}"] = [comm, name, task_ticks(pid, tid)]
                except OSError:
                    pass
        except OSError:
            pass
    with open("/proc/stat") as f:
        cpu = f.readline().split()[1:]
    d["stat"] = [int(x) for x in cpu]  # user nice system idle iowait irq softirq steal
    json.dump(d, open(out, "w"))


def kind(comm):
    if comm.startswith("owfs-chunkserv"):
        return "chunk"
    if comm.startswith("owfs-ublk"):
        return "ublk"
    if comm.startswith("owfs-meta"):
        return "meta"
    if comm.startswith("polldrive"):
        return "client"
    return comm


def thread_kind(name):
    # Collapse numbered threads: "iou-wrk-1234" -> "iou-wrk", "tokio-runtime-w" stays.
    return re.sub(r"[-_ ]?\d+$", "", name)


def report(label, b, a, fio, threads):
    j = json.load(open(fio))["jobs"][0]
    s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
    lat = s.get("clat_ns", {}).get("mean", 0) / 1000
    report_ios(label, json.load(open(b)), json.load(open(a)), s["total_ios"], s["iops"], lat, threads)


def report_ios(label, b, a, ios, iops, lat, threads):
    ios = ios or 1
    secs = a["t"] - b["t"]
    by_kind = collections.Counter()
    by_thread = collections.Counter()
    for key, (comm, name, t1) in a["tasks"].items():
        t0 = b["tasks"].get(key, [None, None, 0])[2]  # threads born during the run count from 0
        d = (t1 - t0) / HZ
        by_kind[kind(comm)] += d
        by_thread[(kind(comm), thread_kind(name))] += d
    busy = lambda st: sum(st) - st[3] - st[4]
    box = (busy(a["stat"]) - busy(b["stat"])) / HZ
    us = lambda sec: sec * 1e6 / ios
    own = sum(by_kind.values())
    parts = "  ".join(f"{k} {us(v):.1f}" for k, v in by_kind.most_common())
    print(f"{label}: {iops:.0f} IOPS, mean {lat:.0f} us | CPU-us/IO box {us(box):.1f} "
          f"(owfs {us(own):.1f}: {parts}; rest {us(box - own):.1f}) | box cores {box / secs:.1f}")
    if threads:
        for (k, t), v in sorted(by_thread.items(), key=lambda kv: -kv[1]):
            if us(v) >= 0.2:
                print(f"      {k:6} {t:24} {us(v):6.1f} us/IO  {v / secs:5.2f} cores")


if __name__ == "__main__":
    if sys.argv[1] == "snap":
        snap(sys.argv[2], sys.argv[3:])
    else:
        report(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], "--threads" in sys.argv)
