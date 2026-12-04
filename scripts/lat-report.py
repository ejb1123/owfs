#!/usr/bin/env python3
"""Per-stage latency breakdown from owfs_core::lat snapshots.

  lat-report.py snap DIR              all live processes' snapshots in DIR as one JSON
  lat-report.py diff BEFORE AFTER [IOS]
                                      what happened in between, per process type:
                                      count, mean, p50/p99/p99.9 per stage, and (with
                                      IOS = requests the benchmark completed) the
                                      stage's microseconds per request, which add up
                                      along one request's path.
"""
import json, os, sys

SUB = 8


def bucket_low(i):
    if i < SUB:
        return i
    e, m = (i - SUB) // SUB + 3, (i - SUB) % SUB
    return (SUB + m) << (e - 3)


def snap(d):
    out = []
    for f in sorted(os.listdir(d)) if os.path.isdir(d) else []:
        if not f.endswith(".json"):
            continue
        try:
            j = json.load(open(os.path.join(d, f)))
        except (OSError, ValueError):
            continue
        if os.path.exists(f"/proc/{j['pid']}"):
            out.append(j)
    json.dump(out, sys.stdout)


def kind(comm):
    if comm.startswith("owfs-chunkserv"):
        return "chunk servers"
    if comm.startswith("owfs-ublk"):
        return "ublk client"
    return comm


def merged(procs, before):
    """{kind: {stage: [n, sum, {bucket: count}]}}, as deltas against `before`."""
    prev = {(p["pid"], s): v for p in before for s, v in p["stages"].items()}
    out = {}
    for p in procs:
        k = out.setdefault(kind(p["comm"]), {})
        for s, v in p["stages"].items():
            b = prev.get((p["pid"], s), {"n": 0, "sum": 0, "b": []})
            bb = dict((i, n) for i, n in b["b"])
            n, tot = v["n"] - b["n"], v["sum"] - b["sum"]
            if n <= 0:
                continue
            acc = k.setdefault(s, [0, 0, {}])
            acc[0] += n
            acc[1] += tot
            for i, c in v["b"]:
                c -= bb.get(i, 0)
                if c > 0:
                    acc[2][i] = acc[2].get(i, 0) + c
    return out


def q(buckets, frac):
    total = sum(buckets.values())
    want, seen = max(1, -(-total * frac // 1)), 0
    for i in sorted(buckets):
        seen += buckets[i]
        if seen >= want:
            return bucket_low(i) / 1000
    return 0


def diff(a, b, ios):
    data = merged(json.load(open(b)), json.load(open(a)))
    for k in sorted(data, key=lambda k: (k != "ublk client", k)):
        print(f"[{k}]  stage                 count  mean us    p50    p99  p99.9" + ("   us/req" if ios else ""))
        for s, (n, tot, bk) in data[k].items():
            line = f"  {s:<26} {n:>9} {tot / n / 1000:8.1f} {q(bk, .5):6.1f} {q(bk, .99):6.1f} {q(bk, .999):6.1f}"
            if ios:
                line += f" {tot / ios / 1000:9.1f}"
            print(line)


if __name__ == "__main__":
    if sys.argv[1] == "snap":
        snap(sys.argv[2])
    elif sys.argv[1] == "diff":
        diff(sys.argv[2], sys.argv[3], int(sys.argv[4]) if len(sys.argv) > 4 else 0)
    else:
        sys.exit(__doc__)
