#!/usr/bin/env python3
"""bench-poll.sh FRONT=direct: N polldrive processes (one per volume, no
ublk) driven in lockstep; CPU accounting as cpu-snap.py.

  poll-direct.py <polldrive> <meta-url> <n> <size-bytes> <runtime-s> "<qds>" "<jobs>" <label> <pids-of-servers...>

Env: UBLK_CPUS ('/'-separated cpulists, one per client process, cycling),
THREADS=1 per-thread breakdown. Everything else is inherited (OWFS_*).
"""
import importlib.util, json, os, subprocess, sys

here = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("cpusnap", os.path.join(here, "cpu-snap.py"))
cs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cs)

exe, meta, n, size, runtime, qds, jobs, label = sys.argv[1:9]
servers = sys.argv[9:]
n, size, runtime = int(n), int(size), float(runtime)
cpus = [c for c in os.environ.get("UBLK_CPUS", "").split("/")] if os.environ.get("UBLK_CPUS") else []
threads = bool(os.environ.get("THREADS"))
work = os.environ.get("W", "/tmp")

procs = []
for i in range(n):
    env = dict(os.environ, OWFS_RDMA="on")
    env["OWFS_CPUS"] = cpus[i % len(cpus)] if cpus else ""
    p = subprocess.Popen([exe, meta, f"poll{i + 1}"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=open(f"{work}/polldrive{i + 1}.log", "w"), text=True, bufsize=1, env=env)
    procs.append(p)


def ask_all(cmd):
    for p in procs:
        p.stdin.write(cmd + "\n")
        p.stdin.flush()
    out = []
    for i, p in enumerate(procs):
        line = p.stdout.readline().strip()
        if not line or line.startswith("error"):
            raise SystemExit(f"polldrive{i + 1}: {cmd!r} -> {line!r} (see {work}/polldrive{i + 1}.log)")
        out.append(line)
    return out


rc = 0
try:
    for i, p in enumerate(procs):
        if p.stdout.readline().strip() != "ready":
            raise SystemExit(f"polldrive{i + 1} did not start (see {work}/polldrive{i + 1}.log)")
    ask_all(f"fill {size}")
    pids = servers + [str(p.pid) for p in procs]
    for qd in qds.split():
        for job in jobs.split():
            rw = "write" if "write" in job else "read"
            cs.snap(f"{work}/before.json", pids)
            res = [json.loads(x) for x in ask_all(f"run {rw} {qd} {runtime} {size}")]
            cs.snap(f"{work}/after.json", pids)
            ops = sum(r["ops"] for r in res)
            secs = max(r["secs"] for r in res)
            lat = sum(r["lat_mean_us"] * r["ops"] for r in res) / max(ops, 1)
            b, a = json.load(open(f"{work}/before.json")), json.load(open(f"{work}/after.json"))
            cs.report_ios(f"{label} {job} 4k qd{qd}", b, a, ops, ops / secs, lat, threads)
            sys.stdout.flush()
except SystemExit as e:
    print(e)
    rc = 1
finally:
    for p in procs:
        try:
            p.stdin.write("quit\n")
            p.stdin.close()
        except OSError:
            pass
    for p in procs:
        try:
            p.wait(timeout=120)
        except subprocess.TimeoutExpired:
            p.terminate()
sys.exit(rc)
