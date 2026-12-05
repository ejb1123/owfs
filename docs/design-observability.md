# Observability: metrics, events, alerts, web UI

Status: design (2026-12-03), owner: observe. Covers gap item 5 "Metrics
(Prometheus), alerts, an event log, and a web UI".

## Goals

- Every daemon serves Prometheus text on `GET /metrics`.
- Per-I/O cost is a couple of uncontended relaxed atomic adds: no locks, no
  allocation, no string formatting on the hot path.
- One tiny shared crate, `owfs-metrics` (std only, no dependencies), that any
  crate can use, including `owfs-blockio` and `owfs-wire`.
- A durable cluster event log in metadata, readable with `owfsctl events`.
- Prometheus alert rules shipped in `packaging/prometheus/`.
- A small web UI served by `owfs-manager`.

## The `owfs-metrics` crate

```rust
use owfs_metrics::{Counter, Gauge, Histogram, Registry};

// 1. Process-wide metrics: a static, registered once.
static READS: Counter = Counter::new();
static READ_LAT: Histogram = Histogram::latency();     // nanoseconds in, seconds out

owfs_metrics::global().counter("owfs_wire_reads_total", "Shard reads served", &[], &READS);
owfs_metrics::global().histogram("owfs_wire_read_seconds", "Shard read latency", &[], &READ_LAT);

// Hot path:
READS.inc();
let t = owfs_metrics::Timer::start();
...
READ_LAT.observe_since(t);          // or READ_LAT.observe(nanos)

// 2. Per-instance metrics (several chunk servers in one test process):
let reg = Registry::new();
let m = Arc::new(MyMetrics::default());           // struct of Counters/Histograms
let m2 = m.clone();
reg.collect(move |out| out.counter("owfs_chunk_ops_total", "...", &[("op", "get")], m2.gets.get())).forever();

// Keyed by a label value created on first use (route, volume, op kind):
let by_vol: Family<String, VolStats> = Family::new();   // read-locked lookup; keep the Arc on hot paths

// 3. Values computed at scrape time (queue depth, cache size, Raft state):
let guard = reg.collect(move |out| {
    out.gauge("owfs_cache_dirty_bytes", "Dirty bytes in the stripe cache", &[("volume", &name)], cache.dirty() as f64);
});
// dropping `guard` unregisters the collector (a volume closed).

// 4. Serving:
let text = owfs_metrics::render(&[owfs_metrics::global(), &reg]);   // Prometheus 0.0.4 text
let _srv = owfs_metrics::serve("0.0.0.0:9500", vec![reg], token)?;   // tiny std HTTP server (no axum)
let _f = owfs_metrics::textfile("/var/lib/node_exporter/textfile/x.prom", vec![], every)?;  // node_exporter textfile
```

Types (all `const fn new`, so they can be `static`):

| type | cost of an update | notes |
|---|---|---|
| `Counter` | 1 relaxed `fetch_add` on a per-thread shard | 16 cache-line-padded shards; summed at scrape |
| `UpDown` | 1 relaxed `fetch_add` on a per-thread shard | sharded, can go down: per-I/O in-flight counts; exposed as a gauge |
| `Gauge` | 1 relaxed store / `fetch_add` | single `AtomicI64` (values set rarely or by one owner, never per I/O) |
| `Histogram` | 2 relaxed `fetch_add` (bucket, sum) on a per-thread shard | log2 buckets; count = sum of buckets |

Sharding: each thread gets a shard index once (thread-local, round robin),
so two cores incrementing the same counter don't bounce one cache line.
Measured cost per I/O: docs/benchmarks.md, "Metrics overhead".

Histograms: bucket `i` counts values in `[2^(i-1), 2^i)`. `Histogram::latency()`
takes nanoseconds and exposes seconds, buckets from 1 µs to ~68 s.
`Histogram::bytes()` takes bytes, buckets 512 B to 64 MiB. `Histogram::with(lo_shift,
hi_shift, div)` for anything else. Exposed `le` bounds are `2^i / div`.

Registry semantics: series with the same name are grouped under one
`# HELP`/`# TYPE`; label values are escaped; the same (name, labels) pair
registered twice is summed for counters/histograms (useful with several
instances) and last-wins for gauges. `global()` holds process-wide library
metrics (wire, RDMA, blockio, process); each server keeps its own `Registry`
for per-instance series and its `/metrics` renders both.

`owfs_metrics::process` adds the standard `process_*` series (CPU seconds,
resident memory, open fds, start time, threads) from `/proc/self` on Linux,
and `owfs_build_info{version,build}`. `serve()`/every daemon includes them.

## Naming conventions (for everyone instrumenting)

- Prefix `owfs_`, then the component: `owfs_chunk_`, `owfs_meta_`,
  `owfs_raft_`, `owfs_client_`, `owfs_volume_`, `owfs_wire_`, `owfs_rdma_`,
  `owfs_manager_`, `owfs_blockio_`.
- Base units: seconds (`_seconds`), bytes (`_bytes`). Counters end in `_total`.
- Labels: `op` (read/write/get/put/delete/get_range/flush...), `volume`
  (volume name), `node` (node id), `transport` (tcp/rdma), `result`
  (ok/error class). Never put unbounded values (inode, stripe, chunk id) in
  labels.
- Latency: one histogram per op, labelled by `op`, rather than one per name.

## Endpoints

| daemon | where | how |
|---|---|---|
| owfs-meta | `GET /metrics` on its HTTP port | axum route |
| owfs-chunkserver | `GET /metrics` on its port | axum route |
| owfs-manager | `GET /metrics` on `--http` (default `:7300`), with the web UI | axum |
| owfs-nbd | `--metrics-addr ip:port` or `$OWFS_METRICS_ADDR` (off by default) | `owfs_metrics::serve` |
| owfs-ublk (one process per device) | `$OWFS_METRICS_ADDR`, or `$OWFS_METRICS_TEXTFILE_DIR` (node_exporter textfile `owfs-ublk-<export>.prom`) | `owfs_volume::metrics::export_from_env` |

`/metrics` follows the cluster token like every other route: give Prometheus
`authorization: { credentials_file: /etc/owfs/token }`. Set
`OWFS_METRICS_OPEN=1` to exempt `/metrics` (read-only, no data) from the token.

## Metrics provided (first round)

- chunk server: ops and bytes by op and transport, op latency histograms,
  errors by status, store used/total bytes, chunk count, io queue depth.
- wire/RDMA: the existing `owfs_wire::rdma::STATS` exported as `owfs_rdma_*`.
- meta: Raft role, term, commit/applied/last index, leader, commit latency
  histogram (propose to apply), ops proposed by kind, HTTP request latency,
  feature level, node count by state, volume count, lease count.
- manager: node states, stripes repaired/stuck, segment epochs repaired,
  rebalance moves, scrub results, pass durations, rebuild progress
  (`owfs_manager_rebuild_remaining_shards`), last pass time.
- nbd/ublk: requests, bytes and latency by op, in-flight requests, cache hit
  and miss counts, dirty bytes, WAL appends and latency.

## Event log

A cluster-wide, durable, bounded log of what happened, in the replicated
metadata state.

```rust
pub struct Event {
    pub seq: u64,            // assigned at apply time, increasing
    pub time: i64,           // unix seconds, set by the proposer
    pub severity: Severity,  // info | warning | critical
    pub kind: String,        // "node_down", "drive_failed", "rebuild_start", ...
    pub source: String,      // "manager", "meta-1", "owfs-ublk@host", ...
    pub node: Option<u32>,   // subject node, if any
    pub message: String,
}
```

- New op `Op::Event { time, severity, kind, source, node, message }`, gated
  by `LEVEL_EVENTS` (placeholder, see LEVELS.md). Apply appends with the
  next `seq` and drops the oldest past `EVENT_CAP` (10 000) entries.
- `FsSnapshot` gains `events` and `event_seq` (`#[serde(default)]`, so older
  snapshots load as an empty log).
- Routes: `POST /events` (append; 409-style `ELEVEL` error below the level)
  and `GET /events?since=SEQ&limit=N`.
- `MetaClient::post_event` / `events`; `owfsctl events [--since N] [--follow]`.
- Emitters: the manager (node up/down/out, rebuild start/finish, stuck
  repairs, scrub found corrupt/missing, rebalance), metadata (leader
  elected, feature level raised, lease taken over from an expired holder),
  and anything else via `POST /events` (fsck, drive add/remove, chaos).
  Emitting is best-effort: failures are logged, never block the caller.
- Well-known kinds are constants in `owfs_meta::events::kind`.

## Alerts

`packaging/prometheus/owfs-alerts.yml` and `docs/monitoring.md`: node down,
node out, metadata without leader / Raft disagreements, commit latency high,
degraded stripes waiting for repair, repair stuck, capacity > 80/90 %,
chunk errors / corruption, scrub found corruption, manager not running,
scrape target down, RDMA fallbacks to TCP.

## Web UI

Served by `owfs-manager` on `--http` (default `127.0.0.1:7300`): one
embedded HTML/JS page (no build step, no CDN), polling JSON routes on the
manager (`/api/overview`, `/api/nodes`, `/api/volumes`, `/api/events`) that
the manager fills from metadata and chunk servers. Shows cluster health,
nodes (state, domain, capacity), volumes, capacity, throughput (from the
chunk servers' counters, rate over the last poll) and recent events.
Read-only. The UI page asks for the cluster token once (kept in session
storage) if the manager requires it.

## Overhead

Measured with `cargo bench`-style microbenchmarks in `owfs-metrics` (8 and
32 threads hammering one counter/histogram) and with `volbench` before and
after instrumentation; numbers in `docs/benchmarks.md`.
