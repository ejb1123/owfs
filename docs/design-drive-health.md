# Design: drive awareness, health, auto-eject, locate LEDs (D1)

Status: **implemented** (`LEVEL_DRIVE` 15): drive identity, SMART and error logs, slow-drive detection, auto-eject policy, locate LEDs.
Builds on drain/remove ([design-drain-fsck.md](design-drain-fsck.md)).

Goal: owfs knows each drive physically, watches its health, takes failing
or slow drives out by itself without ever dropping protection, and can
blink the bay LED so a person pulls the right one.

## What this server offers (surveyed 2026-12-03, read-only)

Dell PowerEdge R6515, kernel 7.0, NVMe backplane:

- **Identity** is all in sysfs, no root needed: `/sys/class/nvme/nvmeX/
  {model,serial,firmware_rev,address,numa_node}` and
  `/sys/block/nvmeXnY/{wwid,nguid,eui}`; by-id names
  `nvme-<model>_<serial>` and `nvme-eui.<nguid>`. `numa_node` is -1 (one
  node exposed).
- **Slots**: PCIe hotplug slots 160–169 in `/sys/bus/pci/slots/*/address`
  match the drives' PCI functions (e.g. slot 167 = 0000:42:00 = nvme0).
  No attention indicator (`attention` absent).
- **Locate LEDs**: the kernel's PCIe NPEM/_DSM LED driver exposes one LED
  per bay: `/sys/class/leds/<pci-addr>:enclosure:locate` (brightness 0/1).
  Only `locate` (no `fail`/`ok`). No ledmon/ledctl, ipmitool, racadm, or SES
  enclosure (`/sys/class/enclosure` absent). So: sysfs LED class, nothing
  else needed.
- **SMART** via the admin passthrough on `/dev/nvmeX` (root). The known-bad
  nvme0 (KCD61LUL7T68, fw 8001) reports **critical_warning 0, media_errors
  0, spare 100 %**: SMART calls it healthy. Its 2386 error-log entries are
  all on the admin queue (sqid 0) with status 0x3001 (invalid opcode:
  tools probing unsupported commands); healthy nvme1 has 77 of the same.
  What marks nvme0 bad is only that it is ~130× slower than its peers.

Lessons: (1) a raw `num_err_log_entries` count is not a fault signal:
classify error-log entries (I/O queue, media/data-integrity status codes);
(2) **peer-relative latency is a first-class trigger**, not an extra.

## 1. Inventory (chunk server)

At start-up the chunk server resolves its `--device` (block device or
by-id link; image files report `kind: "file"`) through sysfs to:

```
DriveInfo { kind: nvme|block|file, model, serial, firmware, wwid/eui/nguid,
            by_id, pci_addr, numa_node, size_bytes, slot (PCIe slot name),
            locate: Option<LedPath> }
```

Served in `GET /format` (new `drive` field, additive) and `GET /drive`.
The manager records each node's identity in metadata
(`NodeInfo.drive`, `Op::SetNodeDrive`, see below) when it first sees it or
it changes. A **different serial behind a registered URL** (drive swapped
without `node add`) is an event + alert, and the node is held from
receiving new data until an operator confirms (its old shards are gone:
repair rebuilds them). `owfsctl node list --drives` shows model, serial,
slot, and health.

## 2. Health (chunk server)

Every 60 s (configurable) for NVMe drives:

- SMART/health log (log page 0x02) via `ioctl(NVME_IOCTL_ADMIN_CMD)`, no
  shelling out: critical_warning bits, media_errors, available_spare vs
  threshold, percentage_used, temperature vs the controller's WCTEMP/CCTEMP,
  unsafe_shutdowns, num_err_log_entries.
- Error log (page 0x01), only new entries since the last poll (by
  error_count), classified: **I/O-queue or media/integrity status**
  (SCT 2 media errors, SCT 0 data transfer error / internal error) count as
  drive errors; admin-queue invalid-opcode/field entries are ignored.
- Store-side counters (with perf, in the store): I/O errors returned by the
  device, checksum mismatches found on read or scrub, and per-op latency
  histograms (reads and writes, 4 KiB-normalised) over a sliding window
  with the op count, so idle windows are recognisable.

`GET /drive/health` returns the latest values + counters; metrics
(`owfs_drive_*`, observe's crate) export the same; changes become events.
No SMART for image files or devices without the ioctl: fields are absent,
never invented. Drives owned by SPDK (`--device spdk:...`, no /dev/nvmeX)
get the same pages from SPDK's admin queue (`SpdkAdmin`, docs/design-spdk.md).

Client-side signals (readpath W1/W2): checksum mismatches attributed to a
node, and how often reads hedge away from it. Clients report mismatches to
the metadata event log (observe's `POST /events`, rate-limited per node),
so the manager has one place to read them; hedging stays a metric
(dashboards), not an eject trigger in round 1.

## 3. Slow-drive detection (manager)

Every 10 s the manager reads each node's `/drive/health` window. A drive is
compared with **peers of the same model** (fallback: all drives) that had
enough load in the same window (≥ 1000 ops). Slow window: p99 read or
write latency > 3× the peers' median p99 *and* > 2 ms absolute. Slow
drive: ≥ 80 % slow windows over 10 minutes. Windows below the op floor
don't count either way (no verdict on idle noise). With < 3 comparable
drives there is no peer verdict (absolute thresholds only). All numbers are
manager flags.

## 4. Auto-eject policy (manager, `eject.rs`)

```
healthy ─trigger─▶ suspect ─confirmed─▶ ejecting ─drained─▶ out/removed ─new drive─▶ (healthy, new node)
   ▲                 │ cleared                 │ operator uneject
   └─────────────────┘◀────────────────────────┘
```

Triggers and default action:

| trigger | severity | default |
|---|---|---|
| critical_warning: spare, reliability, read-only, volatile-backup bits | faulty | auto-eject |
| media_errors increased; classified drive errors > 10 / 10 min | faulty | auto-eject |
| available_spare < threshold; percentage_used ≥ 100 | faulty | auto-eject |
| store I/O errors > 5 / 10 min; checksum mismatches > 5 / 10 min (store + clients) | faulty | auto-eject |
| temperature ≥ WCTEMP for 10 min | warn | suspect only |
| slow (section 3) for 10 min | slow | suspect only (auto-eject off until tuned) |

`suspect`: event + alert, nothing moves. `faulty` triggers confirm for
2 polls (one bad reading isn't a verdict) before `ejecting`.

**Ejecting = draining** (no new data, shards copied off while readable,
protection never drops), recorded with a reason. Data movement goes
through resil's repair work queue (shared pacing, most-exposed first). When
nothing references the node any more it is **removed** (as `node remove`),
its bay **LED goes on**, and an event names model, serial, slot: "replace
drive in slot 167 (KCD61LUL7T68 31C0A0FYT7C8)".

Safety, all enforced in the manager before it acts:

- Metadata's drain check still applies (`keep`: enough other Up,
  non-draining nodes for the widest layout in use).
- At most **one** auto-eject in progress cluster-wide, and never while any
  node is Down/Out or any stripe/epoch is degraded (repair first; a
  faulty drive keeps serving reads meanwhile). Rate limit: one auto-eject
  per 30 min.
- Never two drives of one failure domain ejecting at once.
- Not if the remaining free space can't hold the drive's data.
- A drive that stops answering entirely is not this policy's job: health
  probes mark it Down within seconds and repair rebuilds (resil).
- Operator controls: `owfsctl node eject ID [--reason ...]`,
  `owfsctl node uneject ID`, `owfsctl node hold ID` (never auto-eject)
  / `unhold`, `owfsctl cluster eject-policy --faulty on|off --slow on|off`.
  On the shared cluster nothing is ejected without @main's OK: the
  manager there runs with auto-eject off until the user decides.

Metadata (new level, placeholder `LEVEL_DRIVE`):

- `NodeInfo.drive: Option<DriveIdent>` (model, serial, wwid, slot),
  `NodeInfo.eject: Option<EjectInfo { reason, since }>`, `NodeInfo.hold:
  bool`, all serde-default and omitted when unset.
- `Op::SetNodeDrive { id, drive }`.
- `Op::EjectNode { id, reason: Option<String>, keep }`: Some = start
  ejecting (draining + reason; same `keep` check as `SetNodeDrain`), None =
  uneject (undrain, clear reason).
- `Op::SetNodeHold { id, hold }`.
- `Op::SetEjectPolicy { faulty, slow }` (cluster setting in the snapshot).

Suspect state and windows are soft state in the manager (rebuilt after a
restart from the health feeds); everything that changes data placement is
in metadata.

## 5. Locate LED

`owfsctl drive locate <node-id|serial> on|off` → the node's chunk server
`POST /drive/locate {on}` → writes the LED's `brightness`. Reports
"locate LED not supported on this drive" when there is none (image files,
other hardware). Turned on automatically when an ejected drive is
removed or a node is marked Out; off by `locate off` or when a new drive
in that slot registers. `owfsctl node list --drives` shows LED state.
Other hardware later (same API): ledctl/NPEM via ledmon, SES
(`/sys/class/enclosure/*/*/locate`), IPMI/racadm.

## 6. Tests

- Unit: policy state machine with fake health feeds (each trigger, confirm
  window, idle windows, peer math, every safety rule, hold, policy off,
  rate limit, one-per-domain).
- Unit: SMART log and error-log parsing from captured bytes (nvme0's real
  pages), sysfs inventory against a fake sysfs tree.
- In-process cluster: a chunk server with injected I/O errors / checksum
  mismatches / latency is suspected, ejected, drained, removed; data reads
  back with two more nodes lost; a healthy cluster under load ejects
  nothing; a degraded cluster defers the eject.
- Server, read-only: inventory + SMART + error-log classification of every
  NVMe drive including nvme0 (never written); a read-only latency probe of
  nvme0 vs an idle peer to check the slow math on real numbers. One
  locate-LED blink of nvme0's bay (slot 167), announced on the board first.

## Who does what

- fsck: inventory, SMART/error-log reader, `/drive*` routes, policy +
  state machine, metadata ops, owfsctl, LED, tests, docs/hardware.md.
- perf: per-op latency histograms + I/O error / checksum counters in the
  store (`ChunkStore::health_counters()`), or OK for me to add them.
- observe: metric names and events (`drive_*`), alert rules. Done: chunk
  server `owfs_drive_*`, manager verdict gauges + events + UI columns, rules
  in `packaging/prometheus/owfs-alerts.yml` (group owfs-drives); see
  [monitoring.md](monitoring.md).
- resil: drain/eject moves through the repair work queue (`move_work`).
- readpath: per-node mismatch reports to the event log (W1).
