# Worklog

## 2026-12-03

**Built (initial commit `d61f3cc`):** EC + placement, raw-device chunk store,
io_uring engine, metadata state machine + journal, client, FUSE, copy-on-write
stripes, cluster map, manager (repair/rebalance/scrub), NBD volumes, Proxmox
plugin, snapshots/clones, write leases, `.deb` packaging, token auth, Raft
metadata HA, binary data protocol, Raft log compaction, volume write-ahead log.

**Bugs found and fixed:**
- A new Raft leader could serve stale reads (~50% of failover runs). Reads now
  require an applied entry of the leader's own term. 20/20 runs pass after.
- Read lease counted vote responses as contact. Now only contact since the
  leader took over counts.
- Journal truncation could replay stale records. Added hash chaining + epoch.
- Two chunk servers could open the same device. Added an exclusive flock.
- `owfs-nbd` crashed when metadata wasn't up at boot. Retry loop + systemd
  `StartLimitIntervalSec=0`.
- Lease grace window slowed the first write on fresh clusters (43 vs 210 MiB/s).
- Manager `missing.retain` kept dead stripe versions.
- WAL: a partial append could leave stale records; scrub could delete live
  WAL chunks; dead WAL nodes were reused. All fixed with tests.
- Benchmarks were running on RAM (VM `/tmp` is tmpfs). Moved to `~/fake-nvme`.
- Journal format change (v3 → v4) broke an existing test cluster: no migration
  path existed. Started format versioning because of this.

**Docs:** `docs/` folder with roadmap, gap analysis, architecture, formats,
decisions, benchmarks, testing, hardware, research (commit `cbb14a4`).

**Format versioning (done):**
- `owfs-core::format`: version + compat/ro_compat/incompat masks, shared rules.
- Chunk store superblock: feature masks, `created_by`; unknown ro_compat
  serves reads only. `owfs-chunkserver --inspect`, `GET /format`.
- Journal superblock: version field (0 = legacy v4), masks, `created_by`.
- Metadata: cluster feature level in replicated state, `Op::SetLevel`,
  `owfsctl cluster level` / `cluster upgrade`; raised only when every server
  supports it.
- WAL records: `OWWL` header with version and flags; legacy records still read.
- `OWD1` handshake negotiates a protocol version range.
- Bug caught by the new test: a restarted old server passed the startup
  level check (its commit hint lagged) and would have applied the raise at
  runtime. It now halts at that entry: no applying, serving or leading.
