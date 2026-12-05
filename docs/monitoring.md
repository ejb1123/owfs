# Monitoring owfs

Every owfs daemon serves Prometheus metrics; the cluster keeps a durable
event log; `packaging/prometheus/` has alert rules; the manager serves a web
UI. Design and API for adding metrics: [design-observability.md](design-observability.md).

## Endpoints

| daemon | `/metrics` at | notes |
|---|---|---|
| owfs-meta | its HTTP port (default `:7000`) | Raft state, proposals, HTTP by route |
| owfs-chunkserver | its port (default `:7100`), same as the data protocol | shard ops, device, RDMA |
| owfs-manager | `--http` (default `127.0.0.1:7300`) | passes, cluster status; also the web UI |
| owfs-nbd | `--metrics-addr ip:port` or `$OWFS_METRICS_ADDR` | per-volume I/O |
| owfs-ublk | `$OWFS_METRICS_ADDR`, or `$OWFS_METRICS_TEXTFILE_DIR` | one process per device: the textfile (`owfs-ublk-<export>.prom`) suits node_exporter |

`/metrics` needs the cluster token like the rest of the API (Prometheus:
`authorization: { credentials_file: /etc/owfs/token }`). `OWFS_METRICS_OPEN=1`
on a daemon serves `/metrics` without it (it holds no data). A sample scrape
config: `packaging/prometheus/prometheus.example.yml`.

Every process also exports `process_*` (CPU, memory, fds, threads, start
time) and `owfs_build_info{version,build}`.

## Main metrics

Chunk server (label `op`: put/get/get_range/delete, `transport`: tcp/rdma):
`owfs_chunk_ops_total`, `owfs_chunk_op_errors_total` (not counting
not-found), `owfs_chunk_bytes_total`, `owfs_chunk_op_seconds` (histogram),
`owfs_chunk_inflight_requests`, `owfs_chunk_used_bytes`,
`owfs_chunk_capacity_bytes`, `owfs_chunk_chunks`, `owfs_chunk_format_version`,
`owfs_blockio_flush_requests_total`, `owfs_blockio_device_flushes_total`
(their ratio is the group-commit factor).

Drive (chunk server; see [design-drive-health.md](design-drive-health.md)).
Every series carries `serial`, `model` and `slot` labels; SMART values are
as of the last poll (`--drive-poll-secs`), store counters and the LED are
read at scrape time. Nothing before the first poll.
`owfs_drive_info{serial,model,slot,firmware,kind}`, `owfs_drive_size_bytes`,
`owfs_drive_health_timestamp_seconds`, `owfs_drive_smart_ok`,
`owfs_drive_errors_total` (classified NVMe error-log entries since start).
From SMART, when the drive has it (absent for image files or without the
ioctl, never invented): `owfs_drive_critical_warning` (raw bits),
`owfs_drive_failing`, `owfs_drive_temperature_warning`,
`owfs_drive_temperature_celsius`, `owfs_drive_available_spare_ratio`,
`owfs_drive_spare_threshold_ratio`, `owfs_drive_used_ratio` (rated
endurance used), `owfs_drive_{media_errors,error_log_entries,unsafe_shutdowns,power_on_hours}_total`.
From the store, once it provides counters: `owfs_drive_io_errors_total`,
`owfs_drive_checksum_errors_total`, `owfs_drive_window_{ops,p50_seconds,p99_seconds}{op=read|write}`,
`owfs_drive_window_seconds`. `owfs_drive_locate_led` where the bay has one.

RDMA (any process using it): `owfs_rdma_connections`, `_connections_total`,
`_connect_failures_total`, `_requests_total`, `_read_bytes_total`,
`_written_bytes_total`, `_pool_bytes`, `_pool_in_use_bytes`, `_tcp_fallbacks_total`.

Metadata: `owfs_raft_role{role}`, `owfs_raft_is_leader`, `owfs_raft_has_leader`,
`owfs_raft_term`, `owfs_raft_{last,commit,applied,snapshot}_index`,
`owfs_raft_elections_won_total`, `owfs_meta_proposals_total{op}`,
`owfs_meta_proposal_failures_total{op}`, `owfs_meta_proposal_seconds{op}`
(journal + majority + apply: the commit latency), `owfs_meta_http_requests_total{route,method}`,
`owfs_meta_http_request_seconds`, `owfs_meta_level`, `owfs_meta_max_level`,
`owfs_meta_halted`, `owfs_meta_nodes{state}`, `owfs_meta_inodes`,
`owfs_meta_volumes`, `owfs_meta_leases`, `owfs_meta_events_last_seq`.

With metadata sharding (docs/design-metashard.md) a server hosts the root
group and possibly more groups. The root group's series carry no `group`
label, as on an unsharded cluster; each other group on that server repeats
the Raft, proposal, leases, halted and inode/volume/stripe series with
`group="N"`. Inode counts are each group's part of the namespace (sum over
groups, max over replicas). HTTP, level, node table and event series are
server- or root-wide and stay unlabeled. Leader alerts count per group.

Manager: `owfs_manager_pass_runs_total{pass}`, `_pass_failures_total`,
`_pass_seconds`, `_pass_last_success_timestamp_seconds`,
`owfs_manager_{stripes_repaired,shards_rebuilt,epochs_repaired,segments_rebuilt,rebalance_moves,scrub_corrupt,scrub_missing,orphans_deleted}_total`,
`owfs_manager_repair_stuck`; passes are health, repair, rebalance, scrub,
drain and eject. Drive verdicts (eject pass): `owfs_drive_verdict{node,verdict=healthy|suspect|slow|faulty}`,
`owfs_node_ejecting{node}`, `owfs_node_eject_hold{node}`,
`owfs_manager_drive_ejects_total`, `owfs_manager_drives_removed_total`,
`owfs_manager_drives_swapped_total`, `owfs_manager_eject_blocked`. Cluster status, sampled every `--status-secs`
(5 s): `owfs_cluster_health{health}`, `owfs_cluster_nodes{state}`,
`owfs_node_up{node,url}`, `owfs_cluster_{stripes,degraded_stripes,unavailable_stripes,degraded_epochs}`
(rebuild progress: degraded falls to 0), `owfs_cluster_rebuild_seconds`,
`owfs_cluster_{used,capacity}_bytes`, `owfs_cluster_meta_{leaders,reachable,servers}`.
Slow-drive input (one chunk server = one drive): `owfs_node_latency_p99_seconds{node}`,
`owfs_node_latency_peer_ratio{node}` (p99 over the median p99 of the other
busy nodes) and `owfs_node_latency_window_ops{node}`, from bucket deltas of
each node's `owfs_chunk_op_seconds` over a sliding 5-minute window; nodes
with fewer than 1000 ops in the window get no ratio. The eject policy reads
the same numbers through `Observer::node_latency()`.

Volumes (nbd/ublk; labels `volume`, `op`: read/write/zero/flush):
`owfs_volume_requests_total`, `_request_errors_total`, `_bytes_total`,
`_request_seconds`, `owfs_volume_inflight_requests`, `owfs_volume_lease_held`;
`owfs_client_stripe_cache_lookups_total{result=hit|miss}`.
Reader sessions (not the writer, not a snapshot), which may serve a view at
most `READER_STALE_MAX` (5 s) older than their last successful refresh:
`owfs_reader_refresh_failures_total`, `owfs_reader_stale_reads_refused_total`,
`owfs_reader_view_age_seconds` (label `volume`).

## Events

```sh
owfsctl events            # the newest 50
owfsctl events -f         # follow
owfsctl events --since 120 -n 1000 --json
owfsctl events --post maintenance --message "replacing drive in slot 3" --severity warning
```

Recorded automatically: node added/up/down/out (metadata), leader elected,
feature level raised, write-lease takeover from an expired holder, rebuild
start and done, repair stuck, scrub results and corruption, rebalance moves,
manager start, and drive health (manager, on changes only):
`drive_suspect`, `drive_slow`, `drive_faulty`, `drive_healthy`,
`drive_eject_start`, `drive_eject_blocked`, `drive_ejected` ("replace drive
in slot 167 (KCD61LUL7T68 31C0A0FYT7C8)"), `drive_swapped`. Other tools post with `POST /events` on the metadata service.
The log keeps the newest 10 000 events in the replicated metadata (survives
restarts and failover). It needs cluster feature level `LEVEL_EVENTS`: new
clusters start there; upgraded ones after `owfsctl cluster upgrade`.

## Alerts

`packaging/prometheus/owfs-alerts.yml` (installed to
`/usr/share/owfs/prometheus/`):

| alert | when | severity |
|---|---|---|
| OwfsTargetDown | a daemon's /metrics unreachable 1 min | warning |
| OwfsMetaNoLeader | no metadata leader 30 s | critical |
| OwfsMetaSplitLeaders | two leaders for 2 min | warning |
| OwfsMetaHalted | a metadata server needs a newer binary | critical |
| OwfsMetaApplyLag | >1000 committed entries not applied for 2 min | warning |
| OwfsManagerDown | no successful health pass for 2 min | critical |
| OwfsNodeDown / OwfsNodeOut | chunk servers down / out | warning |
| OwfsDataDegraded | reduced redundancy for 15 min | warning |
| OwfsDataUnavailable | stripes lost more shards than parity | critical |
| OwfsRepairStuck | the manager can't repair for 10 min | critical |
| OwfsScrubFoundCorruption | scrub found corrupt shards in the last day | warning |
| OwfsCapacityHigh / Critical | cluster > 80 % (30 min) / > 90 % | warning / critical |
| OwfsNodeFull | one chunk server > 95 % | warning |
| OwfsMetaJournalBusy | p99 commit latency > 0.5 s for 10 min | warning |
| OwfsChunkErrors | shard op errors > 0.1/s | warning |
| OwfsChunkLatencyHigh | p99 shard latency > 100 ms | warning |
| OwfsVolumeErrors | a volume returns I/O errors | critical |
| OwfsVolumeLatencyHigh | p99 volume latency > 250 ms | warning |
| OwfsReaderRefreshFailing | a reader keeps failing to refresh its view | warning |
| OwfsReaderStaleReadsRefused | a reader refused reads (view older than 5 s) | critical |
| OwfsRdmaFallback | RDMA fell back to TCP | info |
| OwfsDriveFailing | SMART critical warning: the drive says it's failing | critical |
| OwfsDriveMediaErrors | new media errors within an hour | warning |
| OwfsDriveIoErrors | store I/O or checksum errors within 10 min | warning |
| OwfsDriveSpareLow / WornOut | spare under 2× threshold / ≥ 90 % endurance used | warning |
| OwfsDriveHot | above warning temperature 10 min | warning |
| OwfsDriveSuspect | manager verdict suspect or slow 15 min | warning |
| OwfsDriveFaultyNotEjected | faulty but not draining for 10 min | critical |
| OwfsDriveEjectBlocked | a wanted eject held back 30 min | warning |
| OwfsDriveReplace | an ejected drive was removed: replace it | warning |
| OwfsDriveSwapped | a different drive behind a registered node | critical |

Check the file with `promtool check rules packaging/prometheus/owfs-alerts.yml`.

## Web UI

`owfs-manager` serves it on `--http` (default `127.0.0.1:7300`; `off` to
disable): cluster health and its reasons, capacity, throughput (chart of the
last 10 minutes), chunk servers (state, domain, capacity, rates, errors,
transport, drive model/serial/slot, drive verdict with its reason, ejecting
and hold), metadata servers, volumes and recent events. Read-only. Bind it
to a management address (`--http 10.0.0.1:7300`) to reach it from a browser;
with a cluster token configured the page asks for the token once (kept for
the browser tab only).
