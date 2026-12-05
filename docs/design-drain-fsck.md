# Design: online drive add/remove, and offline fsck

Status: in progress (branch `fsck`). Gap list item: Operations, "adding and
removing drives online" and "an offline fsck".

## Part 1: adding and removing chunk servers online

### Adding

A chunk server owns one formatted device (`owfs-chunkserver --device D
--format` the first time). `owfsctl node add URL [--domain D] [--wait]`:

1. Probes `URL/format` (reachable, owfs device, on-disk version this build
   supports, wire protocol range overlaps ours) and `URL/inventory` (warns
   when the device already holds chunks: a device from another cluster
   should be reformatted). `--force` skips the probe.
2. Registers it (`AddNode`, unchanged), sets its domain.
3. The manager's rebalance pass (every 30 s) moves shards onto it, failure
   domains first. `--wait` prints progress (shards on the new node vs. its
   fair share) until rebalance settles.

### Draining

Draining moves every shard off a node *while it is still readable*, so
protection never drops (unlike `node out`, which rebuilds from parity and
runs degraded until the rebuild finishes).

New metadata state, level-gated (`LEVEL_DRAIN`, placeholder 5):

- `NodeInfo.draining: bool` (serde default false, omitted when false, so
  existing snapshots and journals encode exactly as before).
- `Op::SetNodeDrain { id, drain, keep }`: set or clear the flag. Setting it
  is refused with `EBUSY` unless at least `keep` other nodes are Up and not
  draining. The service fills `keep` with the widest layout in use (cluster
  default and every file's layout), so the check is deterministic and two
  concurrent drains can't both pass.
- `Op::RemoveNode { id }`: unregister. Refused (`EBUSY`) unless the node is
  draining or Out and nothing in metadata references it: no stripe version's
  placement, no segment epoch, no write-ahead-log replica set. Node ids are
  never reused: `FsSnapshot.node_floor` (serde default 0, omitted when 0)
  keeps the next id above every removed one.
- `Op::UpdateWalPlacement { ino, epoch, old, nodes }`: move a volume's WAL
  replicas (conditional on the epoch and the old node list, like
  `UpdateEpochPlacement`).

Who stops writing to it: every client builds placement candidates from the
cluster config; draining nodes are left out (`Client::candidates`), so new
stripes, new segment epochs and new WAL epochs never choose one. Clients
that predate the flag ignore it; the drain then simply doesn't finish until
they're upgraded (removal is still refused while anything references it).

Who moves the data: the manager's **drain pass** (every tick, after
repair). For each draining node that is Up, it reads the node's inventory
once and, for each chunk on it:

- **Stripe shard** referenced by metadata at that node: copy it to a target
  (same rules as repair: Up, not draining, not in the stripe, fewest of the
  stripe's shards in its failure domain), conditional `UpdatePlacement`,
  delete the source copy. A referenced shard that is not on the node (or
  fails its CRC) is handed to repair, which rebuilds it from parity onto a
  non-draining node.
- **Sealed segment-epoch shard**: copy every segment of that shard to a
  target, conditional `UpdateEpochPlacement`, delete the sources. Segments
  the source never had (degraded writes) stay missing on the target: no
  worse than before; repair handles them as usual.
- **The newest epoch of a segment volume, or a WAL replica**: a writer may be
  appending, so the manager first takes the volume's **write lease**
  (holder `owfs-manager-drain`). If a client holds it, the request makes the
  holder write back and release (the same cooperative handover live
  migration uses); the drain waits for the handover (up to one renewal
  interval plus the hold metadata keeps for it, so the hold never lapses
  unclaimed) and otherwise retries on a later pass. Under the lease
  nobody appends: the manager copies the chunks (WAL records above
  `applied`, or every segment of the epoch shard), commits the new
  placement, deletes the sources and releases. The next writer takes over
  as after any handover (seals the epoch at its replayed tail).

The rebalance pass ignores draining nodes as sources' destinations and in
its load table (otherwise it would move data straight back), and repair
never picks a draining node as a target.

`owfsctl node drain ID [--wait] [--remove]` checks, before setting the flag:
the protection rule above (also enforced by metadata), free space on the
remaining nodes ≥ data on this node (`/usage`; `--force` overrides), and
warns if the remaining failure domains can no longer hold each stripe within
`parity` shards per domain. `--wait` prints references left on the node
(`GET /nodes/refs`) until zero; `--remove` then unregisters it.
`owfsctl node undrain ID`, `owfsctl node remove ID`, `owfsctl node refs`.

New meta routes: `POST /nodes/drain {id, drain}`, `POST /nodes/remove
{id}`, `POST /wal/placement {ino, epoch, old, nodes}`, `GET /nodes/refs`
(per node: stripe shards, epoch shards, WAL replica sets).

A dead node (Out, rebuilt elsewhere by repair) can be removed with the same
`node remove` once repair has finished: the reference check is the same.

## Part 2: offline fsck (`owfs-fsck`, new crate)

Runs with the cluster stopped (it refuses devices another process holds
open exclusively). Inputs:

```
owfs-fsck --journal /dev/m0 [--journal /dev/m1 ...] \
          --chunk 0=/dev/d0 --chunk 1=/dev/d1 ... [--repair] [--json]
```

`--chunk` takes `ID=DEV` or `URL=DEV` (matched against the registered node
URLs).

### Metadata phase

- Open each journal read-only (no hard-state writes, no truncation), replay
  snapshot + log. Report decode failures, the commit hint, entries after it.
- Replicas: entry terms must agree on the common committed prefix (Raft log
  matching); lagging replicas are reported, not errors.
- Authoritative state: the replica with the highest commit, replayed to its
  commit hint. Internal checks (`Fs::fsck`): every map/snapshot entry points
  at an existing stripe version; stored refcounts equal recounted
  references; placements have the layout's width, known nodes, no node
  twice, at least `k` stored shards; directory tree (entries point at
  existing inodes, nlink, parent links, no unreachable inodes); linked
  clones' origins and snapshots exist; segment volumes: epochs ascending
  with known nodes and right width, the checkpoint and every snapshot
  checkpoint name an existing epoch, sealed epochs exist; WAL replica sets
  name known nodes; cluster level covers what's in use.
  POSIX (posixfs): special files carry no file data, symlinks have a
  target, only symlinks do; an unnamed nlink-0 inode is an orphan waiting
  for `Reap` (a note, with the bytes it holds). Tenancy: every inode is in
  an existing filesystem and below that filesystem's inode counter, every
  filesystem has its root and an existing tenant, credentials name
  existing tenants, id counters are ahead of the ids, no directory entry
  crosses filesystems, and the incrementally kept quota usage equals a
  recount from the inodes. Paths print as `fsname:/dir/file` outside the
  default filesystem.

### Chunk-store phase

Each device is opened (read-only unless `--repair`), its index replayed,
every chunk read back and checked against its CRCs.

### Cross-check

- **Missing / corrupt**: a referenced shard (stripe shard, epoch segment
  shard) absent from or corrupt on its node, or the node's device wasn't
  given (reported as "unchecked", not missing).
- **Misplaced**: a referenced chunk found on a node other than the one
  placement names (left over from an interrupted move): harmless, reported.
- **Lost**: a stripe version (or a segment) with fewer than `k` good shards.
  Every file, snapshot and clone that uses it is named.
- **Orphans**: chunks no state references. To be safe against a commit
  hint that lags, "referenced" is the union over every replica's state at
  its commit hint *and* at its last log entry, plus every chunk named by an
  op in any log tail. WAL records above `applied` count as referenced.
- **Segment logs**: every sealed segment and the map checkpoint must be
  decodable (≥ `k` good shards); the checkpoint is decoded and parsed.

### `--repair` (only safe actions)

- Delete orphans and corrupt chunks.
- Rebuild a missing or corrupt shard **in place** (same chunk id, on the node
  placement already names) from `k` good shards, for stripes and segments.
  Metadata is not modified, so the Raft log never needs rewriting offline.
- Lost data is reported (with the affected files) and written to
  `--lost FILE` (JSON). Marking it is done online, with the cluster up:
  `owfsctl fsck mark-lost FILE` turns each lost stripe into a hole (reads
  as zeros, like e2fsck zeroing a bad block) via the normal commit path,
  under the volume's write lease. Lost segments are reported only.

Exit status: 0 clean, 1 problems found (and not all repaired), 2 usage or
I/O error, like e2fsck's spirit.
