# Small clusters: 2 or 3 servers

owfs runs on as few as two storage servers plus a small third box (the
**witness**). This page says which layouts survive losing a whole server,
what each failure does, and how to set it up. Everything here is tested
in-process (`crates/owfs-manager/tests/small_clusters.rs`); nothing has run
on two physical servers yet.

## The two rules

1. **Data: no server may hold more than `m` shards of a stripe or epoch.**
   Placement spreads shards over failure domains (`owfsctl node domain <id>
   <server>`): at most `ceil(width / servers)` per server. A layout survives
   losing a server only if that's ≤ m, i.e. `servers × m ≥ k + m`.
2. **Metadata: Raft needs a majority of 3.** Two servers can't form a
   majority after one fails, so a third metadata server, the witness, runs
   on any small box (a NUC, a VM on another host, the Proxmox quorum
   device). It holds a full copy of the metadata (the namespace, stripe
   maps, epoch tables: megabytes to a few GB), no file data.

## Supported layouts

| Servers | Layouts that survive a server | Usable capacity | Notes |
|---|---|---|---|
| 2 + witness | 1+1 (mirror), 2+2, 3+3, 4+4 | 50% | k = m; wider k+k costs the same capacity but spreads I/O over more drives |
| 3 | 2+1, 4+2 (2 per server), 6+3 | 67% | 4+2 is the default-style choice |
| 4 | 3+1, 6+2, 9+3 | 75% | |
| S | k = (S−1)·m | (S−1)/S | |

In general the best layout on S servers keeps at most m shards per server:
k + m ≤ S·m, so k = (S−1)·m and capacity efficiency is (S−1)/S.

**Drives per server** (so writes keep going with the other server down):

- Segment volumes (`--layout segments`): at least **k + 1** drives per
  server. A segment is acknowledged once k + 1 shards are durable; with one
  server left, new epochs go on its drives only (degraded: positions
  without a drive are filled in by the manager when the server returns).
- Stripe volumes (the default layout): at least **k + m** (the width)
  drives per server. Stripe writes need every shard (`WriteQuorum::All`)
  on distinct nodes; with fewer drives they wait (up to the write patience,
  60 s by default) until the server is back.

A bad layout (e.g. 4+2 on 2 servers: 3 shards per server > m = 2) works
while both servers are up, but losing a server makes data **unavailable,
not lost**: everything is readable again when it returns. `owfsctl health`
says so up front: `N stripes/epochs would become unreadable if one domain
failed (too few domains: 4+2 needs 3)`.

## Setup (2 servers + witness)

On each storage server: one chunk server per drive, labelled with the
server's name, and one metadata server. On the witness: one metadata
server and the manager.

```sh
# all three boxes, same peer list in the same order
owfs-meta --listen 0.0.0.0:7000 --device /dev/<small partition or image> --id 0 \
  --peer http://srv-a:7000 --peer http://srv-b:7000 --peer http://witness:7000
# (--id 1 on srv-b, --id 2 on the witness; an image file is fine on the witness)

owfsctl node add http://srv-a:8001 --domain srv-a     # every drive of srv-a
owfsctl node add http://srv-b:8001 --domain srv-b     # every drive of srv-b
owfsctl health                                         # "every ... survives losing any one domain"
```

Create volumes with a layout from the table (cluster default or per file;
see docs/design-wide-stripes.md). Clients and daemons get the three
metadata URLs (`--meta http://srv-a:7000,http://srv-b:7000,http://witness:7000`).

**Run the manager on the witness** (or on every box). It marks a dead
server's chunk servers Down, which is what routes stripe writes to the
survivor and lets repair start; a manager that only runs on the server that
died does nothing. Segment writers route around failed nodes on their own
(they avoid a node that failed a write for 15 s).

## What each failure does

| Failure | Effect | Tested |
|---|---|---|
| Witness dies | Nothing visible: the two metadata servers are a majority. Replace it at leisure. | `losing_the_witness_changes_nothing` |
| One server dies (chunk servers + its metadata server) | Metadata: the other server and the witness elect a leader if needed (~0.3–1 s). Data: reads decode from the surviving shards; synced writes stall briefly (in tests: 14 ms–1.4 s worst case, connection refused) and continue on the surviving server's drives; nothing acknowledged is lost. Write leases are renewed on the new leader. | `two_servers_and_a_witness_{1,2,3,4}_plus_*`, `..._2_plus_2_stripes` |
| The server comes back | Its chunk servers go Up; the manager fills in shards of degraded epochs and re-spreads data written while it was away (at most m per server), after which the *other* server can fail. | same tests: re-protection, then the other server is killed and everything is re-read |
| ... and the *other* server dies soon after | **Not safe until `owfs-ctl health` shows nothing domain-exposed.** Writers keep avoiding the returned server's drives for 15 s after they failed, so writes in that window go to the surviving server alone (degraded epochs, k+1 shards on one server), and an idle volume's newest epoch stays like that until its next write (the manager doesn't move a newest epoch). Losing the other server in that window loses those writes. Health reports it as `domain_exposed`. | same tests: the last writes happen after the window and the other server is killed only once health is clean (killing it right after repair lost data intermittently) |
| Both servers' data, or a server and the witness at once | No metadata majority: I/O stops until one comes back. Nothing acknowledged is lost. | not automated yet (chaos: server-partition nemesis) |
| Network partition A \| B, witness with A | A + witness keep the majority and serve; B's clients wait. | chaos (planned) |
| 3 servers at 4+2, one dies | Same as above; 4+2 keeps working on the remaining 2 servers with 2 shards each. | `three_servers_4_plus_2` |

Caveats:

- The in-process tests kill servers by closing their sockets (connection
  refused). A real dead host (no answer at all) is detected through
  timeouts, which is slower; measuring and shortening that is task W4 (see
  the board / RESIL_REPORT).
- While one server is down, new data has only the protection the
  surviving server's drives give it (e.g. 4+4 on 5 drives: 5 shards, one
  more drive failure tolerated) until the manager re-spreads it.
- The witness can become the Raft leader, so it serves metadata requests
  until the next election. Fine for a small box; a leader preference
  (keep the leader on a storage server) would be a metashard change.

## Fixed while testing this

- A segment writer that opened an epoch while one node of a server was
  briefly avoided could put more than m shards on the other server (5 of 8
  at 4+4), and the newest epoch is never moved by the manager: one server
  failure from unavailable. New epochs now take at most max(m, ceil(width /
  usable domains)) shards per domain, and the writer leaves an epoch that
  exceeds m in one domain once a better spread is usable.
- The manager failed a whole repair/rebalance pass when an epoch was freed
  by the cleaner between listing and the conditional placement update
  (NotFound): now treated like ESTALE.
- `owfsctl health` counted only stripes: segment epochs are now included
  in "degraded" and "would become unreadable", each with its file's layout.
- Layout limits were 3..=16 data, 2..=4 parity, which ruled out 1+1 and
  2+2 (widened by widestripe to 1..=16, 1..=4).
