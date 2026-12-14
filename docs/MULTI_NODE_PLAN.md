# Refactor plan: replication to many nodes

Status: plan. No code changed yet.

## What the code does today

- The primary keeps a table of replicas (`src/common/replsrc.zig`, `g_replicas`, at most
  `max_replicas = 32`). It tracks each replica's progress and waits for
  `duck.sync_replicas` of them. This part already supports several replicas.
- Every replica gets its full state from the primary:
  - A new replica asks for a snapshot (`S`), which copies every DuckDB file of the
    database (`snapshotBegin`). The copy runs while the primary holds the write lock
    (`wlog.lockWrites`) and `dblock`, so writes on the primary stop for the time the copy
    takes. The cost grows with database size and with each new node.
  - Then every replica reads the log (`L`) from the primary.
- A replica cannot serve the log. `replsrc.handle` answers `duck.log is off on this server,
  or it is a replica` whenever the node is not the primary. So replicas can only hang off
  the primary, and the primary's fan-out and write stall grow with the number of nodes.
- A standby has one upstream (`duck.primary_conninfo`), and the topology is flat.

So the design is right for a few replicas. It is wrong for many nodes because the primary is
the only source (copies and log reads) and every snapshot stalls its writes.

## Target

- Replicas can take a snapshot and the log from another replica (a relay), so the primary
  serves a few relays instead of every node.
- A new node never stalls the primary's writes.
- The number of replicas is not a fixed constant.

## Phases

1. **Measure the stall.** Test: primary with N rows, one autocommit writer, a new replica
   starts; record the writer's max latency during the snapshot. Test name:
   `perf: writes on the primary while a replica copies a snapshot`. This sets the baseline.
2. **Snapshot without the write lock.** Options, to choose after phase 1:
   - (a) Take the copy from a replica instead of the primary (needs phase 3).
   - (b) Copy-on-write: take the copy with a file-level snapshot (hard links or reflink) under
     the lock, which is short, and copy the linked files after the lock is released.
   - (c) Checkpoint and copy the files while writes continue, then replay the log from the
     position recorded at the checkpoint (needs DuckDB to keep the files stable).
3. **Relay.** A replica writes each received record to its own duck log before it applies
   it (same format, same position numbers, same epoch and history). `replsrc.handle` then
   serves `L`, `S`, `T`, `U` on a replica too. Its sync-commit accounting stays on the
   primary. Test: a 3-node chain (primary -> relay -> replica) replicates, and a relay restart
   resumes from its own log.
4. **Topology config.** `duck.upstream` (conninfo of the node to copy from, the primary or a
   relay) replaces the single `duck.primary_conninfo` meaning. The primary's `max_replicas`
   becomes a config value, and `replication_status()` reports the tree.
5. **Failover over the tree.** Re-point the children of a failed relay to another upstream.
   Reuse the epoch and history checks already in `wlog.zig` (`historyAllows`).
6. **Tests and benchmarks.** E2E: 4-node tree, a relay dying and coming back, a promotion.
   Perf: primary write latency with 0, 4 and 16 replicas joining.

## Decisions needed

- What "multi-node" means here: full copies of the whole database on every node (assumed in
  this plan), or each node holds a subset of tables or partitions. A subset changes phase 2
  and 3, because a snapshot and a log would be filtered.
- Whether `node/` (the read node, `node/DESIGN.md`) is a replica of this tree (it would use
  `duck.log_read` and `duck.snapshot_read` from an upstream) or a separate system.

## Risks

- A relay adds a second copy of the log on every relay. Disk use grows with the tree depth.
- The retention rule (`retainFrom`, 10 minutes, `duck.log_keep_size`) applies on each
  relay, and a relay behind its own upstream must keep what its children still need.
- Sync commit counts only replicas of the primary. Commits confirmed by a relay's children
  are not counted, unless phase 3 defines it.
