# Refactor plan: replication to many nodes

Status: plan, revised after review. No code changed yet.

## What the code does today

- The primary keeps a replica table (`src/common/replsrc.zig`, `g_replicas`, `max_replicas = 32`).
  It tracks each replica's progress and waits for `duck.sync_replicas` of them. With more than
  32 replicas, `noteAck` overwrites the oldest entry silently, so sync commit becomes wrong
  without an error.
- A new replica gets a snapshot (`S`). `snapshotBegin` holds `wlog.lockWrites` and `dblock`
  until it returns, and copies the DuckDB files into a local directory inside that lock. The
  network transfer (`T`) happens after the lock is released. So the stall is the local copy
  time, which grows with database size.
- A replica cannot serve the log. `replsrc.handle` answers `duck.log is off on this server, or
  it is a replica` because `wlog.g_log` is set only on the primary (`wlog.zig`). The replica
  does have its own log file (`<db>.dlog`, opened in `replica.zig`), but nothing exposes it.
- A standby has one upstream (`duck.primary_conninfo`), so the topology is flat.

## Target

- Replicas can take a snapshot and the log from another replica (a relay), so the primary
  serves a few relays instead of every node.
- A new node does not stall the primary's writes.
- The number of replicas is configurable, not a fixed constant.

## Phases

0. **Data model (decided): full copy.** Every node holds the whole database. Snapshots and logs
   are not filtered, so phases 2 and 3 work on whole files.
1. **Measure the stall.** Primary with N rows and one autocommit writer; start a new replica;
   record the writer's maximum latency during the snapshot. Test name:
   `perf: writes on the primary while a replica copies a snapshot`. This is the baseline.
2. **Snapshot without the write lock.** Options, to choose after phase 1:
   - (a) Copy from a relay. Needs phase 3, and the relay has to reach a quiet point: no open
     replay session, so the snapshot does not start in the middle of a transaction. Under
     continuous load that point may never come; the relay would then pause its applier while
     copying.
   - (b) Reflink (`FICLONE`) on btrfs or xfs: clone the files under the lock, which is short,
     and copy the clones afterwards. Hard links do not work, because DuckDB rewrites blocks in
     place and a hard link shares the same inode. A filesystem without reflink needs a fallback
     (for example, the current copy under the lock).
   - (c) Dropped: a checkpoint does not give a stable file while writes continue.
   - (d) To evaluate: take a read transaction under the lock only to record the position, then
     export the database from that transaction. This is MVCC-based and may grow the primary's
     WAL or version storage for large databases.
3. **Relay.** Lift the primary-only parts of the replication code so a replica can serve `L`,
   `S`, `T`, `U`:
   - Epoch, history and the database path are primary globals (`wlog.g_history`,
     `wlog.g_db_path`). A replica keeps its own copies in `<db>.repl/`, and `snapRoot` returns
     an empty path on a replica. Move these into a structure both roles use.
   - `replsrc.init()` must run on the replica. `noteAck` locks `g_rmu` without checking that it
     was initialised.
   - `g_last_commit` and the `W` request are correct only on the primary; a relay reports its
     own `applied` and `flushed`.
   - Retention: `replica.zig` trims the log up to its own `applied` position. A relay must keep
     what its children still need, so trimming uses the minimum of its own position and the
     children's `retainFrom`.
   - Sync commit: a child's acknowledgement does not reach the primary, so
     `duck.sync_replicas = 1` counts only the relay's copy. Define this in the design.
   - Latency adds up per hop, because each relay confirms only after it has flushed.
   - A relay that resnapshots makes all its children resnapshot at once. Limit how many
     children may resnapshot concurrently.
   - Test: a 3-node chain (primary -> relay -> replica); a relay restart resumes from its own
     log; a child resnapshots from its relay.
4. **Topology config.** `duck.upstream` (the node to copy from: primary or relay) replaces the
   single `duck.primary_conninfo` meaning. `max_replicas` becomes a configured value, stored in
   dynamically allocated memory. `replication_status()` reports the tree.
5. **Failover over the tree.** Re-point the children of a failed relay to another upstream.
   `logRead` returns `need_snapshot` when a child's position is ahead of the new upstream
   (`from > have`). If the epoch and the byte stream match, the child should resume instead of
   resnapshotting. Reuse the epoch and history checks in `wlog.zig` (`historyAllows`).
6. **Tests and benchmarks.** E2E: 4-node tree, relay down and back up, promotion. Perf: primary
   write latency with 0, 4 and 16 replicas joining.

## Decisions made

- Data model: full copy on every node (phase 0).
- Phase 2: option (a), snapshot from a relay. Reason: it removes the copy from the primary
  entirely. Option (b) needs reflink, which ext4 (the current root filesystem) does not have.
  Option (c) is rejected. Option (d) is logical and needs a separate check of encryption.
- Order: phase 3 (relay) first, then phase 2(a). The relay pauses its own applier while it
  copies, which delays only its children.

## Decisions made later

- `node/` (the read node) is a separate program, built and deployed on its own (see
  `node/DESIGN.md`). It is not a replica in this tree.
- Sync commit: `duck.sync_replicas` counts only the primary's direct replicas. A relay's
  children never reach the primary, so their acknowledgements do not count.
- Concurrent snapshots from one relay: one at a time. A second request is answered "busy" and
  retried. The primary's snapshots are already serialized by its database lock.
- A reader bootstraps and resnapshots from its log source (its relay) when it has one.

## Decisions made for phases 4 and 5

- `duck.upstream` stays an alias of the upstream list next to `duck.log_source_conninfo`. Both
  names work; nothing is removed, so existing configurations keep working.
- Children are not re-pointed by the server. A reader moves through the upstream list it was
  configured with, and that list is the failover mechanism. Automatic re-pointing would need a
  coordinator, and none is planned.
- Status shows the readers of one relay (one level). A full tree needs readers to report their
  own readers upward, a protocol change; it is not planned for now.

## Status

- Phase 0: done (decision).
- Phase 1: test exists on branch `perf/snapshot-stall` (ccf0824); not re-run here.
- Phase 2(a): done. A relay parks its applier, copies its files, and serves S/T/U
  (tests: "relay snapshot", "relay tree").
- Phase 3: done. Retention (a relay keeps what its children need), wait-path log spam,
  epoch on receive, one snapshot at a time per relay, a four-node chain, and the wait versus
  divergence case: a relay answers `not_received` (reader waits) or `need_snapshot` (the
  histories diverged; reader copies a snapshot). Repro "divergence" fails before the fix.
- Phase 4: partly done. `duck.upstream` takes an ordered list of upstreams; the reader uses
  the first that answers and moves on when a read fails. `replication_status` reports the
  index and count. `duck.max_replicas` sets the replica table size (default 32, up to 4096).
  A relay's status lists its readers. As decided (see "Decisions made for phases 4 and 5"),
  `duck.upstream` stays an alias next to `duck.log_source_conninfo`, and the status shows one
  level of readers below a relay.
- Phase 5: partly done. Epochs are recorded on receive, so a relay answers readers after a
  promotion. A reader moves to the next upstream when its relay is down (test
  "upstream list"). As decided, children are not re-pointed by the server: the configured list is
  the failover. A reader ahead of its new upstream is covered by the "divergence" test.
- Phase 6: the 4-node chain test, promotion and relay-down tests exist. The fan-out benchmark
  (0, 4, 16 replicas, `perf fanout`) was run four times in debug (autocommit insert p50 about
  6.4 ms, 9.6 ms and 20 ms), and twice in ReleaseFast on this machine: p50 6.5 / 5.9 ms (0
  replicas), 9.1 / 9.1 ms (4), 19.3 / 19.4 ms (16); p99 about 8 / 8 ms, 13 / 13 ms, 34 / 31 ms.
  Also in a Docker container (Ubuntu 24.04, PostgreSQL 18.7 from PGDG, built from commit `466fb7b`
  with the host's Zig and DuckDB mounted read-only): p50 7.0 / 7.1 ms (0 replicas), 9.8 / 10.1 ms
  (4), 20.4 / 20.2 ms (16). The container shares this machine's CPU and kernel, so it checks a
  separate userland and PostgreSQL build, not other hardware. The node test suite also passes in
  that container (43/43).
  Not measured: other hardware. This environment has no second machine, so the cross-machine
  measurement stays open until one is available.
- `node/` (option c, code written in node/): config (`src/config.zig`), format version
  (`src/format.zig`), record decoding and authentication (`src/record.zig`), replay into DuckDB
  (`src/replay.zig`), and `duck-node sync`, which reads the upstream's key and log over libpq and
  replays them (`src/upstream.zig`, `src/sync.zig`). Checked: replay of a real primary's segment
  gives 2000 rows; a sync against a real primary reaches log position 1086, and its checksum
  matches a reader copied from the same data. Sync keeps a state file (`<data>.node`) with a
  clean or dirty position, resumes from it, and refuses a dirty state or a data file without
  state. A new node bootstraps from the upstream's snapshot (`src/snapshot.zig`, the same calls as
  the replica), then replays from the snapshot's position. The primary's DuckDB file is encrypted
  with the database key, so the node attaches it with `ENCRYPTION_KEY`, as the primary does. Checked:
  a new node from a real primary reaches 2000 rows with the same checksum, and a rerun resumes.
  The read token file is checked at startup: a file readable or writable by group or
  others is refused (`src/token.zig`, tested, and checked on the binary). Decided: the read
  endpoint speaks the PostgreSQL wire protocol, read-only, as the primary does, so existing
  libpq clients work. Built (`src/wire.zig`, `src/endpoint.zig`, `duck-node serve`): cleartext
  password checked against the token file, simple queries only, one client at a time, the data
  file attached READ_ONLY. Checked with psql against a node synced from a real primary: the right
  token returns 2000 rows, a wrong one is refused, an INSERT is refused by the read-only attach.
  Also a Zig integration test (`endpoint.zig`): a loopback server, the right token returns 3 rows,
  a wrong one is refused with 28P01; with the token check disabled the test fails.

- TLS (`src/tls.zig`, OpenSSL): TLS is required (`DESIGN.md`): `serve` refuses to start without
  `duck.read_tls_cert`/`duck.read_tls_key` (checked on the binary). A client asks with an SSLRequest
  and gets 'S'; a plain connection is refused (08P01).
  Checked with psql `sslmode=verify-full` against a node synced from a real primary: 2000 rows;
  a wrong token over TLS is refused; a plain connection is refused. Tests: a TLS round trip, and a
  plain attempt refused. With the server's TLS off, the TLS test fails.

- Client certificates (mTLS): `duck.read_client_ca` makes a client certificate mandatory, signed by
  that CA. Test: a client without a certificate cannot log in; one with a certificate from the CA
  can. With the requirement disabled the test fails. The test certificates in `src/fixtures/tls/`
  are for tests only (the test key is committed on purpose); the CA key was not kept.

- One process (`duck-node run`, `src/main.zig`): the writer replays the upstream's log into one
  DuckDB instance, and each client thread opens its own connection to that instance (`DESIGN.md`).
  Checked on a real primary: TLS query returns the primary's checksum after bootstrap; 100 more
  primary writes are applied by the running node, which then matches the primary (2150 rows, same
  checksum); a write through the endpoint is refused; a file read through SQL is refused.
- Concurrent readers: one thread per client, up to `duck.read_max_connections`. Test: two clients
  logged in at the same time, both query (`two clients are served at the same time`).
- `min_position` reads: `SHOW duck_position` returns the applied log position; `SET
  duck_min_position = N` makes the next queries wait until N is applied, then time out with 57014.
  Checked on the running node: a query for position 2800 waits while the primary writes, and
  returns once the node applies it. Test: `a query with a min_position waits`.
- Unix socket (`duck.read_unix`): same protocol and token, no TLS (local only). Checked with psql
  through the socket path.
- Read-only: only SELECT runs (statement types are checked before execution); file access is off on
  each connection (`enable_external_access = false`). Tests: `readers cannot write, and cannot read
  files through SQL`.
- Extended query protocol (Parse, Bind, Describe, Execute, Close, Flush, Sync), text parameters
  only, one SELECT per portal. A failed batch is skipped until Sync. Tests: a parameterised
  SELECT, a failed batch skipped until Sync (`12EZ`), a refused write. Checked with libpq
  (`PQexecParams`, `PQprepare`/`PQexecPrepared`) over TLS against the running node: the values
  match the primary, and an INSERT is refused.
- Client drivers checked over TLS against the running node, each with a parameterised read, a
  checksum of the whole table (matches the primary: 2151 rows, `d9ef23c0…`), and a refused write:
  JDBC (pgjdbc 42.7.4, autocommit off), psycopg 3.3, pgx v5 (Go), node-postgres (`pg`), libpq,
  and psql. Found and fixed on the way: transaction control refused (BEGIN/COMMIT now run),
  ReadyForQuery always said idle (now idle, in a transaction, or failed), a reply sent twice after
  a simple query, parameters decoded by DuckDB's type instead of the type the client declared in
  Parse, and BEGIN answered with a row set instead of its command tag.
- Idle clients: `duck.read_idle_timeout_s` (default 300) sets a socket read timeout per client; a
  client that sends nothing for that long is disconnected. Test: `a client that stays idle is
  disconnected after duck.read_idle_timeout_s`.
- Binary parameters and results: parameters are bound by the type DuckDB infers for them (int2,
  int4, int8, float4/8, bool, date, timestamp, bytea, text); each result column is sent in the
  format the client asked for. Column OIDs in RowDescription and ParameterDescription come from
  DuckDB's types. Unsupported types (uuid, decimal, hugeint as binary) return 0A000 instead of
  wrong bytes. Checked with pgx (Go, binary parameters by default) and the Node pg driver over
  TLS: values match the primary, 2151 rows with the same checksum as the primary.

- Read-key role (`node/sql/read_role.sql`): USAGE on schema duck, SELECT on duck.encryption_key,
  EXECUTE on the snapshot and log read functions. Checked on the test primary: with the grants the
  node bootstraps (2000 rows, same checksum); without them it stops at the key read and writes no
  file. A failed bootstrap no longer leaves a dirty state behind. The role's password is set
  outside the repo.

- Continued sync after new primary writes: checked. Rows were written through the primary's duck
  SQL endpoint (100 rows); the node resumed from its saved position (1278 to 2366), applied only
  the new records, and matches the primary: 2100 rows, same checksum. A psql insert into the
  PostgreSQL table `kv` does not reach the node; only writes through the duck endpoint do.

## Decisions needed (old list, kept for reference)

- Decided: full copies on every node (phase 0).
- Whether `node/` (the read node, `node/DESIGN.md`) is a replica in this tree (it would use
  `duck.log_read` and `duck.snapshot_read` from an upstream) or a separate system.
- Which phase-2 option to take: (a), (b), or (d).

## Risks

- Every node must share the log encryption key. The nonce is `(gen, position)`, so a relay
  must keep each record's `gen` unchanged.
- A relay adds a second copy of the log at every hop. Disk use grows with the depth of the tree.
- Several relays resnapshotting at once can stall the primary; see the concurrency limit in
  phase 3.
