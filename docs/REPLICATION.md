# Replicating wtdo DuckDB files (duck log)

In wtdo mode the rows live only in DuckDB, so Postgres streaming replication does not carry
them. The duck log fills that gap: the primary records every change made through the SQL
endpoint, and read replicas replay it. This file describes the design and how to run it.

## The duck log (`duck.log = on`)

- Location: `<database_file>.dlog/`, segment files named after the position of their first
  record (`0000000000000000.seg`, about 64 MiB each), plus a `gen` file.
- What is logged: every request of the SQL endpoint that can change DuckDB, as the request
  frame the client sent (statements, COPY start, data and end, dropping a partition leaf
  file), together with the transaction it belongs to. Reads are not logged.
- Classification: `SELECT`, `WITH` without a data-changing statement, `SHOW`, `DESCRIBE`,
  `EXPLAIN` (not `EXPLAIN ANALYZE`), `SUMMARIZE`, `FROM`, `VALUES` and `TABLE` are reads,
  unless they call `nextval` or `setval`. Everything else, `PRAGMA` and `SET` included, is a
  write.
- Order: write transactions take a per-database write lock at `BEGIN` (or around a single
  autocommit statement or COPY) and keep it until they end. Logged transactions therefore
  run one after the other, in log order, and a replica that replays them in the same order
  gets the same result. A transaction that waits longer than `duck.write_lock_timeout`
  fails. Reads are never held up by the lock.
- Records: a 32-byte header (magic `DKL1`, kind, flags, request kind, payload length,
  generation, session, position) and the payload, encrypted with AES-256-GCM. The header is
  the associated data, the nonce is the generation and the position, and the key is derived
  with HKDF-SHA256 from the database's encryption key, so the log is encrypted at rest like
  the DuckDB file.
- Kinds: `F` request frame (with the terminal tag of its response and an error flag, so a
  replica can check that it got the same result), `C` commit, `A` abort, `D` in doubt,
  `X` session closed, `R` primary restarted, `E` new epoch after a promotion.
- Commit: the `COMMIT` frame is written and fsynced as an intent before DuckDB commits, then
  followed by `C`, or by `D` when DuckDB refused the commit. Other records are fsynced by a
  flusher thread every 10 ms; readers only ever see fsynced bytes.
- Crash recovery: on start the primary cuts a torn record from the end of the last segment.
  A transaction left open is closed with `A`, or with `D` when its commit was under way (the
  primary cannot know whether DuckDB kept it; replicas copy a new snapshot). Then it takes a
  new generation and writes `R`.
- Determinism guard: a write that calls a function whose value would differ on a replica is
  refused while the log is on: `now()`, `current_timestamp`, `current_date`,
  `current_time`, `localtime`, `localtimestamp`, `today()`, `get_current_timestamp()`,
  `get_current_time()`, `transaction_timestamp()`, `random()`, `setseed()`,
  `gen_random_uuid()`, `uuid()`, `uuidv4()`, `uuidv7()`. Compute such values in the client
  and pass them as literals. Reads may use them.
- Retention: the log is kept at about `duck.log_keep_size` (whole old segments are removed).
  A replica seen in the last 10 minutes holds the segments it still needs, up to four times
  `duck.log_keep_size`; a replica further behind copies a new snapshot when it comes back.

### Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `duck.log` | `off` | Write the duck log. Needs a restart. |
| `duck.write_lock_timeout` | `60s` | How long a logged write transaction waits for the one before it. |
| `duck.log_keep_size` | `50GB` | Size the log is trimmed to. |

### Cost

`zig build perf -Dtest_filter='duck log'` measures commits through one endpoint session with
the log off and on. Each logged commit costs one extra fsync (the commit intent).

## Read replicas (hot standby)

A replica is an ordinary Postgres hot standby (`pg_basebackup -R`, streaming replication)
with `duck.log = on` and `duck.primary_conninfo` set. Postgres replication carries the heap,
the catalog and the encryption key; the duck worker on the standby carries the DuckDB file.

```
# postgresql.conf on the standby (the rest is copied from the primary)
duck.log = on
duck.primary_conninfo = 'host=primary.example port=5432 user=replicator'
duck.database_file = '/var/lib/duck/replica.duckdb'
```

How it works:

- The worker starts once the standby is consistent. It reads the encryption key from the
  replicated `duck.encryption_key` table (it never creates one on a standby).
- First start: it calls `duck.snapshot_begin()` on the primary. The primary waits for the
  write lock, so no logged transaction is open, copies the DuckDB file, its WAL and the
  partition files aside, and answers with a manifest and the log position of the copy. The
  replica reads the files with `duck.snapshot_read()` in 8 MiB pieces, moves them into place
  and calls `duck.snapshot_end()`. Writes on the primary wait while the files are copied
  aside (not while the replica downloads them).
- Then it calls `duck.log_read(from, ...)` in a loop. The primary answers with whole fsynced
  records, waiting up to 500 ms for new ones. The replica checks each record (position and
  authentication tag), appends it to its own `<database_file>.dlog/` at the same position,
  fsyncs, and replays it.
- Replay: one DuckDB connection per primary session, so session settings and open
  transactions match. Each frame is run as the primary ran it and its outcome (error or not,
  and the result tag such as `INSERT 0 3`) must match the logged one. A commit is only replayed
  once its `C` record is in the local log; a `D` record, a different outcome or a commit that
  fails here mean the replica diverged, and it copies a new snapshot.
- State: `<database_file>.repl/state` holds the applied position and is synced before and
  after each replayed commit. A replica that stops during a replayed commit copies a new
  snapshot on its next start; any other restart resumes from its own log.
- When the primary no longer has the position the replica needs (trimmed by
  `duck.log_keep_size`, or from another history), the replica copies a new snapshot.
- The standby's SQL endpoint is read-only: statements that would write are refused with
  "this DuckDB file is a read-only replica", `SET`/`RESET` are allowed. Through Postgres, the
  standby already refuses writes; reads of wtdo tables go to the replica's DuckDB file.
- Promotion: when the standby is promoted, the worker finishes replaying what it has and
  restarts as a primary on the same files and log (see Failover below).

Functions on the primary (created by the worker when `duck.log = on`, `EXECUTE` revoked from
`PUBLIC`, so the replica connects as a superuser or a role granted them):

| Function | Use |
| --- | --- |
| `duck.snapshot_begin()` | Copies the DuckDB files aside; returns the manifest. |
| `duck.snapshot_read(id, file, offset, length)` | One piece of a copied file. |
| `duck.snapshot_end(id)` | Removes the copy. |
| `duck.log_read(from, max, wait_ms, flushed, applied, epoch, name)` | Records from `from`; also reports the replica's progress. |
| `duck.replication_status()` | JSON: on a primary its log position and each replica's progress and lag; on a replica what it received and applied. |

| Setting | Default | Meaning |
| --- | --- | --- |
| `duck.primary_conninfo` | empty | libpq connection string to the primary, used by a standby. Without `dbname`, the worker's own database name is used. A standby without it keeps no DuckDB copy and waits to be promoted. |

### Failover

Promote a standby the usual Postgres way (`pg_ctl promote`, `SELECT pg_promote()`, or the HA
manager). Its duck worker then:

1. applies every record it received, and stops (Postgres restarts it as a primary after 5 s);
2. starts a new epoch: it writes an `E` record at the end of its log, holding the new epoch
   and the position where it starts, and adds the pair to `<database_file>.dlog/history`;
3. takes a generation range of its own (epoch × 2^20), so no record it writes reuses an
   encryption nonce of the old primary, which may have written past this log's end;
4. drops `<database_file>.repl/` and answers writes.

A commit the old primary had not finished when the replica's log ends (an intent without its
`C`) is rolled back: the `E` record ends it on every replica. With `duck.sync_replicas` at
least 1 and the promoted replica among the confirming ones, every commit the old primary
answered is in the new primary's log.

Point the other standbys at the new primary (Postgres `primary_conninfo` and
`duck.primary_conninfo`) and restart them. Each sends its epoch and position with every log
request. A replica whose log ends at or before the position where the new epoch starts goes
on from its own log and follows the new epoch; one that received records past it (from the
old primary only) copies a new snapshot. A restart of the new primary is an ordinary restart,
not another promotion.

The old primary must not take writes again (fence it); to bring it back, rebuild it as a
standby of the new primary (`pg_basebackup`, or `pg_rewind` for Postgres). Its duck worker
then copies a snapshot because it has no replica state.

### Synchronous commit and read-your-writes

With `duck.sync_replicas = N` (default 0), a commit on the primary answers only once N
replicas have it in their own log on disk, as Postgres does with
`synchronous_standby_names`. Other transactions run meanwhile; only the committing client
waits. The commit waits however long the replicas are gone, connected or not: when a replica
is down for good, lower `duck.sync_replicas` (for example `ALTER SYSTEM SET
duck.sync_replicas = 0` and `SELECT pg_reload_conf()`), and the waiting commits answer
within a second. Raise it only once the standbys exist: with it set and no standby, every
commit waits. After a promotion, set it on the new primary to the number of standbys that
follow it.

`duck.sync_timeout` (default 0: no limit) is an escape Postgres does not have: with it set, a
commit that waited that long answers anyway, the primary logs a WARNING in its server log
(at most every 10 s) and counts it in `sync_timeouts` of `duck.replication_status()`.

Each replica receives on one thread and applies on another, so a slow apply never holds a
commit back; applying is what `duck.wait_seq` waits for.

| Function | Use |
| --- | --- |
| `duck.last_commit_seq()` | On the primary: log position just after the newest commit. |
| `duck.wait_seq(seq, timeout_ms DEFAULT 5000)` | On a replica: true once it has applied the log up to `seq`, false after the timeout (at most 300000). On the primary: true once `seq` is on disk. |

Read-your-writes on a replica: write on the primary, take `duck.last_commit_seq()` there, then
run `SELECT duck.wait_seq(<seq>)` on the replica before reading. Both are open to `PUBLIC`.

| Setting | Default | Meaning |
| --- | --- | --- |
| `duck.sync_replicas` | `0` | Replicas that must have a commit on disk before it answers. `0`: answer at once. Changes on a reload. |
| `duck.sync_timeout` | `0` | Longest a commit waits for them, then it answers with a warning. `0`: no limit. Needs a restart. |

### Limits of this version

- Only changes made through the SQL endpoint are logged. Tables outside wtdo that the
  logical stream mirrors into DuckDB are not shipped; on a standby they are read from the
  standby's Postgres heap instead.
- Logged writes run one at a time per database.
- Writes that call nondeterministic functions are refused (see above). A statement whose
  result depends on row order without `ORDER BY` (for example `INSERT ... SELECT ... LIMIT`)
  may give a replica other rows; the result tag check catches different row counts only.
- A replica that restarts loses the `SET` state of the primary sessions that were open.
- Dropping a partition file through the endpoint does not wait for `duck.sync_replicas`.
- Not supported on Windows.
- Fencing a failed primary, choosing which standby to promote and pointing the others at it
  are left to the HA manager (Patroni or similar).
- A standby promoted while it was about to copy a new snapshot (after it diverged or fell
  behind) has no replica state and opens its DuckDB file as it is; rebuild it from the new
  primary's data instead.
- At most 4095 promotions over the life of a log (generation range).

### Cost

`zig build perf -Dtest_filter='replica'` starts a primary and a standby on one machine and
measures the snapshot copy, the time from a commit on the primary to the row being visible on
the standby, and how fast the standby keeps up with a burst of commits.
`zig build perf -Dtest_filter='synchronous replica'` compares the commit rate with
`duck.sync_replicas` at 0 and at 1 with one standby on the same machine.
