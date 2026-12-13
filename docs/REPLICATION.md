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

### Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `duck.log` | `off` | Write the duck log. Needs a restart. |
| `duck.write_lock_timeout` | `60s` | How long a logged write transaction waits for the one before it. |
| `duck.log_keep_size` | `50GB` | Size the log is trimmed to. |

### Cost

`zig build perf -Dtest_filter='duck log'` measures commits through one endpoint session with
the log off and on. Each logged commit costs one extra fsync (the commit intent).
