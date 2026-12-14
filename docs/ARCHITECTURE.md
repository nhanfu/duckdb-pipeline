# duck architecture

duck is a PostgreSQL extension. It replicates data from Postgres into a local DuckDB file, and can route reads, writes and DDL to DuckDB. Everything runs in a single background worker, which contains the replicator and the SQL endpoint.

## Components

| Component | File | Role |
|---|---|---|
| Extension and worker | `ext/duck.c` | Registers GUCs, registers the `duck replicator` background worker, handles SIGTERM for a clean shutdown, bootstraps the per-database encryption key |
| Routing | `ext/route.c` | `ExecutorRun` and `ProcessUtility` hooks, backend-side endpoint client, transaction callbacks, COPY routing |
| Replicator | `src/handlers/replicator.zig` | Snapshot, logical WAL reading, applying changes to DuckDB in group transactions |
| Partition sink | `src/sink/partsink.zig` | Writes rows to DuckDB, partition file lifecycle, LRU, DDL fan-out; shared with the endpoint through `Ctx` |
| Partition manager | `src/common/partmanager.zig` | Shared types (PartSink, PartCfg, Ctx), registry of open files, paths, opening and closing files, file attach and encryption helpers |
| Parquet sink | `src/sink/parquet_sink.zig` | Streams COPY data into one temporary encrypted Parquet file, in bounded chunks |
| Row feed | `src/sink/row_feed.zig` | Table function that feeds rows from the COPY stream into DuckDB |
| pgoutput decoder | `src/common/pgoutput.zig` | Parses Begin, Commit, Relation, Insert, Update, Delete and Logical messages |
| SQL endpoint | `src/common/sqlendpoint.zig` | Unix socket server (`<database_file>.sock`, mode 0600, peer uid must equal the server uid via SO_PEERCRED), one DuckDB connection per client, rejection of forbidden statements |
| Entry and routing | `src/handlers/handlers.zig` | Shared entry point: `run` starts the replicator, `serve` picks a handler from the config (`duck.wtdo`) and the statement kind (read, duckonly write, reject) |
| Partition reads | `src/handlers/partread.zig` | Analyses SELECT on partition tables and runs the query on the right files |
| wtdo writes | `src/handlers/duckonly_writer.zig` | Writes INSERT, UPDATE and DELETE on partition tables through the SQL endpoint when wtdo is on |
| COPY ingest | `src/handlers/copy_in.zig` | Parses binary and CSV COPY streams record by record and loads them into partition files or normal tables |
| SQL lexer | `src/common/sqllex.zig` | Tokenises SQL and recognises DDL for the replicator and partsink |
| Lock | `src/common/dblock.zig` | pthread mutex, held for a whole replicator group and for each endpoint command that touches a partition table (reads, writes, COPY, the DEFAULT check and partition file drops), whatever its `wtdo=` setting |
| Bridge | `src/ffi.zig` | The C function `duck_replicator_run`, called from `ext/duck.c` |
| C header | `src/common/c.h` | C declarations used by the `c` module |

## Configuration

All settings are GUCs, set in `postgresql.conf`. A full example is in `duck.example.conf`.

| GUC | Context | Meaning |
|---|---|---|
| `duck.conninfo` | postmaster | libpq connection string to the source database |
| `duck.slot` | postmaster | Replication slot name |
| `duck.publication` | postmaster | Publication name |
| `duck.tables` | postmaster | `name:appender,...`; the only writer is `appender` |
| `duck.database_file` | postmaster | Path of the DuckDB file |
| `duck.group_rows` | postmaster | Maximum number of changes in one DuckDB transaction while streaming |
| `duck.route_reads` | user | `on`: SELECT goes through DuckDB, falls back to Postgres on error |
| `duck.wtdo` | sighup | `on` (wtdo, write to DuckDB only): Postgres accepts INSERT/UPDATE/DELETE/COPY from clients and forwards them to DuckDB; the rows are not stored in Postgres |
| `duck.duckdb_only` | sighup | Deprecated older name of `duck.wtdo`, hidden from `SHOW ALL`. wtdo is on while either is on; the postmaster logs a WARNING at start and at each reload while it is on |

The worker is only registered when the extension is preloaded and `duck.conninfo`, `duck.tables` and `duck.database_file` are set.

## Writer per table

- **`appender`** is the only writer. INSERTs are batched and written through the DuckDB appender in chunks of 2048 rows. Tables with a primary key: DELETE and UPDATE delete by key before writing the new row. Tables without a primary key: DELETE and UPDATE match on the whole row (multiset semantics, NULL matches NULL).

## Replicator

1. Open the DuckDB file and create the table `_meta(lsn)` if it does not exist.
2. Read `_meta.lsn`:
   - Zero: take a snapshot. Create the slot with `EXPORT_SNAPSHOT`, `COPY` each table in the same snapshot, write `_meta.lsn` in the same transaction as the data, then stream from the snapshot's LSN.
   - Non-zero: create the slot if it does not exist, then stream from `_meta.lsn`.
3. `START_REPLICATION` with `proto_version '1'`, `binary 'true'`, `messages 'true'`.
4. Each Postgres transaction is collected into one DuckDB group. The group commits when it reaches `duck.group_rows`, when it has been open for more than 1 second, or when endpos is reached. The `_meta.lsn` update is in the same DuckDB transaction, and a standby status is sent to Postgres only afterwards. So the LSN Postgres receives advances only once the data is durable in DuckDB. When no group is open, Postgres keepalives also advance the LSN, so WAL for tables that are not published is not retained.
5. An error in the stream does not stop the worker. The replicator rolls back the open group, releases the mutex, closes the Postgres connection and retries after 5 seconds. The endpoint keeps serving in the meantime.

## DDL

- **`duck.wtdo = off`**: the `ProcessUtility` hook writes DDL into WAL with `LogLogicalMessage` and prefix `duck_ddl`, only when the target table is in `duck.tables`. The replicator receives the message in WAL order, closes the appenders, runs the DDL in a group transaction, and marks every table to be rebuilt from the next Relation message.
- **`duck.wtdo = on`**: GRANT, REVOKE and role-management commands (CREATE, ALTER, DROP ROLE) run on Postgres and are not sent to DuckDB. DDL runs on DuckDB first, in the current session's transaction, and then on Postgres. Both sides are committed in `XACT_EVENT_PRE_COMMIT`. If DuckDB fails, Postgres reports the error and rolls back.

## Routing from Postgres (`ext/route.c`)

- **SELECT** (`duck.route_reads = on`): applies only to a plain `SELECT` on user tables. Not used for catalog tables, temporary tables, `FOR UPDATE`, or set-returning functions. If DuckDB fails or cannot convert the result, the query runs again on Postgres. Inside a DuckDB transaction the error is reported directly.
- **INSERT, UPDATE, DELETE, MERGE** (`duck.wtdo = on`): the original statement is sent to DuckDB. `RETURNING` and bind parameters are not supported.
- **COPY ... FROM STDIN** (`duck.wtdo = on`, the column list is required):
  - Binary and CSV data are streamed from the client to the endpoint in bounded frames. The protocol is `P` (start: target, columns, format and CSV options), `D` (data frames of about 1 MiB), `F` (finish; the endpoint answers `COPY n`) or `E` (error). No client-side temp file is written, and the whole input is never held in memory.
  - **Partition tables** (`write=partition:...`): the endpoint parses the stream incrementally, in batches of 2048 rows or 8 MB of cell data, and writes all rows into one temporary Parquet file (`duck_copy_<pid>_<n>.parquet` in the data directory). When the stream ends, the file is read back, the rows are split by partition key (there is no fixed limit on the number of keys per statement; a NULL key fails with the Postgres error `no partition of relation ... found for row`, SQLSTATE 23514) and inserted into each key's partition file, in parallel. Inside a Postgres transaction the writes go through the per-file transaction connections, so ROLLBACK undoes them. The main DuckDB table receives no rows. Every key file touched by a statement stays open until the statement (or the Postgres transaction) ends, so a statement is all-or-nothing up to the final commit; each open file costs about two file descriptors and its own DuckDB instance, so the open-file limit of the worker process (raised to its hard limit at start) and memory bound how many keys one statement can touch. The same holds for INSERT and for reads with `key IN (...)`, which attach every listed file.
  - **Normal tables**: each batch is inserted with `INSERT INTO t (cols) SELECT ... FROM duck_copy_feed(<id>)` on the session connection. Binary input is sent as one INSERT per 1000 rows as the input is read. Inside a transaction the rows stay in the transaction; a failure rolls back every batch already written.
  - CSV options supported: `DELIMITER`, `NULL`, `HEADER`, `QUOTE`, `ESCAPE`. Quoted fields, doubled quotes, embedded newlines, CRLF and the `\.` end marker are handled. Values of int2/4/8, float4/8, bool and bit(1) are converted in the endpoint; other types are passed as text and cast by DuckDB. Client encoding and database encoding must be UTF8.
  - Bad rows (wrong field count, values that cannot be converted) fail the COPY with a DuckDB error message, and the transaction is rolled back.
  - Other options (`FORCE_QUOTE`, `FORCE_NOT_NULL`, `FORCE_NULL`, `ENCODING`, `ON_ERROR`, `DEFAULT`, `FREEZE` and others, `HEADER match`), `FORMAT text`, `COPY ... FROM 'file'`, `PROGRAM` and `WHERE` are not routed and are rejected like other utility commands.
  - At startup the endpoint removes any leftover `duck_copy_*.parquet` and `duck_copy_*.csv` files in the data directory, except files locked by a running COPY. Every abort path also removes the temporary file it created.
- Other utility commands are rejected when `duck.wtdo = on`, except transaction control, SET/SHOW, FETCH, PREPARE/EXECUTE/DEALLOCATE and EXPLAIN.

## Postgres declarative partitioning

A partition table (a `table` line with `write=partition:...`) can be declared in Postgres as a native partitioned table when `wtdo=on`. Without a declaration, every key value has its own file (`file=` with `{key}` replaced by the value), which behaves like LIST partitioning with one partition per value that Postgres creates on first use.

```sql
CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id);
CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1, 2);
CREATE TABLE readings_n PARTITION OF readings FOR VALUES IN (NULL);
CREATE TABLE readings_def PARTITION OF readings DEFAULT;
```

- **Storage.** Each leaf partition has one DuckDB file: `file=` with `{key}` replaced by the partition name. One file per value cannot hold RANGE and HASH partitions, a DEFAULT partition or a NULL partition, and `DROP TABLE` of a partition must remove exactly the rows of that partition, so a declared table keeps one file per partition. The partition name must be a valid file key (letters, digits, `_`, `-`, at most 64 characters).
- **DDL.** `CREATE TABLE ... PARTITION BY` sends the table without the `PARTITION BY` clause to DuckDB and is refused unless the table has a partition table line and is partitioned by exactly the configured `key=` column. `CREATE TABLE ... PARTITION OF` runs on Postgres only; when the parent has a DEFAULT partition, rows of the DEFAULT file that the new partition would take fail the statement with `updated partition constraint for default partition ... would be violated by some row` (SQLSTATE 23514), as in Postgres. Every drop of a partition (`DROP TABLE` of the partition or of the partitioned table, `DROP SCHEMA ... CASCADE`) is seen through the object access hook and removes the partition file after the Postgres transaction commits; a rolled back DROP keeps it, also when only a savepoint around the DROP is rolled back. `CREATE TABLE ... PARTITION OF` removes a leftover file with the new partition's name, and is refused when a partition with the same name exists in another schema (files are named after the partition only) or was dropped earlier in the same transaction. `ATTACH PARTITION`, `DETACH PARTITION`, `ALTER TABLE` and `RENAME` on a partition, multi-level partitioning (`PARTITION OF ... PARTITION BY`), several key columns and expression keys are refused with SQLSTATE 0A000. `PARTITION BY` on a replicated table (`wtdo=off`) is refused.
- **Bounds.** For every statement on a declared table (INSERT, COPY, SELECT, UPDATE, DELETE) the backend reads the partition descriptor from the relation cache and sends it with the statement (a leading byte 0x01, records separated by 0x1e, fields by 0x1f, then 0x01 and the SQL). For each leaf it holds the OID, the name, the bound (LIST values and NULL, RANGE lower and upper with MINVALUE/MAXVALUE, HASH modulus and remainder, DEFAULT) and whether the Postgres planner kept it after partition pruning. The endpoint turns the bounds into one DuckDB `CASE` expression that gives the partition of each row: LIST uses `IN` and `IS NULL`, RANGE uses `>= lower AND < upper` on non-NULL keys, everything else goes to DEFAULT, and a row with no partition fails with `no partition of relation ... found for row`, SQLSTATE 23514 and the Postgres DETAIL.
- **Collations.** The endpoint compares key values byte by byte. RANGE partitioning by a collatable key (text, varchar, char) is refused unless the key collation is `C` or `POSIX` (for example `PARTITION BY RANGE (test_id COLLATE "C")`), and a nondeterministic key collation is refused for every strategy, at `CREATE TABLE` and for every statement on such a table. Conditions in a query that compare text are evaluated by DuckDB in byte order, so write `COLLATE "C"` in them to get the same rows from Postgres and DuckDB.
- **Key types.** A key of type character(n) is refused (DuckDB keeps its trailing spaces, Postgres pads and ignores them), and so is an unconstrained `numeric` key, which DuckDB stores as DECIMAL(18,3) and which would round bounds; use varchar or text, and numeric with a precision and scale.
- **Bound text.** Bound values are written into the descriptor with `DateStyle = ISO, YMD`, `IntervalStyle = postgres`, `bytea_output = hex` and `extra_float_digits = 3` whatever the session settings, and bytea bounds become `from_hex(...)` in DuckDB. The DETAIL of a `no partition` error shows the key value as DuckDB prints it (ISO dates, hex bytea), which can differ from the session's output format. DuckDB reads a bytea literal of several hex bytes in a statement, such as `'\x0102'`, as text and stores other bytes than Postgres; this is a general limit of the SQL that duck forwards, not of partitioning.
- **HASH.** The endpoint reproduces Postgres hash partitioning exactly for `smallint`, `integer`, `bigint`, `text` and `varchar` keys: the seeded Jenkins hash (`hashint4extended`, `hashint8extended`, `hashtextextended` with the seed `0x7A5B22367996DCFD`) combined with `hash_combine64`, then `hash % modulus = remainder`. NULL keys hash to 0, as in Postgres. These functions are registered in every DuckDB instance as `duck_pg_hash_int4`, `duck_pg_hash_int8` and `duck_pg_hash_text`. Other key types are refused. Text keys hash their UTF-8 bytes, which matches Postgres for deterministic collations only.
- **Reads.** A read uses the partitions that the Postgres planner kept after pruning (plan-time pruning, so constant conditions on the key, including ranges, `IN` and `IS NULL`), and needs no `WHERE` on the key. Every kept partition file is attached read-only in a temporary DuckDB, with one view per partition (named after it) and one view for the partitioned table (the `UNION ALL` of the kept partitions). A query on a partition by name (`SELECT ... FROM readings_a`) therefore works. When the query mentions `tableoid`, every view gets a `tableoid` column holding its partition as a value of the DuckDB ENUM type `regclass`, whose values are the partition names in OID order. So `tableoid::regclass` prints the partition name, `tableoid = 'readings_a'::regclass` filters, and ordering by it follows OIDs, as in Postgres. `*` over a partition view gets `EXCLUDE (tableoid)` (through `json_serialize_sql` and `json_deserialize_sql`), so `SELECT *, tableoid::regclass` returns the Postgres columns. A bare `tableoid` read as an OID number is not supported (the statement fails). A partition file that an open transaction holds (the reading session's own, or another session's) cannot be attached; its rows are copied chunk by chunk into the temporary DuckDB instead, through the reading session's own transaction connection (so a transaction sees its own uncommitted writes, as in Postgres) or through a new connection that sees only committed rows. The result of a partition read is streamed: it is fetched from DuckDB chunk by chunk (each column cast to VARCHAR) and sent to the backend in batches of about 64 KB, so it is never held in memory as a whole. `INSERT ... SELECT` into a partition table with the appender writer stages the source in DuckDB temporary tables (which spill to disk under `memory_limit`) and streams the rows of each partition key into its file chunk by chunk; with the insert writer each key's rows are still read as one result, because they are turned into INSERT statements. When a read of a declared table fails in DuckDB, or its result cannot be converted, the statement fails instead of falling back to the empty Postgres table.
- **UPDATE and DELETE** touch the partitions kept after pruning and need no `WHERE` on the key. An UPDATE that changes the key moves the rows to the partition of their new key (row movement). The statement first computes the new rows and deletes the old rows in every file, then inserts the new rows into their target files, so a moved row is never updated twice (before this, a row moved into a file that the statement had not processed yet was updated a second time, in declared and undeclared tables alike). A row with no target partition fails the whole statement with the Postgres error. The statement runs on each partition file separately, so a subquery in SET, WHERE or RETURNING that reads a partition table would only see the rows of the file being changed; such statements (on declared and undeclared tables) are refused with SQLSTATE 0A000 (`cannot read a partition table in a subquery`). Compute the value first, or use a constant.
- **Atomicity.** Every file touched by a statement stays open until all its writes succeed; any failure (no partition, a constraint, a DuckDB error) rolls back every file, so nothing is written. Each file is a separate DuckDB database, so the final commits are one per file; if a commit fails after others succeeded, the statement reports the files already committed and rolls back every file after the failing one, for INSERT, INSERT ... SELECT, COPY, UPDATE and DELETE alike, so no later statement can commit their rows. Inside a Postgres transaction the files are committed at `PRE_COMMIT` in the same way.
- **Direct endpoint clients.** `CREATE TABLE ... PARTITION BY` records the table in `_duck_pg_partitioned` in the main DuckDB file (and `DROP TABLE` removes it), in the same DuckDB transaction as the DDL. A statement or COPY on such a table that arrives without a partition descriptor, that is from a direct endpoint client and not from Postgres, is refused, because its rows would skip the partition bounds. Tables declared before this check existed are not recorded.
- **Catalogs.** `pg_partitioned_table`, `pg_inherits`, `pg_class.relpartbound`, `\d+` and `pg_partition_tree` are the real Postgres catalogs. The Postgres partitions hold no rows.

## Postgres-side transactions

- Each backend holds one endpoint connection, opened lazily.
- The first write in a Postgres transaction sends `BEGIN` to DuckDB.
- `PRE_COMMIT`: sends `COMMIT`. If that fails, Postgres aborts.
- `ABORT`: sends `ROLLBACK`.
- `PREPARE TRANSACTION` is blocked when DuckDB writes are involved.
- Errors that the endpoint marks as Postgres errors (a leading byte 0x02, a 5-character SQLSTATE, the message, and an optional DETAIL after byte 0x1f) are raised with that SQLSTATE, message and DETAIL, without the `duck:` prefix.
- An aborted subtransaction after DuckDB writes marks the transaction as failed, so the commit fails. This is a conservative choice because DuckDB has no savepoints.

## SQL endpoint (`src/common/`)

- Frame protocol: `kind (1 byte) + length u32 big-endian + payload`.
- The server closes connections from other users. Otherwise it sends `O` on connect. The client then sends `Q` (statement) and receives `H` (column names), `R` (each row), then `C` (tag) or `E` (error). COPY uses the `P`, `D` and `F` frames described above.
- Each client has its own `duckdb_connection`. The mutex is held only while a command runs, not across requests.
- Only one statement per request. `BEGIN`, `COMMIT` and `ROLLBACK` are handled per session. If a client disconnects in the middle of a transaction, the server rolls it back.
- Statements that could change encryption or attach state are rejected from clients: ATTACH, DETACH, USE, `PRAGMA add_parquet_key`, and SET/RESET of `temp_file_encryption` and `temp_directory`.
- The socket is not reachable over the network. Access is limited by file mode 0600 and the same-uid check. There is no TLS because there is no TCP.
- The socket path is `<database file>.sock`. The database file path must be at most 102 bytes, because the server accepts at most 107 bytes of socket path. A longer path disables the endpoint only; replication keeps running and the log says so.
- The socket is created when the replicator starts and removed when it stops. A stale socket left by a crash is replaced at start. A regular file at the socket path is never deleted: the endpoint is not started and the log says so.
- `duck.sql_listen`, `duck.token_file` and `listen=` in `duck.databases_file` are removed. Setting them only logs a WARNING at server start; nothing listens on TCP.

## Encryption at rest

- Each database has a random 32-byte key. The replicator worker generates it with `pg_strong_random` the first time it starts for that database, and stores it as a hex string in `duck.encryption_key(k text)` in that same database. The table has no primary key and is revoked from PUBLIC. The worker checks that the schema `duck` and the table are owned by the worker's role and that the table is a plain table; otherwise it refuses to start.
- The key is never written to a file and never appears in the Postgres log: the bootstrap connection turns off statement and parameter logging, and only SQLSTATE codes are logged on failure.
- The key is passed to Zig through `duck_replicator_run`. Each DuckDB file is opened by creating a `:memory:` instance, attaching the file as `duckfile` with `ENCRYPTION_KEY`, and running `USE duckfile` on every connection (`connectFile`).
- Temporary Parquet files use `PRAGMA add_parquet_key` with the footer key `duck_temp` (the raw key bytes, base64-encoded), and `ENCRYPTION_CONFIG` on write and read.
- `temp_file_encryption` is on whenever a key is set, so DuckDB spill files are encrypted too.
- Legacy plaintext files: when attaching with the key fails with "A key is explicitly specified, but database ... is not encrypted", the file is attached again without a key. Legacy files stay plaintext.
- Errors from ATTACH are replaced by a fixed message for clients. The detailed error goes only to the server log, with any text that shares a key fragment withheld.
- Superusers and the replicator role can still read `duck.encryption_key` through SQL. Anyone who can read the PGDATA directory can also read the key.

## Testing

Each test creates its own Postgres cluster in a temporary directory, loads `libduck.so` through a symlink, and checks the results by comparing checksums between Postgres and the endpoint. Shared helpers are in `test/framework/cluster.zig`. End-to-end tests are in `test/e2e/*.zig` (run with `zig build e2e`), and benchmarks are in `test/perf/*.zig` (run with `zig build perf`; sizes are set by environment variables).

| Test | Checks |
|---|---|
| `converges` | Snapshot and streaming writes mixing `appender` and `sql` match Postgres |
| `appender_update_delete` | The `appender` writer applies UPDATE and DELETE, and DuckDB matches Postgres |
| `grant_under_duckdb_only` | GRANT, REVOKE and role commands run on Postgres when wtdo is on, and do not reach DuckDB |
| `kill_resume` | Killing the worker during writes: Postgres recovers and DuckDB matches again |
| `endpoint_guards` | Socket mode 0600, multiple statements, transactions do not leak between sessions |
| `read_routing` | SELECT goes through DuckDB; catalog tables and tables not replicated are read from Postgres |
| `duckdb_only` | INSERT, UPDATE, DELETE and DDL are forwarded to DuckDB; the Postgres heap stays empty |
| `wtdo_alias` | The deprecated `duck.duckdb_only` still turns wtdo on, logs one WARNING at start and one per reload, is hidden from `SHOW ALL`, and keeps wtdo on while `duck.wtdo = off`; `only=` in `duck.databases_file` works like `wtdo=`, and a line where the two disagree is skipped |
| `duckdb_txn` | ROLLBACK and errors inside a transaction undo both DML and DDL |
| `ddl_wal` | DDL through WAL is applied correctly; tables outside `duck.tables` are filtered out |
| `copy_csv_duckdb_only` | CSV COPY (default, HEADER, custom DELIMITER and NULL) into DuckDB under wtdo; values match the Postgres source |
| `copy_partition` | Binary and CSV COPY into partition tables writes the right file per `test_id`, the main table gets no rows, tag `COPY n`, COPY inside BEGIN is rejected, reads through Postgres match the endpoint |
| `copy_partition_batches` | Large partition COPY split across batches and files; per-file counts and sums are correct; NULL keys are rejected and leave no temporary files |
| `partition_pg_null_key` | A NULL partition key in INSERT, INSERT ... SELECT, UPDATE, a transaction and COPY fails with the same message, DETAIL and SQLSTATE as a Postgres LIST partitioned table without a NULL or DEFAULT partition |
| `copy_csv_bad_row` | CSV COPY with a bad row is rejected by DuckDB, row count does not change, unsupported options are blocked |
| `copy_csv_dialects` | CRLF, `ESCAPE '\'`, `QUOTE ''''`, quoted and unquoted NULL, and a 2 MB quoted field across several chunks |
| `copy_nonpartition_batches` | 50 000 rows in binary and CSV into a normal table; failure after 14 batches rolls back everything; client ROLLBACK and COMMIT around COPY; truncated binary input |
| `copy_leftover_cleanup` | Leftover `duck_copy_*` files are removed at startup, a locked file is kept, and an aborted COPY leaves no files |
| `copy_encryption_at_rest` | New files are not readable as plaintext and need the key; legacy plaintext files still work; the key row is protected |
| `encryption_key_bootstrap` | The key never reaches the Postgres log; a squatted `duck` schema or table is refused |
| `endpoint_forbidden_statements` | ATTACH, DETACH, USE and `PRAGMA add_parquet_key` are rejected from clients; normal statements still work |
| `endpoint_socket_limits` | A 102-byte database path works; a too-long socket path keeps replication running; a regular file at the socket path is kept; removed settings warn once at start and not on reload; `waitListening` and `waitSlot` fail on timeout |
| `partition_pg_list` | A Postgres LIST partitioned table (several values per partition, a NULL partition, DEFAULT added later) gives the same tags, errors, rows, `tableoid::regclass`, `pg_inherits` and `pg_partitioned_table` as the same table in plain Postgres; reads of a partition by name; UPDATE and DELETE without a key condition; the DEFAULT check of `CREATE TABLE ... PARTITION OF`; DROP of a partition removes its file only on commit |
| `partition_pg_range` | RANGE bounds: MINVALUE, MAXVALUE, FROM inclusive, TO exclusive, gaps, NULL, DEFAULT, integer and timestamp keys, the same rows as Postgres; a read pruned by Postgres never opens the file of a pruned partition |
| `partition_pg_hash` | HASH partitions with mixed moduli and a missing remainder put every integer, bigint and text row in the same partition as Postgres (`tableoid` compared row by row), and a row in the missing remainder fails like Postgres |
| `partition_pg_row_move` | UPDATE of the key moves rows between LIST and RANGE partition files with the same tags, rows and `tableoid` as Postgres; a row moved into a later file is not updated twice; a move with no target partition, or onto an existing primary key, changes nothing in any file; ROLLBACK undoes a move |
| `partition_pg_unsupported` | A wrong key column, multi-column or expression keys, PARTITION BY without a table line, multi-level partitioning, partition names that cannot be file names, DETACH PARTITION, ALTER/RENAME of a partition, DROP of a partition with other tables and INSERT into a partition by name are refused with a clear error and leave no rows or catalog entries behind |
| `partition_pg_identifiers` | Column names containing `"` are quoted everywhere (replicator DDL, partition reads, the DEFAULT check), so a table owner without superuser rights cannot read server files through them; the temporary read DuckDBs run with `enable_external_access = false` and a locked configuration |
| `partition_concurrent_writers` | 8 concurrent sessions writing and reading a partition table that is `wtdo=on` on its own table line: no crash, every row kept |
| `partition_pg_drop_savepoint` | DROP TABLE of a partition undone by ROLLBACK TO SAVEPOINT (also through a released inner savepoint) keeps its file and rows; a DROP in a released savepoint removes the file at commit; DO blocks are refused in a wtdo database |
| `partition_pg_files` | DROP SCHEMA ... CASCADE and DROP TABLE of the partitioned table remove the partition files; a new partition never shows rows of a leftover file with its name; a partition name already used by a partition in another schema, or dropped earlier in the same transaction, is refused |
| `partition_pg_text_range` | RANGE partitioning by a text key with a collation other than C or POSIX is refused; with `COLLATE "C"` on the key, rows, `tableoid` and pruned reads match Postgres |
| `partition_pg_dml_subquery` | UPDATE and DELETE that read a partition table (the same table, a partition by name, another partition table) in a subquery of SET, WHERE or RETURNING are refused with SQLSTATE 0A000 and change nothing; qualified column references still work |
| `partition_pg_key_types` | timestamptz and bytea bounds route like Postgres under `DateStyle = 'SQL, DMY'`, another TimeZone and `bytea_output = 'escape'`; character(n) and unconstrained numeric keys are refused; numeric(12, 4) bounds that differ in the fourth decimal route like Postgres |
| `partition_pg_direct` | Direct endpoint clients cannot INSERT, SELECT or DELETE a table that is partitioned in Postgres (no file is created for a value without a partition); undeclared partition tables still work directly; a table created again without PARTITION BY is no longer blocked |
| `partition_commit_failure` | With a test-hook build (`-Dtest_hooks=true`, `DUCK_TEST_FAIL_COMMIT`), a commit failure on the second of three files in INSERT and COPY reports the file, keeps the first commit and rolls back the third, so a later write to the third file does not commit the failed rows |
| `partition_txn_reads` | Inside a transaction, reads of declared and undeclared partition tables see the transaction's own INSERT and UPDATE; while another session holds a write transaction on a partition file, other sessions read the committed rows of every partition |
| `partition_large_read` | With `duck.memory_limit = '64MB'`, a read of 1,000,000 rows of about 200 bytes from two partitions returns every row, and the worker's peak memory grows by less than 120 MB while it sends a result of about 190 MB |
| `partition_large_read` (INSERT ... SELECT) | With `duck.memory_limit = '64MB'`, an `INSERT ... SELECT` of 2,000,000 rows of about 200 bytes into two partitions writes every row, and the worker's peak memory grows by less than 300 MB (each DuckDB instance involved, the main file and one per partition file, may use up to its own limit) while it writes about 380 MB; before the rows were streamed it grew by about the size of the input |
| `partition_multi_key_read` | Queries that need rows from several partition keys (IN, GROUP BY, ORDER BY LIMIT, UNION, self-join, subqueries) match Postgres; queries that cannot be routed are rejected with a partition error |
| `stream_retry` | A stream error is retried by the worker and the endpoint keeps serving |

## Current limitations

- SQL syntax is not translated between Postgres and DuckDB.
- DDL filtering uses table names only, without schema.
- The endpoint runs in the same worker as the replicator. Stopping the stream cannot be separated from the endpoint yet.
- No TLS for the endpoint.
- Reads through DuckDB can lag behind Postgres by the replication delay.
- The non-partition binary COPY path has no benchmark. Partition COPY was measured with 10M to 25M rows; the peak memory in the load phase grows with the number of rows.
- The key is stored in the database itself, so anyone who can read the database's files, or who has superuser rights, can read it.
