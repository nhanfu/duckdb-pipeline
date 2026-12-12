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
| Entry and routing | `src/handlers/handlers.zig` | Shared entry point: `run` starts the replicator, `serve` picks a handler from the config (`duck.duckdb_only`) and the statement kind (read, duckonly write, reject) |
| Partition reads | `src/handlers/partread.zig` | Analyses SELECT on partition tables and runs the query on the right files |
| DuckDB-only writes | `src/handlers/duckonly_writer.zig` | Writes INSERT, UPDATE and DELETE on partition tables through the SQL endpoint when duckdb_only is on |
| COPY ingest | `src/handlers/copy_in.zig` | Parses binary and CSV COPY streams record by record and loads them into partition files or normal tables |
| SQL lexer | `src/common/sqllex.zig` | Tokenises SQL and recognises DDL for the replicator and partsink |
| Lock | `src/common/dblock.zig` | pthread mutex, held for a whole replicator group and for each endpoint command |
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
| `duck.duckdb_only` | sighup | `on`: Postgres accepts INSERT/UPDATE/DELETE/COPY from clients and forwards them to DuckDB; the rows are not stored in Postgres |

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

- **`duck.duckdb_only = off`**: the `ProcessUtility` hook writes DDL into WAL with `LogLogicalMessage` and prefix `duck_ddl`, only when the target table is in `duck.tables`. The replicator receives the message in WAL order, closes the appenders, runs the DDL in a group transaction, and marks every table to be rebuilt from the next Relation message.
- **`duck.duckdb_only = on`**: GRANT, REVOKE and role-management commands (CREATE, ALTER, DROP ROLE) run on Postgres and are not sent to DuckDB. DDL runs on DuckDB first, in the current session's transaction, and then on Postgres. Both sides are committed in `XACT_EVENT_PRE_COMMIT`. If DuckDB fails, Postgres reports the error and rolls back.

## Routing from Postgres (`ext/route.c`)

- **SELECT** (`duck.route_reads = on`): applies only to a plain `SELECT` on user tables. Not used for catalog tables, temporary tables, `FOR UPDATE`, or set-returning functions. If DuckDB fails or cannot convert the result, the query runs again on Postgres. Inside a DuckDB transaction the error is reported directly.
- **INSERT, UPDATE, DELETE, MERGE** (`duck.duckdb_only = on`): the original statement is sent to DuckDB. `RETURNING` and bind parameters are not supported.
- **COPY ... FROM STDIN** (`duck.duckdb_only = on`, the column list is required):
  - Binary and CSV data are streamed from the client to the endpoint in bounded frames. The protocol is `P` (start: target, columns, format and CSV options), `D` (data frames of about 1 MiB), `F` (finish; the endpoint answers `COPY n`) or `E` (error). No client-side temp file is written, and the whole input is never held in memory.
  - **Partition tables** (`write=partition:...`): the endpoint parses the stream incrementally, in batches of 2048 rows or 8 MB of cell data, and writes all rows into one temporary Parquet file (`duck_copy_<pid>_<n>.parquet` in the data directory). When the stream ends, the file is read back, the rows are split by partition key (there is no fixed limit on the number of keys per statement; a NULL key fails with the Postgres error `no partition of relation ... found for row`, SQLSTATE 23514) and inserted into each key's partition file, in parallel. Inside a Postgres transaction the writes go through the per-file transaction connections, so ROLLBACK undoes them. The main DuckDB table receives no rows. Every key file touched by a statement stays open until the statement (or the Postgres transaction) ends, so a statement is all-or-nothing up to the final commit; each open file costs about two file descriptors and its own DuckDB instance, so the open-file limit of the worker process (raised to its hard limit at start) and memory bound how many keys one statement can touch. The same holds for INSERT and for reads with `key IN (...)`, which attach every listed file.
  - **Normal tables**: each batch is inserted with `INSERT INTO t (cols) SELECT ... FROM duck_copy_feed(<id>)` on the session connection. Binary input is sent as one INSERT per 1000 rows as the input is read. Inside a transaction the rows stay in the transaction; a failure rolls back every batch already written.
  - CSV options supported: `DELIMITER`, `NULL`, `HEADER`, `QUOTE`, `ESCAPE`. Quoted fields, doubled quotes, embedded newlines, CRLF and the `\.` end marker are handled. Values of int2/4/8, float4/8, bool and bit(1) are converted in the endpoint; other types are passed as text and cast by DuckDB. Client encoding and database encoding must be UTF8.
  - Bad rows (wrong field count, values that cannot be converted) fail the COPY with a DuckDB error message, and the transaction is rolled back.
  - Other options (`FORCE_QUOTE`, `FORCE_NOT_NULL`, `FORCE_NULL`, `ENCODING`, `ON_ERROR`, `DEFAULT`, `FREEZE` and others, `HEADER match`), `FORMAT text`, `COPY ... FROM 'file'`, `PROGRAM` and `WHERE` are not routed and are rejected like other utility commands.
  - At startup the endpoint removes any leftover `duck_copy_*.parquet` and `duck_copy_*.csv` files in the data directory, except files locked by a running COPY. Every abort path also removes the temporary file it created.
- Other utility commands are rejected when `duck.duckdb_only = on`, except transaction control, SET/SHOW, FETCH, PREPARE/EXECUTE/DEALLOCATE and EXPLAIN.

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
| `grant_under_duckdb_only` | GRANT, REVOKE and role commands run on Postgres when `duckdb_only` is on, and do not reach DuckDB |
| `kill_resume` | Killing the worker during writes: Postgres recovers and DuckDB matches again |
| `endpoint_guards` | Socket mode 0600, multiple statements, transactions do not leak between sessions |
| `read_routing` | SELECT goes through DuckDB; catalog tables and tables not replicated are read from Postgres |
| `duckdb_only` | INSERT, UPDATE, DELETE and DDL are forwarded to DuckDB; the Postgres heap stays empty |
| `duckdb_txn` | ROLLBACK and errors inside a transaction undo both DML and DDL |
| `ddl_wal` | DDL through WAL is applied correctly; tables outside `duck.tables` are filtered out |
| `copy_csv_duckdb_only` | CSV COPY (default, HEADER, custom DELIMITER and NULL) into DuckDB under duckdb_only; values match the Postgres source |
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
