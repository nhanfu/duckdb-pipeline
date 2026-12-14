# duck

A PostgreSQL 16 extension that syncs data into DuckDB. Data can be replicated through logical replication, or written straight into DuckDB in wtdo (write to DuckDB only) mode. DuckDB files created by the extension are encrypted at rest.

For the architecture, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). The full example configuration is in [duck.example.conf](duck.example.conf).

## Main features

- **Replication:** Postgres keeps accepting writes, and duck syncs the changes into a DuckDB file through logical replication.
- **wtdo (write to DuckDB only):** Postgres accepts INSERT/UPDATE/DELETE/COPY from clients but forwards them all to DuckDB, which does the work. Postgres does not store the rows. DDL runs on DuckDB first and then on Postgres, in the same transaction.
- **Partitioned tables:** one DuckDB file per partition key (for example `test_id`). Several tables can write into the same file.
- **Postgres declarative partitioning:** a partition table with `wtdo=on` can be declared with `PARTITION BY LIST`, `RANGE` or `HASH` on its key column and `CREATE TABLE ... PARTITION OF`; each partition gets its own DuckDB file and rows are routed, pruned and moved like Postgres. See `docs/ARCHITECTURE.md` for what is supported.
- **SQL endpoint:** a Unix socket (`<database_file>.sock`) for reading and writing DuckDB directly. Only the server's own OS user can connect.
- **Encryption at rest:** new DuckDB files and temporary Parquet files are AES-encrypted. Each database has its own random key.
- **Multiple databases:** one cluster can serve several databases, configured through a `databases.conf` file.
- **Read replicas for wtdo (duck log):** with `duck.log = on` the primary logs every change made to DuckDB, so hot standbys can replay it. See [docs/REPLICATION.md](docs/REPLICATION.md).

## Requirements

- PostgreSQL 16 (headers and `pg_config` to build the extension).
- Zig (the version used by `build.zig`).
- DuckDB (`duckdb.h` and `libduckdb.so`). The default location is `/opt/duckdb`; change it with `-Dduckdb_dir=...`.

## Build

Build `libduck.so` for PostgreSQL:

```sh
zig build ext -Dpg_include=/usr/include/postgresql/16/server
```

`-Dpg_include` points to the directory with the PostgreSQL server headers. The output is `zig-out/lib/libduck.so`.

Install it into PostgreSQL:

```sh
sudo install -m 755 zig-out/lib/libduck.so /usr/lib/postgresql/16/lib/duck.so
```

### Windows (experimental, cross-compiled)

`duck.dll` can be cross-compiled for 64-bit Windows against a MinGW-built PostgreSQL (for example the MSYS2 `ucrt64` packages `postgresql`, `gettext-runtime` and `openssl`, which provide the headers, `libpostgres.a` and `libpq.dll.a`) and the DuckDB Windows release (`duckdb.h`, `duckdb.lib`, `duckdb.dll`):

```sh
zig build ext -Dtarget=x86_64-windows-gnu \
  -Dduckdb_dir=<libduckdb-windows-amd64> \
  -Dpq_include=<ucrt64>/include \
  -Dpg_include=<ucrt64>/include/postgresql/server \
  -Dpg_lib=<ucrt64>/lib
```

The output is `zig-out/bin/duck.dll`. `zig build check-windows` only cross-compiles the Zig library and needs none of the Windows files.

Limitations on Windows:

- The SQL endpoint is not started. Its only access control on Linux is the peer uid check (`SO_PEERCRED`), and Windows has no way to identify the peer of a Unix socket, so the worker logs `SQL endpoint not started` and every statement that duck would route to DuckDB (reads under `duck.database`, `duck.wtdo` writes, wtdo tables, COPY into DuckDB) fails with `the SQL endpoint is not supported on Windows`. Replication from PostgreSQL into DuckDB still runs.
- PostgreSQL built with MSVC (the EDB installers) is not supported: an extension built with MinGW uses a different `setjmp`/`longjmp` than an MSVC server, which breaks `PG_TRY` and error handling.
- The build has only been cross-compiled; it has not been run on Windows, and the e2e tests run on Linux only.

## PostgreSQL configuration

Add to `postgresql.conf` (see `duck.example.conf` for the full sample):

```conf
shared_preload_libraries = 'duck'
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10

duck.conninfo = 'host=/var/run/postgresql dbname=app'
duck.slot = 'duck_slot'
duck.publication = 'duck_pub'
duck.database_file = '/var/lib/duck/replica.duckdb'
duck.tables = 'readings:appender,orders:appender'
```

For several databases, set `duck.databases_file` to a file with one database per line:

```conf
db=app tables=readings:appender,orders:appender wtdo=off
db=ledger tables=entries:sql,accounts:appender wtdo=on
```

Main settings:

| Setting | Meaning |
| --- | --- |
| `duck.tables` | List of `table:writer`. Writers are `appender` and `sql`. |
| `duck.wtdo` | `off`: Postgres accepts writes and duck syncs them. `on` (wtdo, write to DuckDB only): Postgres forwards every write to DuckDB and does not store the rows. |
| `duck.route_reads` | `on`: SELECT goes through DuckDB; on error or unsupported query it falls back to Postgres. |
| `duck.database_file` | DuckDB file. The SQL endpoint listens on `<database_file>.sock` (per database: `<data_dir>/<name>.duckdb.sock`). The path must be at most 102 bytes; a longer path disables the endpoint but replication continues. |
| `duck.group_rows` | Number of rows grouped into one write. |
| `duck.log` | `on`: log every change made through the SQL endpoint to `<database_file>.dlog/` so read replicas can replay it (see [docs/REPLICATION.md](docs/REPLICATION.md)). |
| `duck.sync_replicas`, `duck.sync_timeout` | With `duck.log = on`: a commit answers once this many replicas have it on disk (default 1), or after the timeout (default 10s). `duck.wait_seq()` gives read-your-writes on a replica (see [docs/REPLICATION.md](docs/REPLICATION.md)). |
| `duck.primary_conninfo` | On a hot standby with `duck.log = on`: libpq connection string to the primary. The standby copies a snapshot of the DuckDB file and replays the duck log (see [docs/REPLICATION.md](docs/REPLICATION.md)). |

`duck.sql_listen`, `duck.token_file` and `listen=` in `duck.databases_file` were removed. Setting them only logs a WARNING at server start.

`duck.duckdb_only` is the deprecated older name of `duck.wtdo`, and `only=` is the older name of `wtdo=` in `duck.databases_file`. Both still work. wtdo is on while either `duck.wtdo` or `duck.duckdb_only` is on, and `SHOW duck.wtdo` reports the value in use. When `duck.duckdb_only` is on, the server logs one WARNING at start and at each reload. A line of `duck.databases_file` that gives `wtdo=` and `only=` with different values is skipped with a WARNING.

Partitioned tables do not need a primary key. UPDATE and DELETE on a table without a key need `REPLICA IDENTITY FULL` to know the old row.

## Encryption at rest

- Each database has a random 32-byte key, generated when that database's replicator starts for the first time.
- The key is stored in table `duck.encryption_key` in that same database. The table has no primary key and is revoked from `PUBLIC`.
- The key is never written to a file and never written to the log.
- Old plaintext DuckDB files still open and keep writing as plaintext. Only new files are encrypted.
- Clients cannot run `ATTACH`, `DETACH`, `USE`, change the Parquet key, or change `temp_file_encryption` and `temp_directory` through the SQL endpoint.
- Superusers and the replicator role can still read the key table. Anyone who can read the PGDATA directory can also read the key.

## Testing

The end-to-end tests are written in Zig and need a real PostgreSQL. They use the PostgreSQL 18 headers and binaries by default:

```sh
zig build e2e -Dpg_include=/usr/include/postgresql/18/server
```

To run one test by name:

```sh
zig build e2e -Dpg_include=/usr/include/postgresql/18/server -Dtest_filter=copy_encryption
```

Benchmarks (same `-Dpg_include` parameter):

```sh
zig build perf -Dpg_include=/usr/include/postgresql/18/server
```

Tests are in `test/e2e/` and `test/perf/`. For details, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#testing).

`test/odoo/` records the SQL that Odoo 20 sends to PostgreSQL 16, replays it against another server to compare the answers, and benchmarks Odoo on PostgreSQL 16. See [test/odoo/README.md](test/odoo/README.md).

## License

The software is dual-licensed; see [LICENSE](LICENSE). Non-commercial research and education use is free. Commercial use needs a paid license.
