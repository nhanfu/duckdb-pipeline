# pgserver: port inventory from compat/

Status: inventory, no code moved. Each row says what `compat/` does, the test that pins it in
`test/compat/`, and what `pgserver/` does today.

`compat/` is a PostgreSQL extension (`duck_compat`) that keeps the rows of managed databases in
DuckDB. `pgserver/` is a standalone server that speaks the Postgres protocol over DuckDB. The
replication code stays in the `duck` extension (`ext/`) and is not part of this inventory.

## Protocol and session

| Area | compat | pgserver today | Test in test/compat |
|---|---|---|---|
| Simple query | via Postgres | done | all |
| Extended query (Parse, Bind, Describe, Execute, Sync) | via Postgres | not done | all (driver-level) |
| TLS | via Postgres | not done (SSLRequest answers `N`) | none |
| SCRAM-SHA-256 authentication | via Postgres | not done (cleartext token file) | none |
| Session parameters (SET, SHOW, RESET) | via Postgres | done for the Postgres names Odoo sets | none |
| Transactions: BEGIN, COMMIT, ROLLBACK, failed-block state | via Postgres | done; COMMIT after an error rolls back | savepoint, write |
| Isolation levels | enforced by Postgres | recorded, not enforced (DuckDB snapshot) | lock |

## Databases

| Area | compat | pgserver today | Test in test/compat |
|---|---|---|---|
| Several databases, each with its own file | `duckpg.databases` | done: one DuckDB file per database | database |
| CREATE DATABASE, TEMPLATE copy, DROP DATABASE | launcher hook | done (`COPY FROM DATABASE`); DROP refused while sessions are open | database |
| Survives a restart | worker restarted by launcher | not tested | database |
| `pg_database` visible from every database | Postgres catalog | only in `postgres` | dump |

## Locks and concurrency

| Area | compat | pgserver today | Test in test/compat |
|---|---|---|---|
| UPDATE and DELETE wait for rows held by another transaction | Postgres row locks | done for primary keys; 40001 after the wait | lock |
| Waits end when the holder commits or rolls back | Postgres | done | concurrent_ddl |
| FOR UPDATE, NOWAIT, SKIP LOCKED | Postgres | not done (syntax error) | lock |
| Many rows locked at once | whole table | not done (keys are read first, one by one) | lock |
| Deadlock detection | Postgres | not done (waits forever) | none |
| lock_timeout | Postgres | not done | none |

## SQL execution

| Area | compat | pgserver today | Test in test/compat |
|---|---|---|---|
| SELECT on managed tables runs in DuckDB, same rows and text as Postgres | `deparse.c` translates the parse tree | DuckDB runs the SQL as written; no translation | query |
| Queries DuckDB cannot run whole are planned by Postgres | DuckScan | not applicable | query |
| Numeric rules (scale, division, avg), jsonb, to_char, COLLATE, time zones | `deparse.c` | not done; output types differ (sum of int gives numeric) | query |
| Literals with SQL injection stay literals | `deparse.c` | DuckDB parses the text, so this is not checked yet | query |
| Writes go to DuckDB | `modify.c` | DuckDB writes | write |
| Errors use the Postgres SQLSTATE | Postgres | everything is `42000` except what is mapped | many |
| ALTER COLUMN TYPE ... USING | `schema.c` | not done | schema |

## Schema and constraints

| Area | compat | pgserver today | Test in test/compat |
|---|---|---|---|
| CREATE, ALTER, DROP TABLE keep DuckDB in step | `schema.c` | not checked | schema |
| Repair after a restart | `schema.c` | not done | schema |
| unique, foreign key, exclusion, deferred constraints | `constraint.c` | not checked (depends on DuckDB) | constraint |
| ON DELETE CASCADE, ADD COLUMN, TRUNCATE see committed rows | `constraint.c`, `schema.c` | not checked | concurrent_ddl |
| Sequences stay in Postgres | `schema.c` | DuckDB sequences; `nextval` refused on the read endpoint (node only) | schema |

## Data movement

| Area | compat | pgserver today | Test in test/compat |
|---|---|---|---|
| COPY FROM and COPY TO (file, program, WHERE) | Postgres | not done | dump |
| CREATE TABLE AS, temporary tables | Postgres | not checked | dump |
| pg_dump and pg_restore keep every row | Postgres | not done | dump |

## Not in pgserver

| Area | Where it lives |
|---|---|
| Replication to standbys, sync commit, crash and promotion | `ext/` (`duck` extension) and `node/` |
| Relay of the log to readers | `ext/` and `src/common/replsrc.zig` |

## Order of work

1. Extended query protocol: no change in SQL behaviour, needed by most drivers.
2. A minimal translation layer for the SQL Odoo sends, with the tests in `test/compat` as the
   reference. Start from the corpus recorded for Odoo `base`, `sale`, `purchase`, `stock`, `account`.
3. Catalog answers for the startup queries of Odoo, then `pg_dump`.
4. FOR UPDATE, NOWAIT, SKIP LOCKED, deadlock detection, lock timeout.
5. DDL, COPY, savepoints and constraints, each checked with the `test/compat` file that pins it.

Each step starts with a test that fails on the current server, as in the repository's rule.
