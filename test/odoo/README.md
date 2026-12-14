# Odoo 20 harness

Tools to measure how close a server comes to PostgreSQL 16 when it runs Odoo 20.
They are the first step of the plan for a DuckDB-backed server that replaces
PostgreSQL for Odoo: they record what Odoo really sends to PostgreSQL, replay it
against another server and compare the answers, and give baseline numbers to
compare performance against. Nothing here changes the extension or the server.

| File | What it does |
|---|---|
| `odoo.lock` | The Odoo commit (20.0) and PostgreSQL major version the harness targets |
| `setup.sh` | Clones Odoo at that commit and builds a virtualenv from Odoo's `requirements.txt` |
| `pgcluster.py` | Throwaway PostgreSQL 16 clusters on a Unix socket, with a CSV log of every statement when capturing |
| `capture.py` | Runs `odoo-bin -i ...` (and tests) on an empty database and writes the SQL corpus |
| `corpus.py` | Builds a corpus from a CSV log, and summarizes one (`stats`) |
| `replay.py` | Replays a corpus on a reference server and a candidate, and reports every difference |
| `bench.py` | Baseline benchmarks: install time, SQL latency, HTTP load with 1/4/16 users, analytics |

Generated files go to `.work/` and `out/`, which git ignores.

## Setup

```sh
sudo apt-get install postgresql-16 libpq-dev libldap2-dev libsasl2-dev python3-dev build-essential
test/odoo/setup.sh          # Odoo in test/odoo/.work/odoo, Python in test/odoo/.work/venv
```

`PG_BIN` points to the PostgreSQL binaries (default `/usr/lib/postgresql/16/bin`).
`initdb` and `postgres` refuse to run as root, so under root the clusters run as
`PG_RUN_AS` (default `postgres`).

All scripts run with the virtualenv's Python, which has `psycopg2`:

```sh
PY=test/odoo/.work/venv/bin/python
```

## Capture a corpus

```sh
$PY test/odoo/capture.py --out test/odoo/out/base -i base
$PY test/odoo/capture.py --out test/odoo/out/base-tests -i base --test-tags /base
$PY test/odoo/capture.py --out test/odoo/out/apps -i sale_management,account,stock,mail,website
```

Each run starts a new cluster with `log_statement = all`, creates the database
the way Odoo does (`ENCODING 'unicode' LC_COLLATE 'C' TEMPLATE template0`), runs
Odoo, and writes:

- `corpus.jsonl.gz`: one JSON line per statement, in the order the server logged
  them, with the session it came from and the SQLSTATE if it failed.
- `manifest.json`: Odoo commit, PostgreSQL version, Odoo's exit code and test
  summary, and corpus statistics (statement kinds, SQLSTATEs, and how often each
  feature the plan tracks appears: savepoints, `FOR UPDATE`, advisory locks, jsonb...).
- `odoo.log`.

Odoo sends every statement as one simple-protocol query with its parameters
already inlined, so the logged text is exactly what ran. Two kinds can't be
replayed and are counted as skipped: `COPY ... FROM STDIN` (the rows are not in
the log) and extended-protocol executes.

```sh
python3 test/odoo/corpus.py stats test/odoo/out/base/corpus.jsonl.gz
```

## Replay and compare

Check that a corpus replays faithfully on PostgreSQL 16 (every statement fails
or succeeds as it did during the capture):

```sh
$PY test/odoo/replay.py test/odoo/out/base/corpus.jsonl.gz \
    --ref "host=/tmp/ref/sock port=5499" --report test/odoo/out/base/self.json
```

Compare a candidate server with PostgreSQL 16:

```sh
$PY test/odoo/replay.py test/odoo/out/base/corpus.jsonl.gz \
    --ref "host=/tmp/ref/sock port=5499" --cand "host=/tmp/cand/sock port=5498" \
    --report test/odoo/out/base/diff.json
```

Both servers get a fresh database. Each corpus session gets its own connection
on each server, and statements run in the captured order, first on the
reference and then on the candidate. For each statement the replay compares the
SQLSTATE, the command tag, the row count and the rows. To keep the comparison
about behaviour rather than timing:

- time, timestamp and interval values only have to agree on being NULL or not
  (`--strict-time` compares them too);
- statements that call `now()`, `random()`, `pg_backend_pid()` and the like only
  have to agree on tag and row count;
- rows of a statement without `ORDER BY` are compared as a multiset.
- rows that come back in another order under `ORDER BY` are counted apart as
  `order_only` and don't fail the run: rows that tie on the sort keys may come
  in any order, and PostgreSQL itself varies between runs (`--strict-order`
  counts them as differences).

The report lists the first `--max-diffs` differences with both answers. The exit
code is 1 when there is any difference, so the replay can gate a CI job.

## Benchmarks

```sh
$PY test/odoo/bench.py --out test/odoo/out/bench-pg16.json
$PY test/odoo/bench.py --out test/odoo/out/bench-pg16-10m.json --reuse-cluster --skip install,sql,http --lines 10000000
$PY test/odoo/bench.py --compare test/odoo/out/bench-pg16.json test/odoo/out/bench-cand.json
```

| Part | Measures |
|---|---|
| `install` | Wall time of `odoo-bin -i sale_management,account` on an empty database |
| `sql` | p50/p95/p99 of a primary-key lookup, a one-row `UPDATE` + `COMMIT`, and an Odoo-shaped transaction of 20 `UPDATE`s and one `INSERT ... RETURNING`, all in `REPEATABLE READ` |
| `http` | Odoo with `--workers 4`, 1, 4 and 16 users for 60 s each: log in, list 80 partners like the web client, then create and confirm a sale order, invoice it and post the invoice. Requests per second, latency per step, errors |
| `analytics` | A pivot of posted journal items by account and month, as plain SQL and through `formatted_read_group`, after copying lines up to `--lines` rows |

By default the benchmark starts its own PostgreSQL 16 cluster with `fsync` on;
`--reuse-cluster` keeps the cluster and database of the last run, so a later run
can skip the install. Results are saved after each part.
`--db-host/--db-port/--db-user` measure another server instead, which is how the
DuckDB-backed server will be compared. `--compare` prints each metric of two
result files side by side with their ratio.

The targets in the plan are: OLTP p95 no more than 3 times PostgreSQL 16, and
analytics on 10 million rows at least 5 times faster.
