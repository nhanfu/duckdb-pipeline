#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'orders:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE orders(id bigint, customer text, amount double precision)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE orders" >/dev/null
PSQL $DBNAME "INSERT INTO orders SELECT g, 'c', g::float8 FROM generate_series(1, $BASE) g" >/dev/null
"$PG_BIN/pg_ctl" -D "$D" -m fast -w stop >/dev/null
printf '%s\n' "duck.duckdb_only = on" "duck.database = 'duck_test'" >> "$D/postgresql.conf"
"$PG_BIN/pg_ctl" -D "$D" -l "$PG_LOG" -w start >/dev/null || cluster_fail "không khởi động lại được với duckdb_only"

for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) AS n FROM orders" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot không vào DuckDB khi duckdb_only bật: '$COUNT' / $BASE"

PSQL $DBNAME "INSERT INTO orders VALUES (9000001, 'api', 1)" >/dev/null
[ "$(PSQL $DBNAME "SELECT count(*) FROM orders")" = "$BASE" ] || cluster_fail "INSERT với duckdb_only bật vẫn vào Postgres"
[ "$(q "SELECT count(*) AS n FROM orders" | sed -n 2p)" = "$((BASE + 1))" ] || cluster_fail "INSERT với duckdb_only bật không vào DuckDB"

cluster_stop
echo "PASS: snapshot chạy đúng khi duckdb_only bật, ghi sau đó đi vào DuckDB"
