#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
STREAM=${STREAM:-1000000}
WAIT_S=${WAIT_S:-600}

cluster_init "duck.tables = 'readings:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE readings(id bigint PRIMARY KEY, device int, value double precision, ts timestamptz, note text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings" >/dev/null

for ((t = 0; t < WAIT_S; t++)); do
  [ "$(q "SELECT count(*) FROM readings" 2>/dev/null | sed -n 2p)" = "0" ] && break
  sleep 1
done

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(PSQL $DBNAME "SHOW duck.duckdb_only")" = "on" ] || cluster_fail "không bật được duck.duckdb_only"

CSV=$WORK/stream.csv
awk -v hi=$STREAM 'BEGIN {
  for (i = 1; i <= hi; i++)
    printf "%d,%d,%.1f,2026-12-07 00:00:00+00,stream\n", i, i % 1000, i * 0.5
}' > "$CSV"

START_MS=$(date +%s%3N)
TAG=$(psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d $DBNAME -At -v ON_ERROR_STOP=1 -c "\\copy readings (id, device, value, ts, note) FROM '$CSV' WITH (FORMAT csv)" 2>&1) \
  || cluster_fail "COPY CSV vào DuckDB lỗi: $TAG"
END_MS=$(date +%s%3N)
[ "$TAG" = "COPY $STREAM" ] || cluster_fail "command tag sai: '$TAG'"

GOT=$(q "SELECT count(*) AS n FROM readings" | sed -n 2p)
[ "$GOT" = "$STREAM" ] || cluster_fail "DuckDB đếm $GOT, mong đợi $STREAM"
DK_SUM=$(q "SELECT sum(id) FROM readings" | sed -n 2p)
[ "$DK_SUM" = "$((STREAM * (STREAM + 1) / 2))" ] || cluster_fail "tổng id DuckDB $DK_SUM sai"
PG_COUNT=$(PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) FROM readings")
[ "$PG_COUNT" = "0" ] || cluster_fail "Postgres nhận dữ liệu dù duckdb_only bật: $PG_COUNT"

MS=$((END_MS - START_MS))
RATE=$(( STREAM * 1000 / (MS > 0 ? MS : 1) ))
echo "PERF COPY CSV vào DuckDB (duckdb_only): $STREAM dòng trong ${MS} ms, khoảng ${RATE} dòng/s (đầu-cuối, \\copy tới khi DuckDB commit)"
echo "PASS: COPY CSV duckdb_only khớp số dòng và tổng id, Postgres không nhận dữ liệu"
