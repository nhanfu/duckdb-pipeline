#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'readings:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE readings(device_id int4 NOT NULL, sensor_id int2 NOT NULL, ts timestamptz NOT NULL, value float8, quality int2, note text, PRIMARY KEY(device_id, sensor_id, ts))" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT g, 0, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, 0, 'base' FROM generate_series(1, $BASE) g" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  n=$(q "SELECT count(*) FROM readings" 2>/dev/null | sed -n 2p || true)
  [ "${n:-0}" = "$BASE" ] && break
  sleep 1
done
[ "${n:-0}" = "$BASE" ] || cluster_fail "snapshot chưa vào DuckDB đủ $BASE dòng (đang $n)"

PSQL $DBNAME "UPDATE readings SET note = 'bị sửa' WHERE device_id = 1" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  grep -q "thông điệp U chưa hỗ trợ" "$PG_LOG" && break
  sleep 1
done
grep -q "thông điệp U chưa hỗ trợ" "$PG_LOG" || cluster_fail "log không có thông báo từ chối UPDATE: $(tail -n 5 "$PG_LOG")"

cluster_stop
COUNT=$(duckdb -noheader -csv "$DBFILE" "SELECT count(*) FROM readings" | tail -n 1)
[ "$COUNT" = "$BASE" ] || cluster_fail "số dòng DuckDB $COUNT khác $BASE"
echo "PASS: bảng appender từ chối UPDATE, DuckDB giữ nguyên $BASE dòng"
