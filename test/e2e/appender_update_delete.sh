#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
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

PSQL $DBNAME "UPDATE readings SET note = 'bị sửa' WHERE device_id <= 10" >/dev/null
PSQL $DBNAME "DELETE FROM readings WHERE device_id BETWEEN 11 AND 20" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT g, 1, timestamptz '2026-12-08 00:00:00+00' + (g * interval '1 millisecond'), g, 1, 'mới' FROM generate_series(5001, 5005) g" >/dev/null

WANT=$((BASE - 10 + 5))
for ((t = 0; t < TIMEOUT_S; t++)); do
  done_lsn=$(PSQL $DBNAME "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) FROM pg_replication_slots WHERE slot_name = 'duck_ext_slot'" 2>/dev/null || true)
  [ "$done_lsn" = "t" ] && break
  sleep 1
done
[ "$done_lsn" = "t" ] || cluster_fail "replicator chưa flush hết WAL: $(tail -n 5 "$PG_LOG")"

cluster_stop
COUNT=$(duckdb -noheader -csv "$DBFILE" "SELECT count(*) FROM readings" | tail -n 1)
[ "$COUNT" = "$WANT" ] || cluster_fail "số dòng DuckDB $COUNT khác $WANT"
UPD=$(duckdb -noheader -csv "$DBFILE" "SELECT count(*) FROM readings WHERE note = 'bị sửa'" | tail -n 1)
[ "$UPD" = "10" ] || cluster_fail "số dòng đã UPDATE $UPD khác 10"
DEL=$(duckdb -noheader -csv "$DBFILE" "SELECT count(*) FROM readings WHERE device_id BETWEEN 11 AND 20" | tail -n 1)
[ "$DEL" = "0" ] || cluster_fail "còn $DEL dòng chưa bị DELETE"
echo "PASS: bảng appender áp dụng UPDATE và DELETE, DuckDB khớp $WANT dòng"
