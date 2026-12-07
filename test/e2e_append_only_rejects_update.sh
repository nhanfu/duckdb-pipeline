#!/bin/bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DUCKD=${DUCKD:-$ROOT/zig-out/bin/duckd}
PGDB=${PGDB:-p0_bench}
PUB=p0_pub
TABLE=readings
SLOT=duckd_slot
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-30}
WORK=$(mktemp -d)
DBFILE=$WORK/replica.duckdb
LOG=$WORK/duckd.log
CONN="host=/var/run/postgresql dbname=$PGDB"

PSQL() { sudo -n -u postgres psql -d "$PGDB" -Atq -v ON_ERROR_STOP=1 -c "$1"; }
fail() { echo "FAIL: $*"; echo "log: $WORK"; exit 1; }

[ -x "$DUCKD" ] || fail "không thấy $DUCKD, chạy zig build trước"

if [ -z "$(sudo -n -u postgres psql -d postgres -Atq -c "SELECT 1 FROM pg_database WHERE datname = '$PGDB'")" ]; then
  sudo -n -u postgres psql -d postgres -Atq -c "CREATE DATABASE $PGDB" >/dev/null
fi
PSQL "CREATE TABLE IF NOT EXISTS $TABLE(device_id int4 NOT NULL, sensor_id int2 NOT NULL, ts timestamptz NOT NULL, value float8, quality int2, note text, PRIMARY KEY(device_id, sensor_id, ts))" >/dev/null
if [ -z "$(PSQL "SELECT 1 FROM pg_publication WHERE pubname = '$PUB'")" ]; then
  PSQL "CREATE PUBLICATION $PUB FOR TABLE $TABLE" >/dev/null
fi
PSQL "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '$SLOT'" >/dev/null || fail "không xóa được slot cũ"
PSQL "TRUNCATE $TABLE" >/dev/null
PSQL "INSERT INTO $TABLE SELECT g, 0, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, 0, 'base' FROM generate_series(1, $BASE) g" >/dev/null

"$DUCKD" conn="$CONN" slot=$SLOT pub=$PUB tables=$TABLE:appender db="$DBFILE" > "$LOG" 2>&1 &
DPID=$!
sleep 1
kill -0 "$DPID" 2>/dev/null || fail "duckd thoát khi khởi động: $(cat "$LOG")"

PSQL "UPDATE $TABLE SET note = 'bị sửa' WHERE device_id = 1" >/dev/null

for _ in $(seq 1 $((TIMEOUT_S * 2))); do
  kill -0 "$DPID" 2>/dev/null || break
  sleep 0.5
done
if kill -0 "$DPID" 2>/dev/null; then
  kill -9 "$DPID" 2>/dev/null || true
  fail "duckd không dừng sau UPDATE (bảng append-only phải làm nó dừng với lỗi)"
fi

RC=0
wait "$DPID" || RC=$?
[ $RC -ne 0 ] || fail "duckd thoát mã 0 dù có UPDATE"
grep -q "thông điệp U chưa hỗ trợ" "$LOG" || fail "không thấy thông báo từ chối UPDATE trong log: $(cat "$LOG")"

COUNT=$(duckdb -noheader -csv "$DBFILE" "SELECT count(*) FROM $TABLE" | tail -n 1)
[ "$COUNT" = "$BASE" ] || fail "số dòng DuckDB $COUNT khác $BASE"
echo "PASS: UPDATE bị từ chối (thoát mã $RC), DuckDB giữ nguyên $BASE dòng"
rm -rf "$WORK"
