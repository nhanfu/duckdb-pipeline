#!/bin/bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DUCKD=${DUCKD:-$ROOT/zig-out/bin/duckd}
PGDB=${PGDB:-p0_bench}
PUB=p0_pub
TABLE=readings
SLOT=duckd_slot
BASE=${BASE:-1000000}
WRITE=${WRITE:-1000000}
GROUP=${GROUP:-200000}
SLEEP=${SLEEP:-4}
TIMEOUT=${TIMEOUT:-600}
WORK=$(mktemp -d)
DBFILE=$WORK/replica.duckdb
LOG1=$WORK/run1.log
LOG2=$WORK/run2.log
CONN="host=/var/run/postgresql dbname=$PGDB"
LAST_LSN=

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

gen_sql() {
  echo "INSERT INTO $TABLE SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, CASE WHEN g % 10 = 0 THEN NULL ELSE 'n' || g END FROM generate_series($1, $2) g"
}
write_range() {
  local lo=$1 hi=$2 s e
  for ((s = lo; s <= hi; s += 100000)); do
    e=$((s + 99999))
    [ $e -gt $hi ] && e=$hi
    if [ $e -eq $hi ]; then
      PSQL "BEGIN; $(gen_sql $s $e); SELECT pg_current_wal_insert_lsn(); COMMIT" | tail -n 1 > "$WORK/last_lsn"
    else
      PSQL "$(gen_sql $s $e)" >/dev/null
    fi
  done
}

PG_SUM="SELECT concat_ws('|', count(*), sum(device_id), count(note), floor(sum(value))::numeric, sum((extract(epoch from ts) * 1000)::numeric)::numeric(30,0)) FROM $TABLE"
DK_SUM="SELECT concat_ws('|', count(*), sum(device_id), count(note), CAST(floor(sum(value)) AS HUGEINT), CAST(sum(epoch_ms(ts)) AS HUGEINT)) FROM $TABLE"
DK_PREFIX="SELECT count(*) = 0 OR (min(value) = 1.5 AND count(*) = CAST(max(value) - 0.5 AS BIGINT) AND sum(value) * 2 = count(*) * (count(*) + 1) + count(*)) FROM $TABLE"

write_range 1 "$BASE"
echo "base: $BASE dòng trước khi duckd chạy (nằm trong snapshot)"

"$DUCKD" conn="$CONN" slot=$SLOT pub=$PUB tables=$TABLE:appender db="$DBFILE" group="$GROUP" > "$LOG1" 2>&1 &
DPID=$!
sleep 0.5
write_range $((BASE + 1)) $((BASE + WRITE)) &
WPID=$!
echo "ghi song song: $WRITE dòng, chờ ${SLEEP}s rồi kill -9 duckd (writer vẫn chạy)"
sleep "$SLEEP"
kill -9 "$DPID" 2>/dev/null || fail "duckd đã thoát trước khi kill: $(cat "$LOG1")"
wait "$DPID" 2>/dev/null || true
wait "$WPID" || fail "writer lỗi"
LAST_LSN=$(cat "$WORK/last_lsn")

PREFIX=$(duckdb -noheader -csv "$DBFILE" "$DK_PREFIX" 2>&1 | tail -n 1) || fail "không đọc được file sau kill"
echo "sau kill, DuckDB có tiền tố liên tục: $PREFIX (n=$(duckdb -noheader -csv "$DBFILE" "SELECT count(*) FROM $TABLE" | tail -n 1))"
[ "$PREFIX" = true ] || fail "DuckDB không phải tiền tố liên tục 1..n (thiếu hoặc trùng dòng)"

set +e
timeout "$TIMEOUT" "$DUCKD" conn="$CONN" slot=$SLOT pub=$PUB tables=$TABLE:appender db="$DBFILE" group="$GROUP" endpos="$LAST_LSN" > "$LOG2" 2>&1
RC=$?
set -e
[ $RC -eq 0 ] || fail "lần chạy tiếp tục thoát mã $RC (124 = quá thời gian): $(cat "$LOG2")"
cat "$LOG2"

PG=$(PSQL "$PG_SUM")
DK=$(duckdb -noheader -csv "$DBFILE" "$DK_SUM" | tail -n 1)
[ "$PG" = "$DK" ] || fail "checksum lệch: postgres=$PG duckdb=$DK"
[ "${PG%%|*}" = $((BASE + WRITE)) ] || fail "số dòng ${PG%%|*} khác $((BASE + WRITE))"
echo "PASS: $PG (khớp Postgres, $((BASE + WRITE)) dòng)"
rm -rf "$WORK"
