#!/bin/bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DUCKD=${DUCKD:-$ROOT/zig-out/bin/duckd}
PGDB=${PGDB:-p0_bench}
PUB=p_sql_test
SLOT=duckd_sql_test
ORDERS_BASE=${ORDERS_BASE:-300000}
READINGS_BASE=${READINGS_BASE:-300000}
ROUNDS=${ROUNDS:-10}
SLEEP=${SLEEP:-1}
TIMEOUT=${TIMEOUT:-600}
WORK=$(mktemp -d)
DBFILE=$WORK/replica.duckdb
LOG1=$WORK/run1.log
LOG2=$WORK/run2.log
CONN="host=/var/run/postgresql dbname=$PGDB"
SPEC="readings:appender,orders:sql"

PSQL() { sudo -n -u postgres psql -d "$PGDB" -Atq -v ON_ERROR_STOP=1 -c "$1"; }
PSQLF() { sudo -n -u postgres psql -d "$PGDB" -Atq -v ON_ERROR_STOP=1 -f "$1"; }
fail() { echo "FAIL: $*"; echo "log: $WORK"; exit 1; }

[ -x "$DUCKD" ] || fail "không thấy $DUCKD, chạy zig build trước"

if [ -z "$(sudo -n -u postgres psql -d postgres -Atq -c "SELECT 1 FROM pg_database WHERE datname = '$PGDB'")" ]; then
  sudo -n -u postgres psql -d postgres -Atq -c "CREATE DATABASE $PGDB" >/dev/null
fi
PSQL "CREATE TABLE IF NOT EXISTS readings(device_id int4 NOT NULL, sensor_id int2 NOT NULL, ts timestamptz NOT NULL, value float8, quality int2, note text, PRIMARY KEY(device_id, sensor_id, ts))" >/dev/null
PSQL "CREATE TABLE IF NOT EXISTS orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)" >/dev/null
PSQL "DROP PUBLICATION IF EXISTS $PUB" >/dev/null
PSQL "CREATE PUBLICATION $PUB FOR TABLE readings, orders" >/dev/null
PSQL "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '$SLOT'" >/dev/null || fail "không xóa được slot cũ"
PSQL "TRUNCATE readings, orders" >/dev/null

PSQL "INSERT INTO orders SELECT g, 'c' || (g % 100), (g % 1000)::float8, 'new', timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), false FROM generate_series(1, $ORDERS_BASE) g" >/dev/null
PSQL "INSERT INTO readings SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, CASE WHEN g % 10 = 0 THEN NULL ELSE 'n' || g END FROM generate_series(1, $READINGS_BASE) g" >/dev/null

workload() {
  local r lo_o lo_u lo_d lo_r
  local next_o=$((ORDERS_BASE + 1))
  local next_r=$((READINGS_BASE + 1))
  for ((r = 0; r < ROUNDS; r++)); do
    lo_u=$((1 + r * 5000))
    lo_d=$((200001 + r * 1000))
    lo_r=$next_r
    lo_o=$next_o
    next_o=$((next_o + 10000))
    next_r=$((next_r + 10000))
    local sql="BEGIN;
INSERT INTO orders SELECT g, 'c' || (g % 100), (g % 1000)::float8, 'new', timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), false FROM generate_series($lo_o, $((lo_o + 9999))) g;
UPDATE orders SET status = 'paid', amount = amount + 1, paid = true, updated_at = timestamptz '2026-12-08 00:00:00+00' + ($r * interval '1 second') WHERE id BETWEEN $lo_u AND $((lo_u + 4999));
DELETE FROM orders WHERE id BETWEEN $lo_d AND $((lo_d + 999));
INSERT INTO readings SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, CASE WHEN g % 10 = 0 THEN NULL ELSE 'n' || g END FROM generate_series($lo_r, $((lo_r + 9999))) g;
"
    if [ $r -eq $((ROUNDS - 1)) ]; then
      sql+="SELECT pg_current_wal_insert_lsn();
"
    fi
    sql+="COMMIT;"
    PSQL "$sql" | tail -n 1 > "$WORK/last_lsn.$r"
  done
}

PG_ORDERS="SELECT concat_ws('|', count(*), sum(id), floor(sum(amount))::numeric, count(*) FILTER (WHERE paid), sum((extract(epoch from updated_at) * 1000)::numeric)::numeric(30,0)) FROM orders"
DK_ORDERS="SELECT concat_ws('|', count(*), sum(id), CAST(floor(sum(amount)) AS HUGEINT), count(*) FILTER (WHERE paid), CAST(sum(epoch_ms(updated_at)) AS HUGEINT)) FROM orders"
PG_READINGS="SELECT concat_ws('|', count(*), sum(device_id), count(note), floor(sum(value))::numeric, sum((extract(epoch from ts) * 1000)::numeric)::numeric(30,0)) FROM readings"
DK_READINGS="SELECT concat_ws('|', count(*), sum(device_id), count(note), CAST(floor(sum(value)) AS HUGEINT), CAST(sum(epoch_ms(ts)) AS HUGEINT)) FROM readings"

"$DUCKD" conn="$CONN" slot=$SLOT pub=$PUB tables="$SPEC" db="$DBFILE" group=50000 > "$LOG1" 2>&1 &
DPID=$!
sleep 0.5
workload &
WPID=$!
sleep "$SLEEP"
kill -9 "$DPID" 2>/dev/null || fail "duckd đã thoát trước khi kill: $(cat "$LOG1")"
wait "$DPID" 2>/dev/null || true
wait "$WPID" || fail "workload lỗi"
LAST_LSN=$(cat "$WORK/last_lsn.$((ROUNDS - 1))")
echo "workload xong: $ROUNDS vòng, endpos=$LAST_LSN"

set +e
timeout "$TIMEOUT" "$DUCKD" conn="$CONN" slot=$SLOT pub=$PUB tables="$SPEC" db="$DBFILE" group=50000 endpos="$LAST_LSN" > "$LOG2" 2>&1
RC=$?
set -e
[ $RC -eq 0 ] || fail "lần chạy tiếp tục thoát mã $RC (124 = quá thời gian): $(cat "$LOG2")"
cat "$LOG2"

PG_O=$(PSQL "$PG_ORDERS")
DK_O=$(duckdb -noheader -csv "$DBFILE" "$DK_ORDERS" | tail -n 1)
[ "$PG_O" = "$DK_O" ] || fail "orders lệch: postgres=$PG_O duckdb=$DK_O"
PG_R=$(PSQL "$PG_READINGS")
DK_R=$(duckdb -noheader -csv "$DBFILE" "$DK_READINGS" | tail -n 1)
[ "$PG_R" = "$DK_R" ] || fail "readings lệch: postgres=$PG_R duckdb=$DK_R"
echo "PASS: orders=$PG_O | readings=${PG_R%%|*} dòng, khớp Postgres"
rm -rf "$WORK"
