#!/bin/bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
LIB=$ROOT/zig-out/lib/libduck.so
CLIENT=$ROOT/test/lib/sqlclient.py
PG_BIN=${PG_BIN:-/usr/lib/postgresql/18/bin}
PGPORT=${PGPORT:-5439}
EPORT=${EPORT:-9602}
ORDERS_BASE=${ORDERS_BASE:-100000}
READINGS_BASE=${READINGS_BASE:-100000}
ROUNDS=${ROUNDS:-5}
TIMEOUT_S=${TIMEOUT_S:-240}
WORK=$(mktemp -d)
D=$WORK/pgdata
SOCK=$WORK/sock
EXTLIB=$WORK/extlib
DBNAME=duck_test
TOKEN=ext-secret-token
TOKFILE=$WORK/token
DBFILE=$WORK/replica.duckdb
PG_LOG=$WORK/pg.log

[ -f "$LIB" ] || { echo "FAIL: thiếu $LIB, chạy zig build ext trước"; exit 1; }
mkdir -p "$SOCK" "$EXTLIB"
ln -s "$LIB" "$EXTLIB/duck.so"
printf '%s\n' "$TOKEN" > "$TOKFILE"

stop_pg() { "$PG_BIN/pg_ctl" -D "$D" -m fast stop >/dev/null 2>&1 || true; }
fail() { echo "FAIL: $*"; echo "log: $WORK"; stop_pg; exit 1; }
trap stop_pg EXIT

"$PG_BIN/initdb" -D "$D" -U "$(id -un)" -E UTF8 --auth=trust >"$WORK/initdb.log" 2>&1 || fail "initdb: $(tail -5 "$WORK/initdb.log")"
cat >> "$D/postgresql.conf" <<CONF
port = $PGPORT
listen_addresses = ''
unix_socket_directories = '$SOCK'
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
shared_preload_libraries = 'duck'
dynamic_library_path = '$EXTLIB:\$libdir'
duck.conninfo = 'host=$SOCK port=$PGPORT dbname=$DBNAME'
duck.slot = 'duck_ext_slot'
duck.publication = 'duck_ext_pub'
duck.tables = 'readings:appender,orders:appender'
duck.database_file = '$DBFILE'
duck.sql_listen = '127.0.0.1:$EPORT'
duck.token_file = '$TOKFILE'
duck.group_rows = 50000
duck.route_reads = off
CONF

PSQL() { psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d "$1" -Atq -v ON_ERROR_STOP=1 -c "$2"; }
q() { python3 "$CLIENT" 127.0.0.1 "$EPORT" "$TOKEN" "$1" | sed -n 2p; }

"$PG_BIN/pg_ctl" -D "$D" -l "$PG_LOG" -w start >/dev/null || fail "không khởi động được Postgres: $(tail -5 "$PG_LOG")"
PSQL postgres "CREATE DATABASE $DBNAME" >/dev/null
PSQL $DBNAME "CREATE TABLE readings(device_id int4 NOT NULL, sensor_id int2 NOT NULL, ts timestamptz NOT NULL, value float8, quality int2, note text, PRIMARY KEY(device_id, sensor_id, ts))" >/dev/null
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings, orders" >/dev/null
PSQL $DBNAME "INSERT INTO orders SELECT g, 'c' || (g % 100), (g % 1000)::float8, 'new', timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), false FROM generate_series(1, $ORDERS_BASE) g" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, CASE WHEN g % 10 = 0 THEN NULL ELSE 'n' || g END FROM generate_series(1, $READINGS_BASE) g" >/dev/null

PG_ORDERS="SELECT concat_ws('|', count(*), sum(id), floor(sum(amount))::numeric, count(*) FILTER (WHERE paid), sum((extract(epoch from updated_at) * 1000)::numeric)::numeric(30,0)) FROM orders"
DK_ORDERS="SELECT concat_ws('|', count(*), sum(id), CAST(floor(sum(amount)) AS HUGEINT), count(*) FILTER (WHERE paid), CAST(sum(epoch_ms(updated_at)) AS HUGEINT)) FROM orders"
PG_READINGS="SELECT concat_ws('|', count(*), sum(device_id), count(note), floor(sum(value))::numeric, sum((extract(epoch from ts) * 1000)::numeric)::numeric(30,0)) FROM readings"
DK_READINGS="SELECT concat_ws('|', count(*), sum(device_id), count(note), CAST(floor(sum(value)) AS HUGEINT), CAST(sum(epoch_ms(ts)) AS HUGEINT)) FROM readings"

converge() {
  local label=$1 pg dk
  for ((t = 0; t < TIMEOUT_S; t++)); do
    pg=$(PSQL $DBNAME "$PG_ORDERS")
    dk=$(q "$DK_ORDERS" 2>/dev/null || true)
    if [ "$pg" = "$dk" ]; then
      pg=$(PSQL $DBNAME "$PG_READINGS")
      dk=$(q "$DK_READINGS" 2>/dev/null || true)
      if [ "$pg" = "$dk" ]; then echo "$label: hội tụ sau ${t}s ($pg)"; return 0; fi
    fi
    sleep 1
  done
  fail "$label: không hội tụ sau ${TIMEOUT_S}s, postgres=$pg endpoint=$dk"
}

converge "snapshot"

workload() {
  local r next_o=$((ORDERS_BASE + 1)) next_r=$((READINGS_BASE + 1))
  for ((r = 0; r < ROUNDS; r++)); do
    local lo_u=$((1 + r * 5000)) lo_d=$((50001 + r * 1000)) lo_o=$next_o lo_r=$next_r
    next_o=$((next_o + 10000))
    next_r=$((next_r + 10000))
    PSQL $DBNAME "BEGIN;
INSERT INTO orders SELECT g, 'c' || (g % 100), (g % 1000)::float8, 'new', timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), false FROM generate_series($lo_o, $((lo_o + 9999))) g;
UPDATE orders SET status = 'paid', amount = amount + 1, paid = true, updated_at = timestamptz '2026-12-08 00:00:00+00' + ($r * interval '1 second') WHERE id BETWEEN $lo_u AND $((lo_u + 4999));
DELETE FROM orders WHERE id BETWEEN $lo_d AND $((lo_d + 999));
INSERT INTO readings SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, CASE WHEN g % 10 = 0 THEN NULL ELSE 'n' || g END FROM generate_series($lo_r, $((lo_r + 9999))) g;
COMMIT;" >/dev/null
  done
}
workload
converge "sau $ROUNDS vòng ghi"

"$PG_BIN/pg_ctl" -D "$D" -m fast stop >/dev/null
grep -q "duck: replicator khởi động" "$PG_LOG" || fail "log không có dấu replicator khởi động"
grep -q "duck: replicator dừng" "$PG_LOG" || fail "worker không dừng sạch khi tắt Postgres"
echo "PASS: extension replicate và endpoint hội tụ với Postgres"
rm -rf "$WORK"
trap - EXIT
