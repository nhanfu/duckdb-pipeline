#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BATCHES=${BATCHES:-200}
TIMEOUT_S=${TIMEOUT_S:-120}

cluster_init "duck.tables = 'readings:appender,orders:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE readings(device_id int4 NOT NULL, sensor_id int2 NOT NULL, ts timestamptz NOT NULL, value float8, quality int2, note text, PRIMARY KEY(device_id, sensor_id, ts))" >/dev/null
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings, orders" >/dev/null

PG_ORDERS="SELECT concat_ws('|', count(*), sum(id), floor(sum(amount))::numeric, count(*) FILTER (WHERE paid)) FROM orders"
DK_ORDERS="SELECT concat_ws('|', count(*), sum(id), CAST(floor(sum(amount)) AS HUGEINT), count(*) FILTER (WHERE paid)) FROM orders"
PG_READINGS="SELECT concat_ws('|', count(*), sum(device_id), count(note), floor(sum(value))::numeric) FROM readings"
DK_READINGS="SELECT concat_ws('|', count(*), sum(device_id), count(note), CAST(floor(sum(value)) AS HUGEINT)) FROM readings"

worker_pid() { pgrep -u "$(id -un)" -f "postgres.*duck replicator" | head -n 1 || true; }

write_batches() {
  local b
  for ((b = 0; b < BATCHES; b++)); do
    local lo=$((b * 1000 + 1))
    PSQL $DBNAME "BEGIN;
INSERT INTO orders SELECT g, 'c' || (g % 100), (g % 1000)::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series($lo, $((lo + 999))) g;
UPDATE orders SET status = 'paid', paid = true WHERE id BETWEEN $lo AND $((lo + 99));
DELETE FROM orders WHERE id BETWEEN $((lo + 500)) AND $((lo + 509));
INSERT INTO readings SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, 'n' || g FROM generate_series($lo, $((lo + 999))) g;
COMMIT;" >/dev/null 2>&1 || true
    sleep 0.05
  done
}

write_batches &
WRITER=$!
OLD=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  OLD=$(worker_pid)
  [ -n "$OLD" ] && break
  sleep 1
done
[ -n "$OLD" ] || cluster_fail "không thấy background worker duck replicator"
sleep 2
kill -0 "$WRITER" 2>/dev/null || cluster_fail "writer đã xong trước khi kill, tăng BATCHES để test có ý nghĩa"
kill -9 "$OLD" || cluster_fail "không kill được worker $OLD"
echo "đã kill -9 worker $OLD giữa lúc đang ghi"
wait "$WRITER" || true

for ((t = 0; t < TIMEOUT_S; t++)); do
  NEW=$(worker_pid)
  [ -n "$NEW" ] && [ "$NEW" != "$OLD" ] && break
  sleep 1
done
[ -n "${NEW:-}" ] && [ "$NEW" != "$OLD" ] || cluster_fail "worker không được khởi động lại sau crash"
echo "worker khởi động lại: pid $NEW"

converge() {
  local label=$1 pg dk
  for ((t = 0; t < TIMEOUT_S; t++)); do
    pg=$(PSQL $DBNAME "$PG_ORDERS")
    dk=$(q "$DK_ORDERS" 2>/dev/null | sed -n 2p || true)
    if [ "$pg" = "$dk" ]; then
      pg=$(PSQL $DBNAME "$PG_READINGS")
      dk=$(q "$DK_READINGS" 2>/dev/null | sed -n 2p || true)
      if [ "$pg" = "$dk" ]; then echo "$label: hội tụ sau ${t}s ($pg)"; return 0; fi
    fi
    sleep 1
  done
  cluster_fail "$label: không hội tụ sau ${TIMEOUT_S}s, postgres=$pg endpoint=$dk"
}

converge "sau crash worker"
grep -q "duck: replicator khởi động" "$PG_LOG" || cluster_fail "log không có dấu replicator khởi động"
echo "PASS: worker bị kill giữa chừng, Postgres khôi phục, replicator chạy lại và DuckDB khớp Postgres"
