#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-90}

cluster_init "duck.tables = 'orders:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE orders" >/dev/null
PSQL $DBNAME "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, $BASE) g" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) AS n FROM orders" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot chưa đủ: $COUNT"

BEFORE=$(grep -c "stream dừng với lỗi" "$PG_LOG" || true)
PSQL $DBNAME "ALTER TABLE orders ADD COLUMN loc point" >/dev/null || cluster_fail "ALTER trên Postgres lỗi"

for ((t = 0; t < TIMEOUT_S; t++)); do
  NOW=$(grep -c "stream dừng với lỗi" "$PG_LOG" || true)
  [ "$NOW" -gt "$BEFORE" ] && break
  sleep 1
done
[ "$NOW" -gt "$BEFORE" ] || cluster_fail "stream không báo lỗi khi DuckDB từ chối DDL"

OUT=$(q "SELECT count(*) AS n FROM orders" | sed -n 2p)
[ "$OUT" = "$BASE" ] || cluster_fail "endpoint không đọc được sau khi stream lỗi: '$OUT'"
OUT=$(q "INSERT INTO orders VALUES (9000001, 'api', 1, 'new', now(), false)" | head -n 1)
[ "$OUT" = "C INSERT 0 1" ] || cluster_fail "endpoint không ghi được sau khi stream lỗi: '$OUT'"

for ((t = 0; t < TIMEOUT_S; t++)); do
  AFTER=$(grep -c "stream dừng với lỗi" "$PG_LOG" || true)
  [ "$AFTER" -gt "$NOW" ] && break
  sleep 1
done
[ "$AFTER" -gt "$NOW" ] || cluster_fail "worker không thử lại sau khi lỗi"

echo "PASS: stream lỗi khi DuckDB từ chối DDL, worker thử lại ($AFTER lần), endpoint vẫn đọc và ghi được"
