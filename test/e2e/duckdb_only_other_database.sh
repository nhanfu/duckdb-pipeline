#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'orders:appender'
duck.duckdb_only = on
duck.database = 'database_khac'"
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

PSQL $DBNAME "INSERT INTO orders VALUES (9000001, 'pg', 1, 'new', now(), false)" >/dev/null || cluster_fail "INSERT bị chặn dù duck.database khác database hiện tại"
PSQL $DBNAME "UPDATE orders SET status = 'paid' WHERE id = 1" >/dev/null || cluster_fail "UPDATE bị chặn dù duck.database khác database hiện tại"
PSQL $DBNAME "CREATE TABLE extra_pg(a int)" >/dev/null || cluster_fail "DDL bị chặn dù duck.database khác database hiện tại"

[ "$(PSQL $DBNAME "SELECT count(*) FROM orders")" = "$((BASE + 1))" ] || cluster_fail "Postgres không có dòng vừa INSERT"

WANT="$((BASE + 1))|paid"
for ((t = 0; t < TIMEOUT_S; t++)); do
  GOT=$(q "SELECT count(*) || '|' || max(status) FROM orders WHERE id IN (1, 9000001)" 2>/dev/null | sed -n 2p || true)
  [ "$GOT" = "2|paid" ] && break
  sleep 1
done
[ "$GOT" = "2|paid" ] || cluster_fail "DuckDB không nhận thay đổi từ Postgres: '$GOT'"

PSQL $DBNAME "SET duck.route_reads = on; SELECT count(*) FROM orders" >/dev/null
MARK_PG=$(PSQL $DBNAME "SELECT count(*) FROM orders")
[ "$MARK_PG" = "$((BASE + 1))" ] || cluster_fail "đếm sai trước khi kiểm tra route: $MARK_PG"
q "INSERT INTO orders VALUES (9000002, 'marker', 1, 'new', now(), false)" | head -n 1 | grep -q "^C INSERT" || cluster_fail "không chèn được dòng marker qua endpoint"
ROUTED=$(PSQL $DBNAME "SET duck.route_reads = on; SELECT count(*) FROM orders" | tail -n 1)
[ "$ROUTED" = "$((BASE + 1))" ] || cluster_fail "SELECT trên database ngoài duck.database bị định tuyến sang DuckDB: $ROUTED"

if ! q "SELECT count(*) FROM extra_pg" | head -n 1 | grep -q "^E"; then
  cluster_fail "DuckDB có bảng extra_pg dù extra_pg không nằm trong duck.tables"
fi

cluster_stop
echo "PASS: duckdb_only không áp cho database khác duck.database, ghi đi qua Postgres và được replicate"
