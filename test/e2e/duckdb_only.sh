#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'orders:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE orders" >/dev/null
PSQL $DBNAME "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, $BASE) g" >/dev/null

COUNT=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) AS n FROM orders" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot chưa đủ: $COUNT"

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(PSQL $DBNAME "SHOW duck.duckdb_only")" = "on" ] || cluster_fail "không bật được duck.duckdb_only"

PSQL $DBNAME "INSERT INTO orders VALUES (9000001, 'api', 42.5, 'new', TIMESTAMPTZ '2026-12-08 00:00:00+00', true)" >/dev/null \
  || cluster_fail "INSERT với only_write bị lỗi"
PSQL $DBNAME "UPDATE orders SET status = 'paid' WHERE id = 1" >/dev/null || cluster_fail "UPDATE với only_write bị lỗi"
PSQL $DBNAME "DELETE FROM orders WHERE id = 2" >/dev/null || cluster_fail "DELETE với only_write bị lỗi"

DK=$(q "SELECT count(*) AS n FROM orders" | sed -n 2p)
[ "$DK" = "$BASE" ] || cluster_fail "DuckDB đếm $DK sau insert và delete, mong đợi $BASE"
DK_STATUS=$(q "SELECT status FROM orders WHERE id = 1" | sed -n 2p)
[ "$DK_STATUS" = "paid" ] || cluster_fail "UPDATE không vào DuckDB: '$DK_STATUS'"

PG_COUNT=$(PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) FROM orders")
[ "$PG_COUNT" = "$BASE" ] || cluster_fail "Postgres thay đổi dù only_write bật: $PG_COUNT"

PSQL $DBNAME "CREATE TABLE zz(a int)" >/dev/null || cluster_fail "DDL với only_write bị lỗi"
PG_ZZ=$(PSQL $DBNAME "SELECT count(*) FROM information_schema.tables WHERE table_name = 'zz'")
[ "$PG_ZZ" = "1" ] || cluster_fail "Postgres không có bảng zz sau DDL"
DK_ZZ=$(q "SELECT count(*) AS n FROM zz" | sed -n 2p)
[ "$DK_ZZ" = "0" ] || cluster_fail "DuckDB không có bảng zz sau DDL: '$DK_ZZ'"

if PSQL $DBNAME "CREATE TABLE zz2(a int) WITH (fillfactor = 50)" >/dev/null 2>"$WORK/ddl.err"; then
  cluster_fail "DDL mà DuckDB từ chối lại thành công trên Postgres"
fi
grep -q "DuckDB từ chối" "$WORK/ddl.err" || grep -q "DuckDB từ chối" "$PG_LOG" || cluster_fail "không thấy lỗi từ DuckDB: $(cat "$WORK/ddl.err")"
PG_ZZ2=$(PSQL $DBNAME "SELECT count(*) FROM information_schema.tables WHERE table_name = 'zz2'")
[ "$PG_ZZ2" = "0" ] || cluster_fail "Postgres giữ zz2 dù DuckDB từ chối (không rollback)"

echo "PASS: duckdb_only chuyển INSERT/UPDATE/DELETE sang DuckDB, DDL áp vào cả hai, DDL DuckDB từ chối được rollback trên Postgres"
