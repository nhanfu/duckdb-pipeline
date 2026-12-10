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

dk_has() { [ "$(q "SELECT count(*) AS n FROM orders WHERE id = $1" | sed -n 2p)" = "$2" ]; }
dk_table() { ! q "SELECT count(*) AS n FROM $1" | head -n 1 | grep -q "^E"; }

PSQL $DBNAME "BEGIN; INSERT INTO orders VALUES (9000001, 'rb', 1, 'new', now(), false); ROLLBACK;" >/dev/null
dk_has 9000001 0 || cluster_fail "ROLLBACK không hủy INSERT trên DuckDB"

PSQL $DBNAME "BEGIN; INSERT INTO orders VALUES (9000002, 'cm', 1, 'new', now(), false); COMMIT;" >/dev/null
dk_has 9000002 1 || cluster_fail "COMMIT không ghi INSERT vào DuckDB"

if PSQL $DBNAME "BEGIN; INSERT INTO orders VALUES (9000003, 'err', 1, 'new', now(), false); INSERT INTO orders VALUES (1, 'dup', 1, 'new', now(), false); COMMIT;" >/dev/null 2>&1; then
  cluster_fail "INSERT trùng khóa không báo lỗi"
fi
dk_has 9000003 0 || cluster_fail "lỗi giữa giao dịch không rollback INSERT trên DuckDB"

PSQL $DBNAME "BEGIN; INSERT INTO orders VALUES (9000004, 'ddl', 1, 'new', now(), false); CREATE TABLE tx_rb(a int); ROLLBACK;" >/dev/null
dk_has 9000004 0 || cluster_fail "ROLLBACK không hủy INSERT trước DDL"
if dk_table tx_rb; then cluster_fail "ROLLBACK không hủy DDL CREATE TABLE trên DuckDB"; fi
PG_RB=$(PSQL $DBNAME "SELECT count(*) FROM information_schema.tables WHERE table_name = 'tx_rb'")
[ "$PG_RB" = "0" ] || cluster_fail "Postgres còn bảng tx_rb sau ROLLBACK"

PSQL $DBNAME "BEGIN; CREATE TABLE tx_ok(a int); INSERT INTO tx_ok VALUES (5); COMMIT;" >/dev/null
[ "$(q "SELECT a FROM tx_ok" | sed -n 2p)" = "5" ] || cluster_fail "DuckDB không có dữ liệu của tx_ok sau COMMIT"
[ "$(PSQL $DBNAME "SELECT count(*) FROM information_schema.tables WHERE table_name = 'tx_ok'")" = "1" ] || cluster_fail "Postgres không có bảng tx_ok"

if PSQL $DBNAME "CREATE TABLE tx_bad(a int) WITH (fillfactor = 50)" >/dev/null 2>&1; then
  cluster_fail "DDL bị DuckDB từ chối vẫn thành công trên Postgres"
fi
[ "$(PSQL $DBNAME "SELECT count(*) FROM information_schema.tables WHERE table_name = 'tx_bad'")" = "0" ] || cluster_fail "Postgres giữ tx_bad sau khi DuckDB từ chối"

cluster_stop
echo "PASS: ROLLBACK và lỗi giữa giao dịch hủy đúng cả DML lẫn DDL trên DuckDB, COMMIT áp vào cả hai, DDL bị từ chối không lưu trên Postgres"
