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

PSQL $DBNAME "ALTER TABLE orders ADD COLUMN note2 text" >/dev/null || cluster_fail "ALTER trên Postgres lỗi"
PSQL $DBNAME "CREATE TABLE extra(a int)" >/dev/null || cluster_fail "CREATE TABLE trên Postgres lỗi"
PSQL $DBNAME "UPDATE orders SET note2 = 'x' WHERE id = 1" >/dev/null
PSQL $DBNAME "INSERT INTO orders (id, customer, amount, status, updated_at, paid, note2) VALUES (9000001, 'a', 1, 'new', now(), false, 'n2')" >/dev/null

PG_SUM="SELECT count(*) || '|' || count(note2) FROM orders"
DK_SUM="SELECT count(*) || '|' || count(note2) FROM orders"
for ((t = 0; t < TIMEOUT_S; t++)); do
  PG_V=$(PSQL $DBNAME "$PG_SUM")
  DK_V=$(q "$DK_SUM" 2>/dev/null | sed -n 2p || true)
  [ "$PG_V" = "$DK_V" ] && break
  sleep 1
done
[ "$PG_V" = "$DK_V" ] || cluster_fail "orders không khớp sau DDL: postgres=$PG_V duckdb=$DK_V"

if ! q "SELECT count(*) FROM extra" | head -n 1 | grep -q "^E"; then
  cluster_fail "DuckDB có bảng extra dù extra không nằm trong duck.tables"
fi
N2=$(q "SELECT note2 FROM orders WHERE id = 1" | sed -n 2p)
[ "$N2" = "x" ] || cluster_fail "UPDATE cột mới không vào DuckDB: '$N2'"

echo "PASS: DDL trên bảng trong duck.tables được áp qua WAL, DDL bảng ngoài duck.tables bị lọc, DML sau DDL khớp ($PG_V)"
