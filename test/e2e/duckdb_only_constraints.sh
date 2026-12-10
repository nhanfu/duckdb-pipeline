#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'kv:appender,bagt:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE kv(k int PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "CREATE TABLE bagt(a int, b text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE kv, bagt" >/dev/null
PSQL $DBNAME "INSERT INTO kv SELECT g, 'base' FROM generate_series(1, $BASE) g" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) FROM kv" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot chưa đủ: $COUNT"

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(PSQL $DBNAME "SHOW duck.duckdb_only")" = "on" ] || cluster_fail "không bật được duck.duckdb_only"

dk() { q "$1" | sed -n 2p; }

PSQL $DBNAME "INSERT INTO kv VALUES (9001, 'a')" >/dev/null
[ "$(dk "SELECT count(*) FROM kv WHERE k = 9001")" = "1" ] || cluster_fail "INSERT dưới duckdb_only không vào DuckDB"
if PSQL $DBNAME "INSERT INTO kv VALUES (9001, 'dup')" >/dev/null 2>&1; then
  cluster_fail "INSERT trùng khóa chính dưới duckdb_only không báo lỗi"
fi
[ "$(dk "SELECT v FROM kv WHERE k = 9001")" = "a" ] || cluster_fail "INSERT trùng khóa đã ghi đè dòng cũ"

PSQL $DBNAME "UPDATE kv SET k = 9002 WHERE k = 9001" >/dev/null
[ "$(dk "SELECT count(*) FROM kv WHERE k = 9001")" = "0" ] || cluster_fail "UPDATE đổi khóa còn để khóa cũ trên DuckDB"
[ "$(dk "SELECT v FROM kv WHERE k = 9002")" = "a" ] || cluster_fail "UPDATE đổi khóa không có khóa mới trên DuckDB"

PSQL $DBNAME "INSERT INTO bagt VALUES (1, 'x'), (1, 'x')" >/dev/null
[ "$(dk "SELECT count(*) FROM bagt WHERE a = 1")" = "2" ] || cluster_fail "bảng không khóa chính không giữ dòng trùng dưới duckdb_only"

echo "PASS: dưới duckdb_only, khóa chính được kiểm tra, UPDATE đổi khóa đúng, bảng không khóa giữ dòng trùng"
