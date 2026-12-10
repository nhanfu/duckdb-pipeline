#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'kv:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE kv(k int PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE kv" >/dev/null
PSQL $DBNAME "INSERT INTO kv VALUES (1, 'a')" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  got=$(q "SELECT count(*) FROM kv" 2>/dev/null | sed -n 2p || true)
  [ "$got" = "1" ] && break
  sleep 1
done
[ "$got" = "1" ] || cluster_fail "snapshot chưa vào DuckDB: $got"

cluster_stop
printf "duck.tables = 'kv:sql'\nduck.duckdb_only = on\n" >> "$D/postgresql.conf"
cluster_restart

for ((t = 0; t < TIMEOUT_S; t++)); do
  got=$(q "SELECT count(*) FROM kv" 2>/dev/null | sed -n 2p || true)
  [ "$got" = "1" ] && break
  sleep 1
done
[ "$got" = "1" ] || cluster_fail "writer sql không đọc được dữ liệu sau khi bật duckdb_only: $got"

PSQL $DBNAME "INSERT INTO kv VALUES (2, 'b')" >/dev/null
PSQL $DBNAME "UPDATE kv SET v = 'c' WHERE k = 2" >/dev/null
PSQL $DBNAME "DELETE FROM kv WHERE k = 1" >/dev/null
[ "$(q "SELECT v FROM kv WHERE k = 2" | sed -n 2p)" = "c" ] || cluster_fail "writer sql không áp dụng UPDATE qua endpoint"
[ "$(q "SELECT count(*) FROM kv WHERE k = 1" | sed -n 2p)" = "0" ] || cluster_fail "writer sql không áp dụng DELETE qua endpoint"
echo "PASS: writer sql chạy CRUD qua endpoint khi duckdb_only=on"
