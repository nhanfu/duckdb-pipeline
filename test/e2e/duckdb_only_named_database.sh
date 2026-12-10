#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'kv:sql'
duck.duckdb_only = on
duck.database = '$DBNAME'"
cluster_start
PSQL $DBNAME "CREATE TABLE kv(k int PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE kv" >/dev/null

got=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  got=$(q "SELECT count(*) FROM kv" 2>/dev/null | sed -n 2p || true)
  [ "$got" = "0" ] && break
  sleep 1
done
[ "$got" = "0" ] || cluster_fail "snapshot chưa vào DuckDB: '$got'"

if grep -q "coi như appender" "$PG_LOG"; then
  cluster_fail "replicator không chạy chế độ duckdb_only dù duck.database trùng database hiện tại: $(grep "coi như appender" "$PG_LOG" | head -n 1)"
fi

PSQL $DBNAME "INSERT INTO kv VALUES (1, 'a')" >/dev/null || cluster_fail "INSERT qua Postgres lỗi"
PSQL $DBNAME "UPDATE kv SET v = 'b' WHERE k = 1" >/dev/null || cluster_fail "UPDATE qua Postgres lỗi"
[ "$(PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) FROM kv" | tail -n 1)" = "0" ] || cluster_fail "duckdb_only không áp cho database trong duck.database, Postgres nhận ghi"
[ "$(q "SELECT v FROM kv WHERE k = 1" | sed -n 2p)" = "b" ] || cluster_fail "ghi không vào DuckDB"
q "INSERT INTO kv VALUES (2, 'c')" | head -n 1 | grep -q "^C INSERT 0 1" || cluster_fail "INSERT qua endpoint lỗi"
[ "$(q "SELECT count(*) FROM kv" | sed -n 2p)" = "2" ] || cluster_fail "DuckDB sai số dòng"

cluster_stop
echo "PASS: duck.database trùng database hiện tại thì replicator chạy chế độ duckdb_only, writer sql được nhận, ghi đi vào DuckDB"
