#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'kv:sql,bagt:bag'"
cluster_start
PSQL $DBNAME "CREATE TABLE kv(k int PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "CREATE TABLE bagt(a int, b text)" >/dev/null
PSQL $DBNAME "ALTER TABLE bagt REPLICA IDENTITY FULL" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE kv, bagt" >/dev/null
PSQL $DBNAME "INSERT INTO kv VALUES (1, 'a'), (2, 'b')" >/dev/null
PSQL $DBNAME "INSERT INTO bagt VALUES (1, 'x'), (1, 'x')" >/dev/null

wait_dk() {
  local want=$1 got=""
  for ((t = 0; t < TIMEOUT_S; t++)); do
    got=$(q "$2" 2>/dev/null | sed -n 2p || true)
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  cluster_fail "DuckDB ($got) không khớp ($want): $2"
}
wait_dk 2 "SELECT count(*) FROM kv"
wait_dk 2 "SELECT count(*) FROM bagt"

PSQL $DBNAME "UPDATE kv SET v = 'c' WHERE k = 2" >/dev/null
PSQL $DBNAME "DELETE FROM kv WHERE k = 1" >/dev/null
PSQL $DBNAME "DELETE FROM bagt WHERE ctid = (SELECT min(ctid) FROM bagt)" >/dev/null
wait_dk 1 "SELECT count(*) FROM kv"
wait_dk c "SELECT v FROM kv WHERE k = 2"
wait_dk 1 "SELECT count(*) FROM bagt"

grep -q "cảnh báo: bảng kv dùng writer sql khi duck.duckdb_only tắt" "$PG_LOG" || cluster_fail "không có cảnh báo cho writer sql"
grep -q "cảnh báo: bảng bagt dùng writer bag đã bỏ" "$PG_LOG" || cluster_fail "không có cảnh báo cho writer bag"

echo "PASS: writer sql và bag cũ chạy như appender kèm cảnh báo, replication vẫn đồng bộ đúng"
