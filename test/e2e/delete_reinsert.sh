#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'kv:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE kv(k int PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "ALTER TABLE kv REPLICA IDENTITY FULL" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE kv" >/dev/null
PSQL $DBNAME "INSERT INTO kv SELECT g, 'base' FROM generate_series(1, $BASE) g" >/dev/null

wait_dk() {
  local want=$1 got=""
  for ((t = 0; t < TIMEOUT_S; t++)); do
    got=$(q "$2" 2>/dev/null | sed -n 2p || true)
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  cluster_fail "DuckDB ($got) không khớp ($want) với truy vấn: $2"
}

wait_dk "$BASE" "SELECT count(*) FROM kv"

PSQL $DBNAME "BEGIN; DELETE FROM kv WHERE k = 1; INSERT INTO kv VALUES (1, 'again'); COMMIT;" >/dev/null
PSQL $DBNAME "DELETE FROM kv WHERE k = 2" >/dev/null
PSQL $DBNAME "INSERT INTO kv VALUES (2, 'back')" >/dev/null
PSQL $DBNAME "UPDATE kv SET k = $((BASE + 500)) WHERE k = 3" >/dev/null

wait_dk "again" "SELECT v FROM kv WHERE k = 1"
wait_dk "back" "SELECT v FROM kv WHERE k = 2"
wait_dk "$BASE" "SELECT count(*) FROM kv"
wait_dk "1" "SELECT count(*) FROM kv WHERE k = $((BASE + 500))"
wait_dk "0" "SELECT count(*) FROM kv WHERE k = 3"

echo "PASS: DELETE rồi INSERT lại cùng khóa và UPDATE đổi khóa được áp đúng trên bảng appender có khóa chính"
