#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'kv:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE kv(k int PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "ALTER TABLE kv REPLICA IDENTITY FULL" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE kv" >/dev/null
PSQL $DBNAME "INSERT INTO kv VALUES (1, NULL), (2, 'b')" >/dev/null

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

cluster_stop
cluster_restart

PSQL $DBNAME "UPDATE kv SET v = 'c' WHERE k = 1" >/dev/null
wait_dk c "SELECT v FROM kv WHERE k = 1"
wait_dk 2 "SELECT count(*) FROM kv"
PSQL $DBNAME "DELETE FROM kv WHERE k = 1" >/dev/null
wait_dk 1 "SELECT count(*) FROM kv"

echo "PASS: sau restart, UPDATE và DELETE trên dòng có NULL và khóa chính đúng"
