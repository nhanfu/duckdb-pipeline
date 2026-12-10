#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}
RESTART=${RESTART:-1}

cluster_init "duck.tables = 'bagt:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE bagt(a int, b text)" >/dev/null
PSQL $DBNAME "ALTER TABLE bagt REPLICA IDENTITY FULL" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE bagt" >/dev/null
PSQL $DBNAME "INSERT INTO bagt VALUES (1, 'x'), (1, 'x'), (2, NULL), (3, 'y')" >/dev/null

pg_sum() { PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) FROM bagt"; }
dk_sum() { q "SELECT count(*) FROM bagt" | sed -n 2p; }
wait_equal() {
  local want=$1 got=""
  for ((t = 0; t < TIMEOUT_S; t++)); do
    got=$(dk_sum 2>/dev/null || true)
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  cluster_fail "DuckDB ($got) không khớp Postgres ($want)"
}
wait_equal "$(pg_sum)"

if [ "$RESTART" = "1" ]; then
  cluster_stop
  cluster_restart
fi

PSQL $DBNAME "DELETE FROM bagt WHERE ctid = (SELECT min(ctid) FROM bagt WHERE a = 1)" >/dev/null
wait_equal "$(pg_sum)"
PSQL $DBNAME "DELETE FROM bagt WHERE a = 2" >/dev/null
wait_equal "$(pg_sum)"

echo "PASS: xóa một trong hai dòng trùng và dòng có NULL đúng (restart=$RESTART)"
