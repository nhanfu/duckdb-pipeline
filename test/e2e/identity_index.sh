#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'u:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE u(id int NOT NULL, a text, b text)" >/dev/null
PSQL $DBNAME "CREATE UNIQUE INDEX u_id_idx ON u(id)" >/dev/null
PSQL $DBNAME "ALTER TABLE u REPLICA IDENTITY USING INDEX u_id_idx" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE u" >/dev/null
PSQL $DBNAME "INSERT INTO u VALUES (1, 'a', 'x'), (2, 'b', NULL)" >/dev/null

wait_dk() {
  local want=$1 got=""
  for ((t = 0; t < TIMEOUT_S; t++)); do
    got=$(q "$2" 2>/dev/null | sed -n 2p || true)
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  cluster_fail "DuckDB ($got) không khớp ($want): $2"
}
wait_dk 2 "SELECT count(*) FROM u"

PSQL $DBNAME "DELETE FROM u WHERE id = 1" >/dev/null
wait_dk 1 "SELECT count(*) FROM u"

PSQL $DBNAME "UPDATE u SET b = 'z' WHERE id = 2" >/dev/null
wait_dk 1 "SELECT count(*) FROM u"
wait_dk z "SELECT b FROM u WHERE id = 2"

echo "PASS: bảng có REPLICA IDENTITY USING INDEX (không PK) DELETE và UPDATE đúng"
