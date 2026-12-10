#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'bagt:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE bagt(a int, b text)" >/dev/null
PSQL $DBNAME "ALTER TABLE bagt REPLICA IDENTITY FULL" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE bagt" >/dev/null
PSQL $DBNAME "INSERT INTO bagt VALUES (1, 'x'), (1, 'x'), (2, NULL), (3, 'y'), (3, 'y'), (4, 'w')" >/dev/null

sum_pg() { PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) || '|' || md5(string_agg(a::text || '|' || coalesce(b, 'NULL'), ',' ORDER BY a, coalesce(b, 'NULL'))) FROM bagt"; }
sum_dk() { q "SELECT count(*) || '|' || md5(string_agg(a::VARCHAR || '|' || coalesce(b, 'NULL'), ',' ORDER BY a, coalesce(b, 'NULL'))) FROM bagt" | sed -n 2p; }

wait_equal() {
  local want=$1 got=""
  for ((t = 0; t < TIMEOUT_S; t++)); do
    got=$(sum_dk 2>/dev/null || true)
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  cluster_fail "DuckDB ($got) không khớp Postgres ($want)"
}

wait_equal "$(sum_pg)"

PSQL $DBNAME "DELETE FROM bagt WHERE a = 1 AND b = 'x' AND ctid = (SELECT min(ctid) FROM bagt WHERE a = 1)" >/dev/null
PSQL $DBNAME "UPDATE bagt SET b = 'z' WHERE a = 3 AND b = 'y' AND ctid = (SELECT min(ctid) FROM bagt WHERE a = 3)" >/dev/null
PSQL $DBNAME "INSERT INTO bagt VALUES (1, 'x')" >/dev/null
PSQL $DBNAME "DELETE FROM bagt WHERE a = 2" >/dev/null
PSQL $DBNAME "DELETE FROM bagt WHERE a = 4" >/dev/null
PSQL $DBNAME "INSERT INTO bagt VALUES (5, NULL), (5, NULL)" >/dev/null
PSQL $DBNAME "DELETE FROM bagt WHERE a = 5 AND b IS NULL AND ctid = (SELECT min(ctid) FROM bagt WHERE a = 5)" >/dev/null

wait_equal "$(sum_pg)"

echo "PASS: bảng không khóa chính (ghi bằng appender) replicate đúng bản sao trùng, UPDATE, DELETE và giá trị NULL, DuckDB khớp Postgres"
