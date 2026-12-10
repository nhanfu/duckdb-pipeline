#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'bagu:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE bagu(a int)" >/dev/null
PSQL $DBNAME "ALTER TABLE bagu REPLICA IDENTITY FULL" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE bagu" >/dev/null
PSQL $DBNAME "INSERT INTO bagu VALUES (1), (2)" >/dev/null

sum_pg() { PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) || '|' || coalesce(string_agg(a::text, ',' ORDER BY a), '') FROM bagu"; }
sum_dk() { q "SELECT count(*) || '|' || coalesce(string_agg(a::VARCHAR, ',' ORDER BY a), '') FROM bagu" | sed -n 2p; }

wait_equal() {
  local want=$1 got=""
  for ((t = 0; t < TIMEOUT_S; t++)); do
    got=$(sum_dk 2>/dev/null || true)
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  cluster_fail "$2: DuckDB ($got) không khớp Postgres ($want)"
}

wait_equal "$(sum_pg)" "snapshot"

PSQL $DBNAME "UPDATE bagu SET a = 2 WHERE a = 1" >/dev/null
[ "$(sum_pg)" = "2|2,2" ] || cluster_fail "Postgres sai: $(sum_pg)"
wait_equal "2|2,2" "UPDATE tạo bản sao trùng"

PSQL $DBNAME "INSERT INTO bagu VALUES (3)" >/dev/null
PSQL $DBNAME "UPDATE bagu SET a = a + 1" >/dev/null
wait_equal "$(sum_pg)" "UPDATE nhiều dòng trùng"

PSQL $DBNAME "BEGIN; UPDATE bagu SET a = 9 WHERE a = 3; UPDATE bagu SET a = 4 WHERE a = 9; COMMIT" >/dev/null
wait_equal "$(sum_pg)" "UPDATE nối tiếp trong một giao dịch"

cluster_stop
echo "PASS: UPDATE trên bảng không khóa tạo dòng trùng với dòng có sẵn, DuckDB giữ đủ bản sao như Postgres"
