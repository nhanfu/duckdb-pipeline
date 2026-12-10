#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT

cluster_init "duck.tables = 'orders:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE orders" >/dev/null

PSQL $DBNAME "DROP TYPE IF EXISTS db_log_level" >/dev/null || cluster_fail "DROP TYPE IF EXISTS trên kiểu không tồn tại làm lỗi"
PSQL $DBNAME "CREATE TYPE db_log_level AS ENUM ('a', 'b')" >/dev/null
PSQL $DBNAME "DROP TYPE db_log_level" >/dev/null || cluster_fail "DROP TYPE trên kiểu có thật lỗi"
PSQL $DBNAME "DROP TYPE IF EXISTS db_log_level" >/dev/null || cluster_fail "DROP TYPE IF EXISTS sau khi đã drop lỗi"

PSQL $DBNAME "SELECT 1" >/dev/null || cluster_fail "backend không còn sống sau DROP TYPE"
echo "OK"
