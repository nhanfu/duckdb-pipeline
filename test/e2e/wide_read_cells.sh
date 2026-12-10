#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'wide_t:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE wide_t(a int not null, b int not null, c int not null)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_wide_pub FOR TABLE wide_t" >/dev/null
for ((t = 0; t < TIMEOUT_S; t++)); do
  n=$(q "SELECT count(*) FROM wide_t" 2>/dev/null | sed -n 2p || true)
  [[ "$n" =~ ^[0-9]+$ ]] && break
  sleep 1
done
PSQL postgres "ALTER SYSTEM SET duck.route_reads = on" >/dev/null
PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
PSQL $DBNAME "INSERT INTO wide_t SELECT g, g * 2, g * 3 FROM generate_series(1, 100) g" >/dev/null

printf 'SELECT a, b, c FROM wide_t ORDER BY a\n' > "$WORK/wide.sql"
ROWS=$(psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d "$DBNAME" -Atq -v ON_ERROR_STOP=1 -f "$WORK/wide.sql" | wc -l)
[ "$ROWS" = "100" ] || cluster_fail "số dòng đọc qua DuckDB là $ROWS, cần 100"
SUM=$(psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d "$DBNAME" -Atq -v ON_ERROR_STOP=1 -c "SELECT sum(a) + sum(b) + sum(c) FROM wide_t")
[ "$SUM" = "30300" ] || cluster_fail "tổng sai: $SUM, cần 30300"
echo "PASS: đọc 3 cột x 100 dòng qua DuckDB không tràn bộ nhớ và đúng dữ liệu"
