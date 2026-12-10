#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'version_table:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE version_table(version_schema_field text not null, version_comments_field text not null)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE version_table" >/dev/null
for ((t = 0; t < TIMEOUT_S; t++)); do
  n=$(q "SELECT count(*) FROM version_table" 2>/dev/null | sed -n 2p || true)
  [[ "$n" =~ ^[0-9]+$ ]] && break
  sleep 1
done
PSQL postgres "ALTER SYSTEM SET duck.route_reads = on" >/dev/null
PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
PSQL $DBNAME "INSERT INTO version_table VALUES ('10.08', '10.08')" >/dev/null

printf 'SELECT count(1) FROM version_table \\bind \\g\n' > "$WORK/extended.sql"
EXT=$(psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d "$DBNAME" -Atq -v ON_ERROR_STOP=1 -f "$WORK/extended.sql")
[ "$EXT" = "1" ] || cluster_fail "SELECT qua giao thức extended không đi qua DuckDB: '$EXT'"
echo "PASS: SELECT qua giao thức extended (Execute) đọc được dòng DuckDB khi duckdb_only bật"
