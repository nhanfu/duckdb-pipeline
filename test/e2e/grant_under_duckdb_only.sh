#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'orders:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE orders" >/dev/null
PSQL $DBNAME "INSERT INTO orders SELECT g, 'c', g::float8 FROM generate_series(1, $BASE) g" >/dev/null

COUNT=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) AS n FROM orders" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot chưa đủ: $COUNT"

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(PSQL $DBNAME "SHOW duck.duckdb_only")" = "on" ] || cluster_fail "không bật được duck.duckdb_only"

PSQL postgres "CREATE ROLE ro NOLOGIN" >/dev/null || cluster_fail "không tạo được role ro"
PSQL $DBNAME "GRANT CONNECT ON DATABASE $DBNAME TO ro" >/dev/null || cluster_fail "GRANT CONNECT bị lỗi khi duckdb_only bật"
PSQL $DBNAME "GRANT USAGE ON SCHEMA public TO ro" >/dev/null || cluster_fail "GRANT USAGE bị lỗi khi duckdb_only bật"
PSQL $DBNAME "GRANT SELECT ON ALL TABLES IN SCHEMA public TO ro" >/dev/null || cluster_fail "GRANT SELECT bị lỗi khi duckdb_only bật"
PSQL $DBNAME "REVOKE SELECT ON orders FROM ro" >/dev/null || cluster_fail "REVOKE bị lỗi khi duckdb_only bật"
PSQL $DBNAME "GRANT SELECT ON orders TO ro" >/dev/null || cluster_fail "GRANT lại SELECT bị lỗi"
[ "$(PSQL $DBNAME "SELECT has_table_privilege('ro', 'orders', 'SELECT')")" = "t" ] || cluster_fail "Postgres chưa cấp quyền SELECT cho ro"

PSQL $DBNAME "INSERT INTO orders VALUES (9000001, 'api', 42.5)" >/dev/null || cluster_fail "INSERT sau GRANT bị lỗi"

WANT=$((BASE + 1))
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) AS n FROM orders" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$WANT" ] && break
  sleep 1
done
[ "$COUNT" = "$WANT" ] || cluster_fail "DuckDB chưa thấy INSERT sau GRANT: $COUNT"

cluster_stop
ROLES=$(duckdb -noheader -csv "$DBFILE" "SELECT count(*) FROM orders WHERE customer = 'ro'" | tail -n 1)
[ "$ROLES" = "0" ] || cluster_fail "GRANT lọt vào DuckDB ($ROLES dòng)"
echo "PASS: GRANT và REVOKE chạy trên Postgres khi duckdb_only bật, DuckDB không đổi ngoài INSERT ($WANT dòng)"
