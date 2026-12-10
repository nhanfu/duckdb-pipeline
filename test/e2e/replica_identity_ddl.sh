#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'noid:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE noid(a int, b text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE noid" >/dev/null
PSQL $DBNAME "INSERT INTO noid SELECT g, 'x' || g FROM generate_series(1, 10) g" >/dev/null

COUNT=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) FROM noid" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "10" ] && break
  sleep 1
done
[ "$COUNT" = "10" ] || cluster_fail "snapshot chưa đủ: $COUNT"

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
PSQL $DBNAME "ALTER TABLE noid REPLICA IDENTITY FULL" >/dev/null || cluster_fail "ALTER REPLICA IDENTITY bị chặn khi duckdb_only bật"
RI=$(PSQL $DBNAME "SELECT relreplident FROM pg_class WHERE relname = 'noid'")
[ "$RI" = "f" ] || cluster_fail "replica identity không đổi thành FULL: $RI"

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = off" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
PSQL $DBNAME "INSERT INTO noid VALUES (100, 'after')" >/dev/null || cluster_fail "INSERT sau khi đổi replica identity bị lỗi"

for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) FROM noid" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "11" ] && break
  sleep 1
done
[ "$COUNT" = "11" ] || cluster_fail "replicator bị kẹt sau DDL replica identity, DuckDB đếm $COUNT"

echo "PASS: ALTER REPLICA IDENTITY đi qua Postgres khi duckdb_only bật, không kẹt replicator, INSERT sau đó vẫn replicate"
