#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'orders:appender,ledger:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY)" >/dev/null
PSQL $DBNAME "CREATE TABLE ledger(id serial PRIMARY KEY, note text, big_id bigserial NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE orders, ledger" >/dev/null
PSQL $DBNAME "INSERT INTO ledger(note) SELECT 'a' || g FROM generate_series(1, 5) g" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  PG_V=$(PSQL $DBNAME "SELECT count(*) || '|' || sum(id) || '|' || sum(big_id) FROM ledger")
  DK_V=$(q "SELECT count(*) || '|' || sum(id) || '|' || sum(big_id) FROM ledger" 2>/dev/null | sed -n 2p || true)
  [ "$PG_V" = "$DK_V" ] && break
  sleep 1
done
[ "$PG_V" = "$DK_V" ] || cluster_fail "ledger có serial không khớp khi replicate DDL: postgres=$PG_V duckdb=$DK_V"

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(PSQL $DBNAME "SHOW duck.duckdb_only")" = "on" ] || cluster_fail "không bật được duck.duckdb_only"

PSQL $DBNAME "CREATE TABLE ledger2(id serial PRIMARY KEY, note text)" >/dev/null || cluster_fail "CREATE TABLE serial khi duckdb_only bật bị lỗi"
N2=$(q "SELECT count(*) FROM duckdb_sequences() WHERE sequence_name = 'ledger2_id_seq'" | sed -n 2p || true)
[ "$N2" = "1" ] || cluster_fail "DuckDB không có sequence ledger2_id_seq: '$N2'"

PSQL $DBNAME "INSERT INTO ledger2(note) VALUES ('x'), ('y')" >/dev/null || cluster_fail "INSERT vào ledger2 lỗi"
IDS=$(q "SELECT string_agg(id::VARCHAR, ',' ORDER BY id) FROM ledger2" | sed -n 2p || true)
[ "$IDS" = "1,2" ] || cluster_fail "serial trong DuckDB không sinh id 1,2: '$IDS'"
echo "PASS: serial đi qua DuckDB (sequence + DEFAULT nextval) cả khi replicate DDL và khi duckdb_only bật"
