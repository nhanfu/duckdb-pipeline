#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'sensors:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE sensors(id bigint, reading real, sampled timestamp, flag bit(1), label varchar(16))" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE sensors" >/dev/null
PSQL $DBNAME "INSERT INTO sensors SELECT g, g * 0.25, timestamp '2026-12-07 00:00:00' + g * interval '1 second', (g % 2)::bit(1), 'base' FROM generate_series(1, $BASE) g" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) AS n FROM sensors" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot chưa đủ: $COUNT"

PSQL $DBNAME "INSERT INTO sensors VALUES (9000001, 1.5, timestamp '2026-12-08 12:34:56.789012', B'1', 'stream')" >/dev/null
PSQL $DBNAME "INSERT INTO sensors VALUES (9000002, NULL, NULL, NULL, NULL)" >/dev/null

PG_SUM="SELECT count(*) || '|' || count(flag) || '|' || count(sampled) || '|' || (sum(extract(epoch from sampled)) * 1000)::bigint || '|' || (sum(reading) * 100)::bigint FROM sensors"
DK_SUM="SELECT count(*) || '|' || count(flag) || '|' || count(sampled) || '|' || CAST(round(sum(epoch_ms(sampled))) AS BIGINT) || '|' || CAST(round(sum(reading) * 100) AS BIGINT) FROM sensors"
PG_V=""
DK_V=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  PG_V=$(PSQL $DBNAME "$PG_SUM")
  DK_V=$(q "$DK_SUM" 2>/dev/null | sed -n 2p || true)
  [ "$PG_V" = "$DK_V" ] && break
  sleep 1
done
[ "$PG_V" = "$DK_V" ] || cluster_fail "cột real/timestamp/bit(1) không khớp: postgres=$PG_V duckdb=$DK_V"

[ "$(q "SELECT count(*) FROM sensors WHERE flag" | sed -n 2p)" = "$((BASE / 2 + 1))" ] || cluster_fail "bit(1) không ánh xạ đúng sang BOOLEAN"

cluster_stop
echo "PASS: real, timestamp và bit(1) replicate đúng sang DuckDB ($PG_V)"
