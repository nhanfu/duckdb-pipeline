#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
N=${N:-1000000}
WAIT_S=${WAIT_S:-600}

cluster_init "duck.tables = 'readings:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE readings(id bigint PRIMARY KEY, device int, value double precision, ts timestamptz, note text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT g, g % 1000, g * 0.5, timestamptz '2026-12-07 00:00:00+00' + g * interval '1 second', 'base' FROM generate_series(1, $N) g" >/dev/null

for ((t = 0; t < WAIT_S; t++)); do
  grep -q "snapshot: " "$PG_LOG" 2>/dev/null && break
  sleep 1
done
SNAP_LINE=$(grep "snapshot: " "$PG_LOG" | tail -n 1 || true)
[ -n "$SNAP_LINE" ] || cluster_fail "không thấy dòng snapshot trong log"
COUNT=$(q "SELECT count(*) AS n FROM readings" | sed -n 2p)
[ "$COUNT" = "$N" ] || cluster_fail "snapshot thiếu dòng: $COUNT / $N"

echo "PERF $SNAP_LINE"
echo "PASS: snapshot $N dòng vào writer appender đã đo xong"
