#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000000}
STREAM=${STREAM:-1000000}
WAIT_S=${WAIT_S:-600}

cluster_init "duck.tables = 'readings:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE readings(id bigint PRIMARY KEY, device int, value double precision, ts timestamptz, note text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT g, g % 1000, g * 0.5, timestamptz '2026-12-07 00:00:00+00' + g * interval '1 second', 'base' FROM generate_series(1, $BASE) g" >/dev/null

for ((t = 0; t < WAIT_S; t++)); do
  grep -q "snapshot: " "$PG_LOG" 2>/dev/null && break
  sleep 1
done
COUNT=$(q "SELECT count(*) AS n FROM readings" | sed -n 2p)
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot thiếu dòng: $COUNT / $BASE"

CSV=$WORK/stream.csv
awk -v lo=$((BASE + 1)) -v hi=$((BASE + STREAM)) 'BEGIN {
  for (i = lo; i <= hi; i++)
    printf "%d,%d,%.1f,2026-12-07 00:00:00+00,stream\n", i, i % 1000, i * 0.5
}' > "$CSV"

START_MS=$(date +%s%3N)
PSQL $DBNAME "\\copy readings (id, device, value, ts, note) FROM '$CSV' WITH (FORMAT csv)" >/dev/null
WANT=$((BASE + STREAM))
GOT=""
for ((t = 0; t < WAIT_S * 10; t++)); do
  GOT=$(q "SELECT count(*) AS n FROM readings" 2>/dev/null | sed -n 2p || true)
  [ "$GOT" = "$WANT" ] && break
  sleep 0.1
done
END_MS=$(date +%s%3N)
[ "$GOT" = "$WANT" ] || cluster_fail "COPY CSV chưa đủ: $GOT / $WANT"

PG_SUM=$(PSQL $DBNAME "SELECT sum(id) FROM readings")
DK_SUM=$(q "SELECT sum(id) FROM readings" | sed -n 2p)
[ "$DK_SUM" = "$PG_SUM" ] || cluster_fail "tổng id DuckDB $DK_SUM khác Postgres $PG_SUM"

MS=$((END_MS - START_MS))
RATE=$(( STREAM * 1000 / (MS > 0 ? MS : 1) ))
echo "PERF COPY CSV vào replication appender: $STREAM dòng trong ${MS} ms, khoảng ${RATE} dòng/s (đầu-cuối, gồm COPY Postgres và chờ endpoint)"
echo "PASS: COPY CSV đã đồng bộ và khớp Postgres"
