#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
N=${N:-1000000}
RUNS=${RUNS:-20}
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
COUNT=$(q "SELECT count(*) AS n FROM readings" | sed -n 2p)
[ "$COUNT" = "$N" ] || cluster_fail "snapshot thiếu dòng: $COUNT / $N"

measure() {
  local sql=$1 lats=() i S E
  for ((i = 0; i < RUNS; i++)); do
    S=$(date +%s%N)
    q "$sql" >/dev/null
    E=$(date +%s%N)
    lats+=($(( (E - S) / 1000 )))
  done
  printf '%s\n' "${lats[@]}" | sort -n | sed -n "$(( (RUNS + 1) / 2 ))p"
}
MED_COUNT=$(measure "SELECT count(*) AS n FROM readings")
MED_POINT=$(measure "SELECT value FROM readings WHERE id = $((N / 2))")
MED_AGG=$(measure "SELECT device, count(*), sum(value) FROM readings GROUP BY device")
echo "PERF endpoint trên $N dòng, trung vị qua $RUNS lần: count(*) ${MED_COUNT} µs, tra khóa ${MED_POINT} µs, group by ${MED_AGG} µs (gồm chi phí spawn client Python)"
echo "PASS: đo độ trễ endpoint xong"
