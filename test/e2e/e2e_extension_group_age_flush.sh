#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-100}
TRICKLE=${TRICKLE:-160}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'readings:appender'
duck.group_rows = 2000000000"
cluster_start
PSQL $DBNAME "CREATE TABLE readings(id int4 PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT g, 'base' FROM generate_series(1, $BASE) g" >/dev/null

COUNT=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) FROM readings" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot chưa đủ: $COUNT"

(
  for ((i = 1; i <= TRICKLE; i++)); do
    PSQL $DBNAME "INSERT INTO readings VALUES ($((BASE + i)), 'tải liên tục')" >/dev/null
    sleep 0.05
  done
) &
WRITER=$!

SEEN=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  SEEN=$(q "SELECT count(*) FROM readings" 2>/dev/null | sed -n 2p || true)
  if [ -n "${SEEN:-}" ] && [ "$SEEN" -gt "$BASE" ] 2>/dev/null; then break; fi
  sleep 1
done
kill -0 $WRITER 2>/dev/null || cluster_fail "tải ghi đã kết thúc trước khi DuckDB thấy dòng mới (đang $SEEN)"
[ -n "${SEEN:-}" ] && [ "$SEEN" -gt "$BASE" ] 2>/dev/null || cluster_fail "DuckDB không thấy dòng mới khi tải ghi liên tục: $SEEN"

wait $WRITER
WANT=$((BASE + TRICKLE))
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) FROM readings" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$WANT" ] && break
  sleep 1
done
[ "$COUNT" = "$WANT" ] || cluster_fail "số dòng cuối $COUNT khác $WANT"

cluster_stop
echo "PASS: group chưa đầy vẫn commit theo tuổi khi WAL liên tục, DuckDB thấy $SEEN dòng lúc đang ghi, cuối $WANT dòng"
