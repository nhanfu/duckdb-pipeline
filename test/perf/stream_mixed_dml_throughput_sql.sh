#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-200000}
ROUNDS=${ROUNDS:-10}
BATCH=${BATCH:-50000}
WAIT_S=${WAIT_S:-600}

cluster_init "duck.tables = 'orders:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE orders" >/dev/null
PSQL $DBNAME "INSERT INTO orders SELECT g, 'c' || (g % 100), g * 0.5 FROM generate_series(1, $BASE) g" >/dev/null

for ((t = 0; t < WAIT_S; t++)); do
  grep -q "snapshot: " "$PG_LOG" 2>/dev/null && break
  sleep 1
done
COUNT=$(q "SELECT count(*) AS n FROM orders" | sed -n 2p)
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot thiếu dòng: $COUNT / $BASE"

OPS=0
START_MS=$(date +%s%3N)
NEXT=$((BASE + 1))
for ((r = 0; r < ROUNDS; r++)); do
  HI=$((NEXT + BATCH - 1))
  PSQL $DBNAME "BEGIN; INSERT INTO orders SELECT g, 'n', g * 0.5 FROM generate_series($NEXT, $HI) g; UPDATE orders SET amount = amount + 1 WHERE id BETWEEN $NEXT AND $HI AND id % 2 = 0; DELETE FROM orders WHERE id BETWEEN $NEXT AND $HI AND id % 5 = 0; COMMIT;" >/dev/null
  OPS=$((OPS + BATCH + BATCH / 2 + BATCH / 5))
  NEXT=$((HI + 1))
done
PG_SUM="SELECT count(*) || '|' || (round(sum(amount) * 100))::bigint FROM orders"
PG_V=$(PSQL $DBNAME "$PG_SUM")
DK_V=""
for ((t = 0; t < WAIT_S * 10; t++)); do
  DK_V=$(q "SELECT count(*) || '|' || CAST(round(sum(amount) * 100) AS BIGINT) AS s FROM orders" 2>/dev/null | sed -n 2p || true)
  [ "$DK_V" = "$PG_V" ] && break
  sleep 0.1
done
END_MS=$(date +%s%3N)
[ "$DK_V" = "$PG_V" ] || cluster_fail "DuckDB chưa khớp: postgres=$PG_V duckdb=$DK_V"
MS=$((END_MS - START_MS))
RATE=$(( OPS * 1000 / (MS > 0 ? MS : 1) ))
echo "PERF stream mixed DML writer appender: khoảng $OPS thao tác (insert, update, delete) trong ${MS} ms, khoảng ${RATE} thao tác/s"
echo "PASS: DML hỗn hợp vào writer appender đã đồng bộ và khớp Postgres"
