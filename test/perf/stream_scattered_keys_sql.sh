#!/bin/bash
# Đo writer appender khi UPDATE/DELETE rơi vào khóa rải khắp bảng (hoán vị (k * 7919) % BASE + 1),
# không phải một dải liền. Mỗi vòng là một transaction Postgres: insert INS dòng mới ở cuối,
# update UPD khóa rải, delete DEL khóa rải (tập khóa update và delete không giao nhau).
# Dùng BASE khác nhau (200000, 2000000) để xem thời gian có phụ thuộc kích thước bảng không.
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-200000}
ROUNDS=${ROUNDS:-10}
INS=${INS:-20000}
UPD=${UPD:-10000}
DEL=${DEL:-5000}
WAIT_S=${WAIT_S:-600}
(( ROUNDS * (UPD + DEL) <= BASE )) || { echo "BASE quá nhỏ cho ROUNDS * (UPD + DEL)"; exit 1; }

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
DOFF=$((ROUNDS * UPD))
for ((r = 0; r < ROUNDS; r++)); do
  HI=$((NEXT + INS - 1))
  ULO=$((r * UPD)); UHI=$((ULO + UPD - 1))
  DLO=$((DOFF + r * DEL)); DHI=$((DLO + DEL - 1))
  PSQL $DBNAME "BEGIN;
    INSERT INTO orders SELECT g, 'n', g * 0.5 FROM generate_series($NEXT, $HI) g;
    UPDATE orders SET amount = amount + 1 WHERE id IN (SELECT (k::bigint * 7919) % $BASE + 1 FROM generate_series($ULO, $UHI) k);
    DELETE FROM orders WHERE id IN (SELECT (k::bigint * 7919) % $BASE + 1 FROM generate_series($DLO, $DHI) k);
    COMMIT;" >/dev/null
  OPS=$((OPS + INS + UPD + DEL))
  NEXT=$((HI + 1))
done
PG_MS=$(( $(date +%s%3N) - START_MS ))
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
echo "PERF stream scattered keys writer appender: BASE=$BASE, $OPS thao tác trong ${MS} ms (Postgres tự chạy ${PG_MS} ms), khoảng ${RATE} thao tác/s"
echo "PASS: update/delete khóa rải vào writer appender đã đồng bộ và khớp Postgres"
