#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-1000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'orders:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE orders" >/dev/null
PSQL $DBNAME "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, $BASE) g" >/dev/null
PSQL $DBNAME "CREATE TABLE plain(x int)" >/dev/null
PSQL $DBNAME "INSERT INTO plain VALUES (7)" >/dev/null

COUNT=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) AS n FROM orders" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot chưa đủ: $COUNT"

OUT=$(q "INSERT INTO orders VALUES (9000001, 'api', 42.5, 'marker', TIMESTAMPTZ '2026-12-08 00:00:00+00', true)" | head -n 1)
[ "$OUT" = "C INSERT 0 1" ] || cluster_fail "ghi vào DuckDB trả '$OUT'"

ROUTED=$(PSQL $DBNAME "SET duck.route_reads = on; SELECT count(*) FROM orders")
[ "$ROUTED" = $((BASE + 1)) ] || cluster_fail "đọc có định tuyến trả $ROUTED, mong đợi $((BASE + 1))"

MARK=$(PSQL $DBNAME "SET duck.route_reads = on; SELECT status FROM orders WHERE id = 9000001")
[ "$MARK" = "marker" ] || cluster_fail "dòng định tuyến không đọc được: '$MARK'"

DIRECT=$(PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) FROM orders")
[ "$DIRECT" = "$BASE" ] || cluster_fail "tắt định tuyến mà Postgres trả $DIRECT, mong đợi $BASE"

CATALOG=$(PSQL $DBNAME "SET duck.route_reads = on; SELECT count(*) > 0 FROM pg_class")
[ "$CATALOG" = "t" ] || cluster_fail "truy vấn catalog không về Postgres: '$CATALOG'"

FALLBACK=$(PSQL $DBNAME "SET duck.route_reads = on; SELECT x FROM plain")
[ "$FALLBACK" = "7" ] || cluster_fail "bảng không được replicate không fallback về Postgres: '$FALLBACK'"

echo "PASS: SELECT đi qua DuckDB (đếm $ROUTED, dòng marker đọc được), catalog và bảng ngoài replicate về Postgres"
