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

COUNT=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) AS n FROM orders" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "đọc sau snapshot được '$COUNT', mong đợi $BASE"
echo "đọc qua endpoint sau snapshot: $COUNT dòng"

OUT=$(q "INSERT INTO orders VALUES (9000001, 'api', 42.5, 'new', TIMESTAMPTZ '2026-12-08 00:00:00+00', true)")
[ "$OUT" = "C INSERT 0 1" ] || cluster_fail "INSERT trả '$OUT'"
COUNT=$(q "SELECT count(*) AS n FROM orders" | sed -n 2p)
[ "$COUNT" = $((BASE + 1)) ] || cluster_fail "sau INSERT đếm $COUNT"
echo "INSERT qua endpoint: $OUT, đếm lại $COUNT"

OUT=$(q "SELECT id, customer, amount, paid FROM orders WHERE id = 9000001")
echo "$OUT" | grep -q "^9000001	api	42.5	true$" || cluster_fail "dòng vừa ghi không đọc được: $OUT"

OUT=$(python3 "$CLIENT" 127.0.0.1 "$EPORT" "wrong-token" "SELECT 1")
[ "$OUT" = "E xác thực thất bại" ] || cluster_fail "token sai trả '$OUT'"

OUT=$(q "SELECT 1; SELECT 2")
case "$OUT" in E*một\ câu\ lệnh*) ;; *) cluster_fail "nhiều câu lệnh trả '$OUT'";; esac

OUT=$(q "BEGIN" | head -n 1)
[ "$OUT" = "C BEGIN" ] || cluster_fail "BEGIN trả '$OUT'"
OUT=$(q "COMMIT" | head -n 1)
case "$OUT" in E*không\ có\ giao\ dịch*) ;; *) cluster_fail "COMMIT trên kết nối mới trả '$OUT', mong đợi lỗi không có giao dịch";; esac

echo "PASS: endpoint đọc snapshot, ghi, từ chối token sai và nhiều lệnh, BEGIN của phiên không rò sang phiên khác"
