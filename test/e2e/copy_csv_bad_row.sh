#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'bad_t:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE bad_t(id bigint PRIMARY KEY, qty int4, note text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE bad_t" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  [ "$(q "SELECT count(*) FROM bad_t" 2>/dev/null | sed -n 2p)" = "0" ] && break
  sleep 1
done

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(PSQL $DBNAME "SHOW duck.duckdb_only")" = "on" ] || cluster_fail "không bật được duck.duckdb_only"

GOOD=$WORK/good.csv
printf '1,10,a\n2,20,b\n3,30,c\n' > "$GOOD"
PSQL $DBNAME "\\copy bad_t (id, qty, note) FROM '$GOOD' (FORMAT csv)" >/dev/null || cluster_fail "COPY CSV hợp lệ lỗi"
[ "$(q "SELECT count(*) FROM bad_t" | sed -n 2p)" = "3" ] || cluster_fail "COPY CSV hợp lệ không vào đủ 3 dòng"

expect_fail() {
  local label=$1 file=$2 opts=$3 pattern=$4
  local out
  if out=$(PSQL $DBNAME "\\copy bad_t (id, qty, note) FROM '$file' ($opts)" 2>&1); then
    cluster_fail "$label: COPY phải lỗi nhưng thành công: $out"
  fi
  echo "$out" | tr '\n' ' ' | grep -q "$pattern" || cluster_fail "$label: thông báo lỗi không như mong đợi: $out"
  local n
  n=$(q "SELECT count(*) FROM bad_t" | sed -n 2p)
  [ "$n" = "3" ] || cluster_fail "$label: DuckDB đổi số dòng thành $n sau COPY lỗi"
  echo "$label: $(echo "$out" | head -n 3 | tr '\n' ' ')"
}

NONNUM=$WORK/nonnum.csv
printf '10,1,x\n11,abc,y\n12,3,z\n' > "$NONNUM"
expect_fail "giá trị không phải số" "$NONNUM" "FORMAT csv" "DuckDB từ chối.*Could not convert string \"abc\""

FIELDS=$WORK/fields.csv
printf '20,1,x\n21,2\n22,3,z\n' > "$FIELDS"
expect_fail "sai số trường" "$FIELDS" "FORMAT csv" "DuckDB từ chối.*Expected Number of Columns: 3 Found: 2"

TXN_OUT=$(psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d $DBNAME -Atq -v ON_ERROR_STOP=1 2>&1 <<SQL || true
BEGIN;
INSERT INTO bad_t VALUES (100, 1, 'trong giao dịch');
\\copy bad_t (id, qty, note) FROM '$NONNUM' (FORMAT csv)
COMMIT;
SQL
)
echo "$TXN_OUT" | grep -q "DuckDB từ chối" || cluster_fail "COPY lỗi trong giao dịch không báo lỗi DuckDB: $TXN_OUT"
[ "$(q "SELECT count(*) FROM bad_t" | sed -n 2p)" = "3" ] || cluster_fail "giao dịch có COPY lỗi không được rollback hết"

expect_fail "HEADER match không hỗ trợ" "$GOOD" "FORMAT csv, HEADER match" "duckdb_only = on"
expect_fail "FORCE_NULL không hỗ trợ" "$GOOD" "FORMAT csv, FORCE_NULL (note)" "duckdb_only = on"

LEFT=$(find "$D" -maxdepth 1 -name "duck_copy_*" | wc -l)
[ "$LEFT" = "0" ] || cluster_fail "file tạm COPY CSV còn sót sau lỗi: $LEFT"
PG_COUNT=$(PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) FROM bad_t")
[ "$PG_COUNT" = "0" ] || cluster_fail "Postgres nhận dữ liệu dù duckdb_only bật: $PG_COUNT"

echo "PASS: COPY CSV có dòng sai (giá trị không phải số, sai số trường) bị DuckDB từ chối với thông báo rõ, không đổi số dòng, giao dịch có COPY lỗi được rollback, tùy chọn chưa hỗ trợ bị chặn, không sót file tạm"
