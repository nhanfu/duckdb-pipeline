#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
ROWS=${ROWS:-1200}
TIMEOUT_S=${TIMEOUT_S:-60}
COLS="id, customer, qty, small, price, ratio, ok, flag, ts, tstz"

cluster_init "duck.tables = 'copy_t:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE copy_t(id bigint PRIMARY KEY, customer text, qty int4, small int2, price float8, ratio real, ok boolean, flag bit(1), ts timestamp, tstz timestamptz)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE copy_t" >/dev/null
PSQL $DBNAME "CREATE TABLE src(id bigint, customer text, qty int4, small int2, price float8, ratio real, ok boolean, flag bit(1), ts timestamp, tstz timestamptz)" >/dev/null
PSQL $DBNAME "INSERT INTO src
  SELECT g,
    CASE WHEN g = 1 THEN NULL WHEN g = 2 THEN 'o''brien' WHEN g = 6 THEN 'a,b \"c\"' || chr(10) || 'line2' WHEN g = 8 THEN '' WHEN g = 9 THEN 'NULL' ELSE 'n' || g END,
    g * 2,
    (g % 100)::int2,
    CASE WHEN g = 3 THEN 'NaN'::float8 ELSE g * 0.5 END,
    CASE WHEN g = 5 THEN NULL ELSE (g / 2.0)::real END,
    g % 2 = 0,
    CASE WHEN g = 1 THEN NULL WHEN g % 2 = 1 THEN B'1' ELSE B'0' END,
    timestamp '1999-12-31 23:59:59.999999' + g * interval '1 second',
    timestamptz '2026-12-08 00:00:00+00' + g * interval '1 minute'
  FROM generate_series(1, $ROWS) g" >/dev/null

CSV1=$WORK/src.csv
CSV2=$WORK/src_pipe.csv
PSQL $DBNAME "\\copy src ($COLS) TO '$CSV1' (FORMAT csv)" >/dev/null
PSQL $DBNAME "\\copy src ($COLS) TO '$CSV2' (FORMAT csv, HEADER true, DELIMITER '|', NULL 'NULL')" >/dev/null

for ((t = 0; t < TIMEOUT_S; t++)); do
  [ "$(q "SELECT count(*) FROM copy_t" 2>/dev/null | sed -n 2p)" = "0" ] && break
  sleep 1
done

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(PSQL $DBNAME "SHOW duck.duckdb_only")" = "on" ] || cluster_fail "không bật được duck.duckdb_only"

EXPECT_N=$(PSQL $DBNAME "SELECT count(*) FROM src")
EXPECT_SUM=$(PSQL $DBNAME "SELECT sum(id) FROM src")
EXPECT_QTY=$(PSQL $DBNAME "SELECT sum(qty) FROM src")
EXPECT_FLAG=$(PSQL $DBNAME "SELECT count(*) FROM src WHERE flag = B'1'")
EXPECT_RNULL=$(PSQL $DBNAME "SELECT count(*) FROM src WHERE ratio IS NULL")
EXPECT_MULTI=$(PSQL $DBNAME "SELECT md5(customer) FROM src WHERE id = 6")

check() {
  local label=$1
  DK_N=$(q "SELECT count(*) FROM copy_t" | sed -n 2p)
  DK_SUM=$(q "SELECT sum(id) FROM copy_t" | sed -n 2p)
  DK_QTY=$(q "SELECT sum(qty) FROM copy_t" | sed -n 2p)
  [ "$DK_N" = "$EXPECT_N" ] || cluster_fail "$label: DuckDB đếm $DK_N, mong đợi $EXPECT_N"
  [ "$DK_SUM" = "$EXPECT_SUM" ] || cluster_fail "$label: tổng id DuckDB $DK_SUM, mong đợi $EXPECT_SUM"
  [ "$DK_QTY" = "$EXPECT_QTY" ] || cluster_fail "$label: tổng qty DuckDB $DK_QTY, mong đợi $EXPECT_QTY"
  DK_NULL=$(q "SELECT count(*) FROM copy_t WHERE customer IS NULL" | sed -n 2p)
  [ "$DK_NULL" = "1" ] || cluster_fail "$label: NULL không vào đúng: $DK_NULL"
  DK_RNULL=$(q "SELECT count(*) FROM copy_t WHERE ratio IS NULL" | sed -n 2p)
  [ "$DK_RNULL" = "$EXPECT_RNULL" ] || cluster_fail "$label: NULL cột real sai: $DK_RNULL, mong đợi $EXPECT_RNULL"
  DK_QUOTE=$(q "SELECT customer FROM copy_t WHERE id = 2" | sed -n 2p)
  [ "$DK_QUOTE" = "o'brien" ] || cluster_fail "$label: chuỗi có dấu nháy sai: '$DK_QUOTE'"
  DK_MULTI=$(q "SELECT md5(customer) FROM copy_t WHERE id = 6" | sed -n 2p)
  [ "$DK_MULTI" = "$EXPECT_MULTI" ] || cluster_fail "$label: chuỗi có phẩy, nháy kép, xuống dòng sai: md5 $DK_MULTI, mong đợi $EXPECT_MULTI"
  DK_EMPTY=$(q "SELECT customer IS NOT NULL AND customer = '' FROM copy_t WHERE id = 8" | sed -n 2p)
  [ "$DK_EMPTY" = "true" ] || cluster_fail "$label: chuỗi rỗng bị đổi thành NULL: '$DK_EMPTY'"
  DK_LIT=$(q "SELECT customer FROM copy_t WHERE id = 9" | sed -n 2p)
  [ "$DK_LIT" = "NULL" ] || cluster_fail "$label: chuỗi 'NULL' sai: '$DK_LIT'"
  DK_NAN=$(q "SELECT isnan(price) FROM copy_t WHERE id = 3" | sed -n 2p)
  [ "$DK_NAN" = "true" ] || cluster_fail "$label: NaN không vào đúng: '$DK_NAN'"
  DK_FLAG=$(q "SELECT count(*) FROM copy_t WHERE flag" | sed -n 2p)
  [ "$DK_FLAG" = "$EXPECT_FLAG" ] || cluster_fail "$label: bit(1) sai: DuckDB $DK_FLAG, mong đợi $EXPECT_FLAG"
  DK_TS=$(q "SELECT ts FROM copy_t WHERE id = 4" | sed -n 2p)
  [ "$DK_TS" = "$(PSQL $DBNAME "SELECT ts FROM src WHERE id = 4")" ] || cluster_fail "$label: timestamp sai: '$DK_TS'"
  DK_TSTZ=$(q "SELECT epoch_us(tstz) FROM copy_t WHERE id = 7" | sed -n 2p)
  PG_TSTZ=$(PSQL $DBNAME "SELECT (extract(epoch from tstz) * 1000000)::bigint FROM src WHERE id = 7")
  [ "$DK_TSTZ" = "$PG_TSTZ" ] || cluster_fail "$label: timestamptz sai: DuckDB $DK_TSTZ, Postgres $PG_TSTZ"
  PG_COUNT=$(PSQL $DBNAME "SET duck.route_reads = off; SELECT count(*) FROM copy_t")
  [ "$PG_COUNT" = "0" ] || cluster_fail "$label: Postgres nhận dữ liệu dù duckdb_only bật: $PG_COUNT"
}

COPY_OUT=$(PSQL $DBNAME "\\copy copy_t ($COLS) FROM '$CSV1' (FORMAT csv)" 2>&1) \
  || cluster_fail "COPY CSV vào bảng DuckDB lỗi: $COPY_OUT"
check "csv mặc định"

PSQL $DBNAME "DELETE FROM copy_t" >/dev/null
[ "$(q "SELECT count(*) FROM copy_t" | sed -n 2p)" = "0" ] || cluster_fail "DELETE trên DuckDB không xóa hết"

COPY_TAG=$(psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d $DBNAME -At -v ON_ERROR_STOP=1 -c "\\copy copy_t ($COLS) FROM '$CSV2' (FORMAT csv, HEADER true, DELIMITER '|', NULL 'NULL')" 2>&1) \
  || cluster_fail "COPY CSV header/delimiter/null vào DuckDB lỗi: $COPY_TAG"
[ "$COPY_TAG" = "COPY $ROWS" ] || cluster_fail "command tag sai: '$COPY_TAG', mong đợi 'COPY $ROWS'"
check "csv header, delimiter |, null NULL"

LEFT=$(find "$D" -maxdepth 1 -name "duck_copy_*" | wc -l)
[ "$LEFT" = "0" ] || cluster_fail "file tạm COPY CSV còn sót trong data directory: $LEFT"

echo "PASS: COPY CSV vào DuckDB khi duckdb_only bật, $ROWS dòng, hai biến thể (mặc định và HEADER, DELIMITER '|', NULL 'NULL'), command tag COPY $ROWS, NULL, chuỗi rỗng, chuỗi có phẩy/nháy/xuống dòng, NaN, bit(1), timestamp, timestamptz khớp, Postgres không nhận dữ liệu, không sót file tạm"
