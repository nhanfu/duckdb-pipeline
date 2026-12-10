#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
P1=${P1:-9611}
WRITER=${WRITER:-appender}
DB1=${DBNAME}

printf '%s\n' \
  "db=$DB1 tables=readings:appender only=on listen=127.0.0.1:$P1" \
  "partition db=$DB1 name=tests1 key=test_id file=tests/test_{key}.duckdb max-open-files=2 writer=$WRITER" \
  "table db=$DB1 name=readings write=partition:tests1>appender read=partition:tests1" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
sleep 3

qp() { python3 "$CLIENT" 127.0.0.1 "$P1" "$TOKEN" "$1"; }
row() { qp "$1" | sed -n 2p | tr -s ' \t' ' ' | sed 's/ *$//'; }
file_val() { duckdb -noheader -csv "$1" "$2" | tail -n 1; }

PSQL $DB1 "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v float8, note text)" >/dev/null
PSQL $DB1 "CREATE PUBLICATION duck_${DB1}_pub FOR TABLE readings WITH (publish = 'insert')" >/dev/null
lsn=""
for ((t = 0; t < 60; t++)); do
  lsn=$(row "SELECT lsn FROM _meta" 2>/dev/null || true)
  [ -n "$lsn" ] && [ "$lsn" != "0" ] && break
  sleep 1
done
[ -n "$lsn" ] && [ "$lsn" != "0" ] || cluster_fail "replicator chưa snapshot xong: $(tail -n 5 "$PG_LOG")"

PSQL $DB1 "INSERT INTO readings VALUES (1, 1, 0.5, 'ins'), (2, 1, 1.5, 'ins')" >/dev/null || cluster_fail "INSERT qua Postgres lỗi"
[ "$(row "SELECT count(*) FROM readings WHERE test_id IN (1, 2)")" = "2" ] || cluster_fail "INSERT qua Postgres không vào partition"
echo "INSERT qua Postgres vào bảng partition đúng"

BIN=$WORK/src.bin
CSV=$WORK/src.csv
PSQL postgres "\\copy (SELECT CASE WHEN g <= 30 THEN 1 ELSE 2 END::int4 AS test_id, (100 + g)::int4 AS seq, (g * 0.5)::float8 AS v, CASE WHEN g = 1 THEN NULL WHEN g = 2 THEN 'o''brien' ELSE 'b' || g END AS note FROM generate_series(1, 50) g) TO '$BIN' (FORMAT binary)" >/dev/null
PSQL postgres "\\copy (SELECT CASE WHEN g <= 10 THEN 2 ELSE 3 END::int4 AS test_id, (200 + g)::int4 AS seq, (g * 0.25)::float8 AS v, CASE WHEN g = 1 THEN NULL WHEN g = 2 THEN 'a,b \"c\"' ELSE 'c' || g END AS note FROM generate_series(1, 40) g) TO '$CSV' (FORMAT csv, HEADER true)" >/dev/null

copy_tag() { psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d $DB1 -A -v ON_ERROR_STOP=1 -c "$1" 2>&1; }
OUT=$(copy_tag "\\copy readings (test_id, seq, v, note) FROM '$BIN' (FORMAT binary)") || cluster_fail "COPY binary vào bảng partition lỗi: $OUT"
[ "$OUT" = "COPY 50" ] || cluster_fail "tag COPY binary sai: $OUT"
OUT=$(copy_tag "\\copy readings (test_id, seq, v, note) FROM '$CSV' (FORMAT csv, HEADER true)") || cluster_fail "COPY CSV vào bảng partition lỗi: $OUT"
[ "$OUT" = "COPY 40" ] || cluster_fail "tag COPY CSV sai: $OUT"
echo "COPY binary và CSV trả tag đúng"

if printf 'BEGIN;\n\\copy readings (test_id, seq, v, note) FROM '"'$BIN'"' (FORMAT binary)\nCOMMIT;\n' | psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d $DB1 -Atq -v ON_ERROR_STOP=1 >/dev/null 2>"$WORK/err.txt"; then
  cluster_fail "COPY trong BEGIN vào bảng partition không bị từ chối"
fi
grep -q "partition: .*BEGIN" "$WORK/err.txt" || cluster_fail "COPY trong BEGIN bị từ chối sai lý do: $(cat "$WORK/err.txt")"
echo "COPY trong BEGIN bị từ chối như INSERT"

[ "$(row "SELECT count(*), sum(seq) FROM readings WHERE test_id = 1")" = "31 3466" ] || cluster_fail "endpoint test 1 sai: $(row "SELECT count(*), sum(seq) FROM readings WHERE test_id = 1")"
[ "$(row "SELECT count(*), sum(seq) FROM readings WHERE test_id = 2")" = "31 4866" ] || cluster_fail "endpoint test 2 sai: $(row "SELECT count(*), sum(seq) FROM readings WHERE test_id = 2")"
[ "$(row "SELECT count(*), sum(seq) FROM readings WHERE test_id = 3")" = "30 6765" ] || cluster_fail "endpoint test 3 sai: $(row "SELECT count(*), sum(seq) FROM readings WHERE test_id = 3")"
[ "$(row "SELECT note FROM readings WHERE test_id = 1 AND seq = 102 LIMIT 1")" = "o'brien" ] || cluster_fail "chuỗi nháy đơn sai"
[ "$(row "SELECT count(*) FROM readings WHERE test_id = 1 AND note IS NULL")" = "1" ] || cluster_fail "NULL binary sai: $(row "SELECT count(*) FROM readings WHERE test_id = 1 AND note IS NULL")"
[ "$(row "SELECT count(*) FROM readings WHERE test_id = 2 AND note IS NULL")" = "1" ] || cluster_fail "NULL CSV sai: $(row "SELECT count(*) FROM readings WHERE test_id = 2 AND note IS NULL")"
[ "$(qp "SELECT note FROM readings WHERE test_id = 2 AND seq = 202" | sed -n 2p)" = 'a,b "c"' ] || cluster_fail "chuỗi CSV có dấu phẩy và nháy kép sai"
BIG=$WORK/big.csv
PSQL postgres "\\copy (SELECT 10 + g % 3 AS test_id, g AS seq, g * 0.5 AS v, 'n' || g AS note FROM generate_series(1, 10000) g) TO '$BIG' (FORMAT csv)" >/dev/null
OUT=$(copy_tag "\\copy readings (test_id, seq, v, note) FROM '$BIG' (FORMAT csv)") || cluster_fail "COPY CSV 10000 dòng vào bảng partition lỗi: $OUT"
[ "$OUT" = "COPY 10000" ] || cluster_fail "tag COPY CSV 10000 dòng sai: $OUT"
BIG_WANT=$(printf '10|3333|16668333|8334166.5\n11|3334|16671667|8335833.5\n12|3333|16665000|8332500.0')
BIG_ROWS=$(qp "SELECT test_id, count(*), sum(seq), sum(v) FROM readings WHERE test_id IN (10, 11, 12) GROUP BY 1 ORDER BY 1" | tail -n +2 | grep -v '^C ' | tr -s ' \t' '|' | sed 's/|$//')
[ "$BIG_ROWS" = "$BIG_WANT" ] || cluster_fail "COPY CSV 10000 dòng sai: [$BIG_ROWS] cần [$BIG_WANT]"
echo "COPY CSV 10000 dòng (nhiều chunk, 3 khóa) đúng số dòng và tổng theo test_id"

BADP=$WORK/badp.csv
{ seq 1 5000 | awk '{ printf "%d,%d,0.5,a\n", 20 + $1 % 2, $1 }'; printf '20,abc,0.5,c\n'; } > "$BADP"
if OUT=$(copy_tag "\\copy readings (test_id, seq, v, note) FROM '$BADP' (FORMAT csv)"); then
  cluster_fail "COPY CSV có dòng sai vào bảng partition không bị từ chối: $OUT"
fi
echo "$OUT" | tr '\n' ' ' | grep -q "DuckDB từ chối.*abc" || cluster_fail "COPY CSV dòng sai báo lỗi không rõ: $OUT"
[ "$(row "SELECT count(*) FROM readings WHERE test_id IN (20, 21)")" = "0" ] || cluster_fail "COPY CSV dòng sai vẫn ghi dữ liệu"
echo "COPY CSV có dòng sai vào bảng partition bị từ chối, không ghi dòng nào: $(echo "$OUT" | head -n 1)"

PG_ROWS=$(PSQL $DB1 "SET duck.route_reads = on; SELECT test_id, count(*), sum(seq), CAST(round(sum(v) * 100) AS bigint) FROM readings WHERE test_id IN (1, 2, 3) GROUP BY 1 ORDER BY 1")
EP_ROWS=$(qp "SELECT test_id, count(*), sum(seq), CAST(round(sum(v) * 100) AS bigint) FROM readings WHERE test_id IN (1, 2, 3) GROUP BY 1 ORDER BY 1" | tail -n +2 | grep -v '^C ' | tr -s ' \t' '|' | sed 's/|$//')
[ "$PG_ROWS" = "$EP_ROWS" ] || cluster_fail "Postgres và endpoint khác nhau: PG [$PG_ROWS] endpoint [$EP_ROWS]"
echo "đọc qua Postgres và endpoint khớp"

cluster_stop
for t in 1 2 3; do
  [ -f "$WORK/tests/test_$t.duckdb" ] || cluster_fail "thiếu file test $t"
done
F1=$(file_val "$WORK/tests/test_1.duckdb" "SELECT count(*) FROM readings")
F2=$(file_val "$WORK/tests/test_2.duckdb" "SELECT count(*) FROM readings")
F3=$(file_val "$WORK/tests/test_3.duckdb" "SELECT count(*) FROM readings")
MAIN=$(file_val "$WORK/$DB1.duckdb" "SELECT count(*) FROM readings")
echo "file test_1=$F1 test_2=$F2 test_3=$F3 main=$MAIN"
[ "$F1" = "31" ] || cluster_fail "file test 1 có $F1 dòng, cần 31"
[ "$F2" = "31" ] || cluster_fail "file test 2 có $F2 dòng, cần 31"
[ "$F3" = "30" ] || cluster_fail "file test 3 có $F3 dòng, cần 30"
[ "$(file_val "$WORK/tests/test_2.duckdb" "SELECT count(*) FROM readings WHERE test_id <> 2")" = "0" ] || cluster_fail "file test 2 có dòng test khác"
[ "$MAIN" = "0" ] || cluster_fail "DuckDB chính có $MAIN dòng partition"
echo "PASS: COPY binary và CSV vào bảng partition ghi theo test_id vào đúng file, DuckDB chính không giữ dòng, tag COPY đúng, COPY trong BEGIN bị từ chối"
