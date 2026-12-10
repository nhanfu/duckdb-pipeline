#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
STREAM=${STREAM:-1000000}
KEYS=${KEYS:-20}
MAX_OPEN=${MAX_OPEN:-$KEYS}
BINARY=${BINARY:-0}
BIN_ROWS=${BIN_ROWS:-100000}
WAIT_S=${WAIT_S:-600}
P1=${P1:-9621}
DB1=${DBNAME}
[ "$KEYS" -ge 1 ] && [ "$KEYS" -le 64 ] || { echo "FAIL: KEYS phải trong 1..64"; exit 1; }

printf '%s\n' \
  "db=$DB1 tables=readings:appender only=on listen=127.0.0.1:$P1" \
  "partition db=$DB1 name=tests1 key=test_id file=tests/test_{key}.duckdb max-open-files=$MAX_OPEN writer=appender" \
  "table db=$DB1 name=readings write=partition:tests1>appender read=partition:tests1" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
sleep 3

qp() { python3 "$CLIENT" 127.0.0.1 "$P1" "$TOKEN" "$1"; }
row() { qp "$1" | sed -n 2p | tr -s ' \t' ' ' | sed 's/ *$//'; }
rows() { qp "$1" | tail -n +2 | grep -v '^C ' | tr -s ' \t' '|' | sed 's/|$//'; }
file_val() { duckdb -noheader -csv "$1" "$2" | tail -n 1; }
KEYLIST=$(seq -s, 1 "$KEYS")

PSQL $DB1 "CREATE TABLE readings(id bigint PRIMARY KEY, test_id int4 NOT NULL, value double precision, ts timestamptz, note text)" >/dev/null
PSQL $DB1 "CREATE PUBLICATION duck_${DB1}_pub FOR TABLE readings WITH (publish = 'insert')" >/dev/null
lsn=""
for ((t = 0; t < WAIT_S; t++)); do
  lsn=$(row "SELECT lsn FROM _meta" 2>/dev/null || true)
  [ -n "$lsn" ] && [ "$lsn" != "0" ] && break
  sleep 1
done
[ -n "$lsn" ] && [ "$lsn" != "0" ] || cluster_fail "replicator chưa snapshot xong: $(tail -n 5 "$PG_LOG")"

CSV=$WORK/stream.csv
awk -v hi=$STREAM -v k=$KEYS 'BEGIN {
  for (i = 1; i <= hi; i++)
    printf "%d,%d,%.1f,2026-12-07 00:00:00+00,stream\n", i, i % k + 1, i * 0.5
}' > "$CSV"
WANT_ROWS=$(awk -v hi=$STREAM -v k=$KEYS 'BEGIN {
  for (j = 1; j <= k; j++) { c[j] = 0; s[j] = 0 }
  for (i = 1; i <= hi; i++) { c[i % k + 1]++; s[i % k + 1] += i }
  for (j = 1; j <= k; j++) if (c[j] > 0) printf "%d|%d|%d\n", j, c[j], s[j]
}')

copy_tag() { psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d $DB1 -At -v ON_ERROR_STOP=1 -c "$1" 2>&1; }
START_MS=$(date +%s%3N)
TAG=$(copy_tag "\\copy readings (id, test_id, value, ts, note) FROM '$CSV' WITH (FORMAT csv)") || cluster_fail "COPY CSV vào bảng partition lỗi: $TAG"
END_MS=$(date +%s%3N)
[ "$TAG" = "COPY $STREAM" ] || cluster_fail "command tag sai: '$TAG'"

EP_ROWS=$(rows "SELECT test_id, count(*), sum(id) FROM readings WHERE test_id IN ($KEYLIST) GROUP BY 1 ORDER BY 1")
[ "$EP_ROWS" = "$WANT_ROWS" ] || cluster_fail "endpoint theo test_id sai: [$EP_ROWS] cần [$WANT_ROWS]"
PG_ROUTED=$(PSQL $DB1 "SET duck.route_reads = on; SELECT test_id, count(*), sum(id) FROM readings WHERE test_id IN ($KEYLIST) GROUP BY 1 ORDER BY 1")
[ "$PG_ROUTED" = "$EP_ROWS" ] || cluster_fail "Postgres route_reads và endpoint khác nhau: PG [$PG_ROUTED] endpoint [$EP_ROWS]"
PG_HEAP=$(PSQL $DB1 "SET duck.route_reads = off; SELECT count(*) FROM readings")
[ "$PG_HEAP" = "0" ] || cluster_fail "heap Postgres nhận $PG_HEAP dòng dù only=on"

MS=$((END_MS - START_MS))
RATE=$(( STREAM * 1000 / (MS > 0 ? MS : 1) ))

BRATE=""
if [ "$BINARY" = "1" ]; then
  BIN=$WORK/stream.bin
  PSQL postgres "\\copy (SELECT g::bigint AS id, (g % $KEYS + 1)::int4 AS test_id, (g * 0.5)::float8 AS value, timestamptz '2026-12-07 00:00:00+00' AS ts, 'stream'::text AS note FROM generate_series($STREAM + 1, $STREAM + $BIN_ROWS) g) TO '$BIN' (FORMAT binary)" >/dev/null
  BSTART_MS=$(date +%s%3N)
  TAG=$(copy_tag "\\copy readings (id, test_id, value, ts, note) FROM '$BIN' (FORMAT binary)") || cluster_fail "COPY binary vào bảng partition lỗi: $TAG"
  BEND_MS=$(date +%s%3N)
  [ "$TAG" = "COPY $BIN_ROWS" ] || cluster_fail "command tag binary sai: '$TAG'"
  GOT=$(row "SELECT count(*) FROM readings WHERE test_id IN ($KEYLIST)")
  [ "$GOT" = "$((STREAM + BIN_ROWS))" ] || cluster_fail "sau COPY binary endpoint đếm $GOT, cần $((STREAM + BIN_ROWS))"
  BMS=$((BEND_MS - BSTART_MS))
  BRATE=$(( BIN_ROWS * 1000 / (BMS > 0 ? BMS : 1) ))
fi

cluster_stop
TOTAL=$([ "$BINARY" = "1" ] && echo $((STREAM + BIN_ROWS)) || echo "$STREAM")
SUM=0
for ((j = 1; j <= KEYS; j++)); do
  F=$WORK/tests/test_$j.duckdb
  [ -f "$F" ] || cluster_fail "thiếu file test $j"
  [ "$(file_val "$F" "SELECT count(*) FROM readings WHERE test_id <> $j")" = "0" ] || cluster_fail "file test $j có dòng test khác"
  SUM=$((SUM + $(file_val "$F" "SELECT count(*) FROM readings")))
done
[ "$SUM" = "$TOTAL" ] || cluster_fail "tổng dòng trong file partition $SUM, cần $TOTAL"
MAIN=$(file_val "$WORK/$DB1.duckdb" "SELECT count(*) FROM readings")
[ "$MAIN" = "0" ] || cluster_fail "DuckDB chính có $MAIN dòng partition"

echo "PERF COPY CSV vào bảng partition (only=on, $KEYS test_id, max-open-files=$MAX_OPEN): $STREAM dòng trong ${MS} ms, khoảng ${RATE} dòng/s (đầu-cuối, \\copy tới khi trả tag)"
[ -n "$BRATE" ] && echo "PERF COPY binary vào bảng partition (only=on, $KEYS test_id, max-open-files=$MAX_OPEN): $BIN_ROWS dòng trong ${BMS} ms, khoảng ${BRATE} dòng/s"
echo "PASS: COPY vào bảng partition only=on: file partition cộng lại $TOTAL dòng, mỗi file đúng test_id, DuckDB chính 0 dòng, endpoint khớp Postgres route_reads theo test_id, heap Postgres trống"
