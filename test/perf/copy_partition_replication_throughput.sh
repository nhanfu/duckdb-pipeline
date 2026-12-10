#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
STREAM=${STREAM:-1000000}
KEYS=${KEYS:-20}
MAX_OPEN=${MAX_OPEN:-$KEYS}
WAIT_S=${WAIT_S:-600}
P1=${P1:-9622}
DB1=${DBNAME}
[ "$KEYS" -ge 1 ] && [ "$KEYS" -le 64 ] || { echo "FAIL: KEYS phải trong 1..64"; exit 1; }

printf '%s\n' \
  "db=$DB1 tables=readings:appender only=off listen=127.0.0.1:$P1" \
  "partition db=$DB1 name=tests1 key=test_id file=tests/test_{key}.duckdb max-open-files=$MAX_OPEN" \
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

START_MS=$(date +%s%3N)
PSQL $DB1 "\\copy readings (id, test_id, value, ts, note) FROM '$CSV' WITH (FORMAT csv)" >/dev/null || cluster_fail "COPY CSV vào Postgres lỗi"
COPY_MS=$(date +%s%3N)
GOT=""
for ((t = 0; t < WAIT_S * 10; t++)); do
  GOT=$(row "SELECT count(*) FROM readings WHERE test_id IN ($KEYLIST)" 2>/dev/null || true)
  [ "$GOT" = "$STREAM" ] && break
  sleep 0.1
done
END_MS=$(date +%s%3N)
[ "$GOT" = "$STREAM" ] || cluster_fail "replicator chưa đưa đủ dòng vào partition sau ${WAIT_S}s: endpoint đếm '$GOT' / $STREAM"

PG_ROWS=$(PSQL $DB1 "SET duck.route_reads = off; SELECT test_id, count(*), sum(id) FROM readings GROUP BY 1 ORDER BY 1")
EP_ROWS=$(rows "SELECT test_id, count(*), sum(id) FROM readings WHERE test_id IN ($KEYLIST) GROUP BY 1 ORDER BY 1")
[ "$PG_ROWS" = "$EP_ROWS" ] || cluster_fail "Postgres và endpoint khác nhau theo test_id: PG [$PG_ROWS] endpoint [$EP_ROWS]"
[ "$(PSQL $DB1 "SELECT count(*) FROM readings")" = "$STREAM" ] || cluster_fail "heap Postgres không đủ $STREAM dòng"

cluster_stop
SUM=0
for ((j = 1; j <= KEYS; j++)); do
  F=$WORK/tests/test_$j.duckdb
  [ -f "$F" ] || cluster_fail "thiếu file test $j"
  [ "$(file_val "$F" "SELECT count(*) FROM readings WHERE test_id <> $j")" = "0" ] || cluster_fail "file test $j có dòng test khác"
  SUM=$((SUM + $(file_val "$F" "SELECT count(*) FROM readings")))
done
[ "$SUM" = "$STREAM" ] || cluster_fail "tổng dòng trong file partition $SUM, cần $STREAM"
MAIN=$(file_val "$WORK/$DB1.duckdb" "SELECT count(*) FROM readings")
[ "$MAIN" = "0" ] || cluster_fail "DuckDB chính có $MAIN dòng partition"

MS=$((END_MS - START_MS))
RATE=$(( STREAM * 1000 / (MS > 0 ? MS : 1) ))
echo "PERF COPY CSV vào bảng partition qua replication (only=off, $KEYS test_id, max-open-files=$MAX_OPEN): $STREAM dòng trong ${MS} ms, khoảng ${RATE} dòng/s (đầu-cuối, gồm COPY Postgres $((COPY_MS - START_MS)) ms và chờ endpoint)"
echo "PASS: COPY CSV qua replication vào bảng partition: file partition cộng lại $STREAM dòng, mỗi file đúng test_id, DuckDB chính 0 dòng, endpoint khớp Postgres theo test_id"
