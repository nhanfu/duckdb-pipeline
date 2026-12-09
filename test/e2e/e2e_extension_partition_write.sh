#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
PORT=${EPORT:-9605}

printf '%s\n' \
  "db=$DBNAME tables=readings:appender listen=127.0.0.1:$PORT" \
  "partition db=$DBNAME name=tests key=test_id file=tests/test_{key}.duckdb max-open-files=2" \
  "table db=$DBNAME name=readings write=partition:tests>appender read=partition:tests" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
sleep 3

wait_flush() {
  for ((t = 0; t < 60; t++)); do
    ok=$(PSQL $DBNAME "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) FROM pg_replication_slots WHERE slot_name = 'duck_$DBNAME'" 2>/dev/null || true)
    [ "$ok" = "t" ] && return 0
    sleep 1
  done
  cluster_fail "replicator chưa flush hết WAL: $(tail -n 5 "$PG_LOG")"
}

stop_pg() { "$PG_BIN/pg_ctl" -D "$D" -m fast stop >/dev/null; }
start_pg() { "$PG_BIN/pg_ctl" -D "$D" -l "$PG_LOG" -w start >/dev/null || cluster_fail "không khởi động lại được Postgres"; sleep 3; }
file_of() { find "$WORK" -path "*/tests/test_$1.duckdb" | head -n 1; }
count_of() {
  local f; f=$(file_of "$1")
  [ -n "$f" ] || { echo missing; return; }
  duckdb -noheader -csv "$f" "$2" | tail -n 1
}

PSQL $DBNAME "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_${DBNAME}_pub FOR TABLE readings" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT t, s FROM generate_series(1, 5) t, generate_series(1, 10) s" >/dev/null
wait_flush
stop_pg
for t in 1 2 3 4 5; do
  [ "$(count_of $t 'SELECT count(*) FROM readings')" = "10" ] || cluster_fail "test $t: batch 1 cần 10 dòng"
done
echo "batch 1 ok: 5 file × 10 dòng, max-open-files=2 đã đẩy LRU"
start_pg

PSQL $DBNAME "INSERT INTO readings SELECT t, s FROM generate_series(1, 5) t, generate_series(11, 20) s" >/dev/null
wait_flush
stop_pg
for t in 1 2 3 4 5; do
  [ "$(count_of $t 'SELECT count(*) FROM readings')" = "20" ] || cluster_fail "test $t: sau restart có $(count_of $t 'SELECT count(*) FROM readings') dòng, cần 20 (lặp hoặc mất)"
done
echo "batch 2 ok: sau restart không lặp dòng"
start_pg

PSQL $DBNAME "ALTER TABLE readings ADD COLUMN note text" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT 1, s, 'mới' FROM generate_series(21, 25) s" >/dev/null
wait_flush
stop_pg
[ "$(count_of 1 'SELECT count(*) FROM readings')" = "25" ] || cluster_fail "test 1 thiếu dòng sau DDL"
[ "$(count_of 1 "SELECT count(*) FROM readings WHERE note = 'mới'")" = "5" ] || cluster_fail "cột note không đến file test 1"
[ "$(count_of 3 'SELECT count(*) FROM readings')" = "20" ] || cluster_fail "test 3 bị đổi sau DDL"
cluster_stop
echo "PASS: partition ghi đúng theo test_id, LRU đóng file, không lặp sau restart, DDL đến file đang mở"
