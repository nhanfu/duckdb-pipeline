#!/bin/bash
set -euo pipefail
EPORT=${EPORT:-9608}
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT

printf '%s\n' \
  "db=$DBNAME tables=readings:appender listen=127.0.0.1:$EPORT" \
  "partition db=$DBNAME name=tests key=test_id file=tests/test_{key}.duckdb" \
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
count_of() { duckdb -noheader -csv "$WORK/tests/test_$1.duckdb" "SELECT count(*) FROM readings" | tail -n 1; }

PSQL $DBNAME "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_${DBNAME}_pub FOR TABLE readings WITH (publish = 'insert')" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT t, s FROM generate_series(1, 3) t, generate_series(1, 10) s" >/dev/null
wait_flush
PSQL $DBNAME "DELETE FROM readings WHERE test_id = 3" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT t, s FROM generate_series(1, 2) t, generate_series(11, 15) s" >/dev/null
"$PG_BIN/pg_ctl" -D "$D" -m fast stop >/dev/null
[ -f "$WORK/tests/test_3.duckdb" ] || cluster_fail "thiếu file test 3 trước snapshot"
duckdb "$WORK/tests/test_9.duckdb" "CREATE TABLE readings(test_id INTEGER, seq INTEGER); INSERT INTO readings VALUES (9, 1)" >/dev/null 2>&1
rm -f "$WORK/$DBNAME.duckdb" "$WORK/$DBNAME.duckdb.wal"

"$PG_BIN/pg_ctl" -D "$D" -l "$PG_LOG" -w start >/dev/null || cluster_fail "không khởi động lại được Postgres"
sleep 3
wait_flush
cluster_stop
grep -q "snapshot: xóa 3 file partition tests cũ, giữ 1 file không có dấu partition" "$PG_LOG" || cluster_fail "không thấy dòng dọn file partition cũ"
[ ! -e "$WORK/tests/test_3.duckdb" ] || cluster_fail "file test 3 cũ phải bị xóa khi snapshot"
[ "$(count_of 1)" = "15" ] || cluster_fail "test 1 có $(count_of 1) dòng sau snapshot, cần 15"
[ "$(count_of 2)" = "15" ] || cluster_fail "test 2 có $(count_of 2) dòng sau snapshot, cần 15"
[ "$(count_of 9)" = "1" ] || cluster_fail "file không có dấu partition phải được giữ nguyên"
echo "PASS: snapshot xóa file partition cũ có dấu, dựng lại từ snapshot, giữ file lạ"
