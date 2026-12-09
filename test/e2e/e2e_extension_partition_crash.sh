#!/bin/bash
set -euo pipefail
EPORT=${EPORT:-9607}
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT

PG_INCLUDE=${PG_INCLUDE:-$("$PG_BIN/pg_config" --includedir-server)}
(cd "$ROOT" && zig build ext -Dpg_include="$PG_INCLUDE" -Dtest_hooks=true --prefix "$WORK/hook") || cluster_fail "không build được bản có test hook"
LIB=$WORK/hook/lib/libduck.so

printf '%s\n' \
  "db=$DBNAME tables=readings:appender listen=127.0.0.1:$EPORT" \
  "partition db=$DBNAME name=tests key=test_id file=tests/test_{key}.duckdb" \
  "table db=$DBNAME name=readings write=partition:tests>appender read=partition:tests" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
export DUCK_TEST_CRASH_AFTER_PARTS=$WORK/crash
cluster_start
sleep 3

wait_flush() {
  for ((t = 0; t < 90; t++)); do
    ok=$(PSQL $DBNAME "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) FROM pg_replication_slots WHERE slot_name = 'duck_$DBNAME'" 2>/dev/null || true)
    [ "$ok" = "t" ] && return 0
    sleep 1
  done
  cluster_fail "replicator chưa flush hết WAL: $(tail -n 5 "$PG_LOG")"
}

PSQL $DBNAME "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_${DBNAME}_pub FOR TABLE readings" >/dev/null
for ((t = 0; t < 60; t++)); do
  [ "$(PSQL $DBNAME "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'duck_$DBNAME'")" = "1" ] && break
  sleep 1
done
PSQL $DBNAME "INSERT INTO readings SELECT t, s FROM generate_series(1, 3) t, generate_series(1, 10) s" >/dev/null
wait_flush

touch "$WORK/crash"
PSQL $DBNAME "INSERT INTO readings SELECT t, s FROM generate_series(1, 3) t, generate_series(11, 20) s" >/dev/null
for ((t = 0; t < 30; t++)); do
  [ -e "$WORK/crash" ] || break
  sleep 1
done
[ ! -e "$WORK/crash" ] || cluster_fail "hook không chạy"
for ((t = 0; t < 60; t++)); do
  PSQL $DBNAME "SELECT 1" >/dev/null 2>&1 && break
  sleep 1
done
grep -q "test hook dừng tiến trình sau commit partition" "$PG_LOG" || cluster_fail "không thấy replicator dừng sau commit partition"
grep -q "was terminated by signal 9" "$PG_LOG" || cluster_fail "replicator không bị kill -9"
wait_flush

PSQL $DBNAME "INSERT INTO readings SELECT 2, s FROM generate_series(21, 25) s" >/dev/null
wait_flush
cluster_stop
for t in 1 3; do
  n=$(duckdb -noheader -csv "$WORK/tests/test_$t.duckdb" "SELECT count(*) FROM readings" | tail -n 1)
  [ "$n" = "20" ] || cluster_fail "test $t có $n dòng sau crash, cần 20"
done
n=$(duckdb -noheader -csv "$WORK/tests/test_2.duckdb" "SELECT count(*) FROM readings" | tail -n 1)
[ "$n" = "25" ] || cluster_fail "test 2 có $n dòng sau crash, cần 25"
d=$(duckdb -noheader -csv "$WORK/tests/test_2.duckdb" "SELECT count(*) - count(DISTINCT seq) FROM readings" | tail -n 1)
[ "$d" = "0" ] || cluster_fail "test 2 có $d dòng lặp"
echo "PASS: kill -9 giữa commit partition và commit file chính, sau restart không lặp dòng"
