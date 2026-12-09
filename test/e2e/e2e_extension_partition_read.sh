#!/bin/bash
set -euo pipefail
EPORT=${EPORT:-9606}
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT

printf '%s\n' \
  "db=$DBNAME tables=readings:appender listen=127.0.0.1:$EPORT" \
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
val() { q "$1" | sed -n 2p; }
expect() { local got; got=$(val "$1"); [ "$got" = "$2" ] || cluster_fail "$1 trả '$got', cần '$2'"; }
expect_err() { local got; got=$(q "$1" | tail -n 1); case "$got" in "E partition: "*) ;; *) cluster_fail "$1 phải bị từ chối, nhận '$got'" ;; esac; }

PSQL $DBNAME "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_${DBNAME}_pub FOR TABLE readings" >/dev/null
for ((t = 0; t < 60; t++)); do
  [ "$(PSQL $DBNAME "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'duck_$DBNAME'")" = "1" ] && break
  sleep 1
done
for t in 1 2 3 4 5; do
  PSQL $DBNAME "INSERT INTO readings SELECT $t, s FROM generate_series(1, 10) s" >/dev/null
done
wait_flush
[ -z "$(grep -h '^snapshot: [1-9]' "$PG_LOG")" ] || cluster_fail "dữ liệu phải đến qua stream, không qua snapshot"

expect "SELECT count(*) FROM readings WHERE test_id = 5" 10
expect "SELECT count(*) FROM readings WHERE test_id = 1" 10
expect "SELECT count(*) FROM readings WHERE seq <= 3 AND test_id IN (1, 5, 99)" 6
expect "SELECT count(*) FROM readings r WHERE r.test_id = '3'" 10
expect "SELECT (SELECT count(*) FROM readings WHERE test_id = 2) + (SELECT count(*) FROM readings WHERE test_id = 4)" 20
EMPTY=$(q "SELECT * FROM readings WHERE test_id = 99")
[ "$EMPTY" = "$(printf 'test_id\tseq\nC SELECT 0')" ] || cluster_fail "test không có file phải trả rỗng đúng cột, nhận '$EMPTY'"
echo "đọc ok: file đang mở, file đã đóng, IN gộp nhiều file, khóa không có file trả rỗng"

expect_err "SELECT count(*) FROM readings"
expect_err "SELECT count(*) FROM readings WHERE seq = 1 OR test_id = 1"
expect_err "SELECT count(*) FROM readings a JOIN readings b USING (seq) WHERE test_id = 1"
expect_err "SELECT count(*) FROM readings WHERE test_id = 1 AND seq IN (SELECT seq FROM readings)"
expect_err "INSERT INTO readings VALUES (1, 1)"
echo "từ chối ok: thiếu điều kiện test_id, OR, JOIN không ghi bảng, subquery không lọc, ghi trực tiếp"

PSQL $DBNAME "INSERT INTO readings SELECT 5, s FROM generate_series(11, 15) s" >/dev/null
wait_flush
expect "SELECT count(*) FROM readings WHERE test_id = 5" 15
PSQL $DBNAME "INSERT INTO readings SELECT 5, s FROM generate_series(16, 17) s" >/dev/null
wait_flush
expect "SELECT max(seq) FROM readings WHERE test_id = 5" 17
echo "đọc mới ok: writer mở lại file sau khi bị đọc, đọc thấy dữ liệu vừa ghi"

PSQL $DBNAME "ALTER TABLE readings ADD COLUMN note text" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT 5, s, 'mới' FROM generate_series(18, 20) s" >/dev/null
wait_flush
expect "SELECT count(*)::VARCHAR || '/' || count(note)::VARCHAR FROM readings WHERE test_id IN (1, 5)" "30/3"
HDR=$(q "SELECT * FROM readings WHERE test_id = 1 LIMIT 1" | head -n 1)
[ "$HDR" = "$(printf 'test_id\tseq\tnote')" ] || cluster_fail "file cũ thiếu cột note phải trả NULL, header '$HDR'"
expect "SELECT count(*) FROM readings WHERE test_id = 5 AND note = 'mới'" 3

cluster_stop
for t in 1 2 3 4; do
  n=$(duckdb -noheader -csv "$WORK/tests/test_$t.duckdb" "SELECT count(*) FROM readings" | tail -n 1)
  [ "$n" = "10" ] || cluster_fail "test $t có $n dòng sau khi đọc, cần 10"
done
n=$(duckdb -noheader -csv "$WORK/tests/test_5.duckdb" "SELECT count(*) FROM readings" | tail -n 1)
[ "$n" = "20" ] || cluster_fail "test 5 có $n dòng, cần 20"
echo "PASS: endpoint đọc bảng partition theo test_id (file mở/đóng/thiếu), từ chối truy vấn không có test_id, schema cũ trả NULL"
