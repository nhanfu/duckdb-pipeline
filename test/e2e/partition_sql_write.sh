#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
P1=${P1:-9611}
P2=${P2:-9612}
DB1=${DBNAME}
DB2=${DBNAME}_app

printf '%s\n' \
  "db=$DB1 tables=readings:appender only=on listen=127.0.0.1:$P1" \
  "db=$DB2 tables=readings:appender only=on listen=127.0.0.1:$P2" \
  "partition db=$DB1 name=tests1 key=test_id file=tests_ins/test_{key}.duckdb max-open-files=2 writer=insert" \
  "partition db=$DB2 name=tests2 key=test_id file=tests_app/test_{key}.duckdb max-open-files=2 writer=appender" \
  "table db=$DB1 name=readings write=partition:tests1>appender read=partition:tests1" \
  "table db=$DB2 name=readings write=partition:tests2>appender read=partition:tests2" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
PSQL postgres "CREATE DATABASE $DB2" >/dev/null
sleep 3

qp() { python3 "$CLIENT" 127.0.0.1 "$1" "$TOKEN" "$2"; }
row() { qp "$1" "$2" | sed -n 2p | tr -s ' \t' ' ' | sed 's/ *$//'; }
is_err() { qp "$1" "$2" | head -n 1 | grep -q "^E partition: "; }
pg_rejects() { ! PSQL "$1" "$2" >/dev/null 2>"$WORK/err.txt" && grep -q "$3" "$WORK/err.txt"; }
file_val() { duckdb -noheader -csv "$1" "$2" | tail -n 1; }

check_case() {
  local db=$1 port=$2 dir=$3 mode=$4
  PSQL $db "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v float8)" >/dev/null
  PSQL $db "CREATE PUBLICATION duck_${db}_pub FOR TABLE readings WITH (publish = 'insert')" >/dev/null
  local lsn=""
  for ((t = 0; t < 60; t++)); do
    lsn=$(row $port "SELECT lsn FROM _meta" 2>/dev/null || true)
    [ -n "$lsn" ] && [ "$lsn" != "0" ] && break
    sleep 1
  done
  [ -n "$lsn" ] && [ "$lsn" != "0" ] || cluster_fail "$mode: replicator chưa snapshot xong: $(tail -n 5 "$PG_LOG")"

  PSQL $db "INSERT INTO readings VALUES (1, 1, 0.5), (1, 2, 1.5), (2, 1, 2.5)" >/dev/null || cluster_fail "$mode: INSERT VALUES qua Postgres lỗi"
  PSQL $db "INSERT INTO readings SELECT t, s, s * 0.5 FROM generate_series(1, 3) AS a(t), generate_series(10, 109) AS b(s)" >/dev/null || cluster_fail "$mode: INSERT SELECT qua Postgres lỗi"
  qp $port "INSERT INTO readings (seq, test_id) VALUES (500, 3)" | head -n 1 | grep -q "^C INSERT 0 1" || cluster_fail "$mode: INSERT qua endpoint lỗi"

  [ "$(row $port "SELECT count(*), sum(seq) FROM readings WHERE test_id = 1")" = "102 5953" ] || cluster_fail "$mode: test 1 sai: $(row $port "SELECT count(*), sum(seq) FROM readings WHERE test_id = 1")"
  [ "$(row $port "SELECT count(*), sum(seq) FROM readings WHERE test_id = 2")" = "101 5951" ] || cluster_fail "$mode: test 2 sai"
  [ "$(row $port "SELECT count(*), sum(seq), count(v) FROM readings WHERE test_id = 3")" = "101 6450 100" ] || cluster_fail "$mode: test 3 sai: $(row $port "SELECT count(*), sum(seq), count(v) FROM readings WHERE test_id = 3")"
  [ "$(row $port "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3)")" = "304" ] || cluster_fail "$mode: IN sai"
  echo "$mode: INSERT VALUES và INSERT SELECT ghi đúng theo test_id"

  pg_rejects $db "UPDATE readings SET v = 0 WHERE test_id = 1" "partition: " || cluster_fail "$mode: UPDATE không bị từ chối: $(cat "$WORK/err.txt")"
  pg_rejects $db "DELETE FROM readings WHERE test_id = 1" "partition: " || cluster_fail "$mode: DELETE không bị từ chối: $(cat "$WORK/err.txt")"
  pg_rejects $db "INSERT INTO readings VALUES (1, 900, 0) RETURNING seq" "RETURNING" || cluster_fail "$mode: RETURNING qua Postgres không bị từ chối"
  if printf 'BEGIN;\nINSERT INTO readings VALUES (1, 901, 0);\nCOMMIT;\n' | psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d $db -Atq -v ON_ERROR_STOP=1 >/dev/null 2>"$WORK/err.txt"; then
    cluster_fail "$mode: INSERT trong BEGIN không bị từ chối"
  fi
  grep -q "partition: .*BEGIN" "$WORK/err.txt" || cluster_fail "$mode: INSERT trong BEGIN bị từ chối sai lý do: $(cat "$WORK/err.txt")"
  is_err $port "INSERT INTO readings VALUES (1, 902, 0) RETURNING seq" || cluster_fail "$mode: RETURNING qua endpoint không bị từ chối"
  is_err $port "INSERT INTO readings VALUES (NULL, 903, 0)" || cluster_fail "$mode: khóa NULL không bị từ chối"
  is_err $port "INSERT INTO readings VALUES (1, 904, 0) ON CONFLICT DO NOTHING" || cluster_fail "$mode: ON CONFLICT không bị từ chối"
  is_err $port "INSERT INTO readings DEFAULT VALUES" || cluster_fail "$mode: DEFAULT VALUES không bị từ chối"
  is_err $port "UPDATE readings SET v = 1 WHERE test_id = 1" || cluster_fail "$mode: UPDATE qua endpoint không bị từ chối"
  is_err $port "DELETE FROM readings WHERE test_id = 1" || cluster_fail "$mode: DELETE qua endpoint không bị từ chối"
  is_err $port "INSERT INTO readings VALUES (1, 905)" || cluster_fail "$mode: thiếu cột không bị từ chối"
  [ "$(row $port "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3)")" = "304" ] || cluster_fail "$mode: câu bị từ chối vẫn ghi dữ liệu"
  echo "$mode: UPDATE, DELETE, RETURNING, ON CONFLICT, DEFAULT VALUES, INSERT trong BEGIN, khóa NULL bị từ chối"

  PSQL $db "ALTER TABLE readings ADD COLUMN note text" >/dev/null || cluster_fail "$mode: ALTER lỗi"
  PSQL $db "INSERT INTO readings VALUES (1, 1000, 1, 'mới'), (4, 1, 1, 'bốn')" >/dev/null || cluster_fail "$mode: INSERT sau ALTER lỗi"
  [ "$(row $port "SELECT count(*), count(note) FROM readings WHERE test_id = 1")" = "103 1" ] || cluster_fail "$mode: test 1 sau ALTER sai: $(row $port "SELECT count(*), count(note) FROM readings WHERE test_id = 1")"
  [ "$(row $port "SELECT count(*), max(note) FROM readings WHERE test_id = 4")" = "1 bốn" ] || cluster_fail "$mode: test 4 sau ALTER sai"
  [ "$(row $port "SELECT count(*) FROM readings WHERE test_id = 2 AND note IS NULL")" = "101" ] || cluster_fail "$mode: test 2 sau ALTER sai"
  echo "$mode: ALTER ADD COLUMN rồi ghi tiếp đúng"

  PSQL $db "ALTER TABLE readings ADD COLUMN ts timestamptz" >/dev/null || cluster_fail "$mode: ALTER ts lỗi"
  PSQL $db "INSERT INTO readings VALUES (5, 1, 0.125, 'it''s', timestamptz '2026-12-09 01:02:03.456+00')" >/dev/null || cluster_fail "$mode: INSERT timestamptz lỗi"
  [ "$(row $port "SELECT epoch_us(ts), v, note FROM readings WHERE test_id = 5")" = "1796778123456000 0.125 it's" ] || cluster_fail "$mode: giá trị test 5 sai: $(row $port "SELECT epoch_us(ts), v, note FROM readings WHERE test_id = 5")"
  [ "$(row $port "SELECT sum(v) FROM readings WHERE test_id = 1")" = "2978.0" ] || cluster_fail "$mode: sum(v) test 1 sai: $(row $port "SELECT sum(v) FROM readings WHERE test_id = 1")"
  echo "$mode: timestamptz, float, chuỗi có dấu nháy giữ đúng giá trị"
}

check_files() {
  local db=$1 dir=$2 mode=$3
  for t in 1 2 3 4; do
    [ -f "$WORK/$dir/test_$t.duckdb" ] || cluster_fail "$mode: thiếu file test $t"
  done
  [ "$(file_val "$WORK/$dir/test_1.duckdb" "SELECT count(*) FROM readings")" = "103" ] || cluster_fail "$mode: file test 1 sai số dòng"
  [ "$(file_val "$WORK/$dir/test_2.duckdb" "SELECT count(*) FROM readings")" = "101" ] || cluster_fail "$mode: file test 2 sai số dòng"
  [ "$(file_val "$WORK/$dir/test_3.duckdb" "SELECT count(*) FROM readings")" = "101" ] || cluster_fail "$mode: file test 3 sai số dòng"
  [ "$(file_val "$WORK/$dir/test_3.duckdb" "SELECT count(*) FROM information_schema.columns WHERE table_name = 'readings' AND column_name = 'note'")" = "1" ] || cluster_fail "$mode: ALTER không đến file test 3"
  [ "$(file_val "$WORK/$dir/test_2.duckdb" "SELECT count(*) FROM information_schema.columns WHERE table_name = 'readings' AND column_name = 'note'")" = "1" ] || cluster_fail "$mode: ALTER không đến file test 2"
  [ "$(file_val "$WORK/$dir/test_2.duckdb" "SELECT lsn FROM _meta")" = "0" ] || cluster_fail "$mode: _meta.lsn của file bị đổi"
  [ "$(file_val "$WORK/$dir/test_2.duckdb" "SELECT count(*) FROM readings WHERE test_id <> 2")" = "0" ] || cluster_fail "$mode: file test 2 có dòng test khác"
  [ "$(file_val "$WORK/$db.duckdb" "SELECT count(*) FROM readings")" = "0" ] || cluster_fail "$mode: DuckDB chính có dòng partition"
  echo "$mode: mỗi test_id một file, DuckDB chính không giữ dòng partition, ALTER đã fan-out"
}

check_case $DB1 $P1 tests_ins "writer=insert"
check_case $DB2 $P2 tests_app "writer=appender"
cluster_stop
check_files $DB1 tests_ins "writer=insert"
check_files $DB2 tests_app "writer=appender"
echo "PASS: INSERT vào bảng partition qua endpoint (duckdb_only) ghi theo test_id với writer=insert và writer=appender, câu không hỗ trợ bị từ chối, DDL fan-out"
