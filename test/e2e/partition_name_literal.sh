#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
P1=${P1:-9613}
P2=${P2:-9614}
DB1=${DBNAME}
DB2=${DBNAME}_off

printf '%s\n' \
  "db=$DB1 tables=notes:sql,results:appender only=on listen=127.0.0.1:$P1" \
  "db=$DB2 tables=notes:appender,results:appender only=off listen=127.0.0.1:$P2" \
  "partition db=$DB1 name=res1 key=test_id file=res1/test_{key}.duckdb max-open-files=2 writer=insert" \
  "partition db=$DB2 name=res2 key=test_id file=res2/test_{key}.duckdb max-open-files=2" \
  "table db=$DB1 name=results write=partition:res1>appender read=partition:res1" \
  "table db=$DB2 name=results write=partition:res2>appender read=partition:res2" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
PSQL postgres "CREATE DATABASE $DB2" >/dev/null
sleep 3

qp() { python3 "$CLIENT" 127.0.0.1 "$1" "$TOKEN" "$2"; }
val() { qp "$1" "$2" | sed -n 2p; }
ok() { local got; got=$(qp "$1" "$2" | head -n 1); case "$got" in "C "*|"T"*) ;; *) cluster_fail "$3: '$2' bị từ chối: '$got'" ;; esac; }
rejected() { local got; got=$(qp "$1" "$2" | tail -n 1); case "$got" in "E partition: "*) ;; *) cluster_fail "$3: '$2' phải bị từ chối, nhận '$got'" ;; esac; }

setup_db() {
  local db=$1 port=$2
  PSQL $db "CREATE TABLE notes(id int PRIMARY KEY, body text, results int)" >/dev/null
  PSQL $db "CREATE TABLE results(test_id int4 NOT NULL, seq int4 NOT NULL)" >/dev/null
  PSQL $db "CREATE PUBLICATION duck_${db}_pub FOR TABLE notes, results WITH (publish = 'insert')" >/dev/null
  local lsn=""
  for ((t = 0; t < 60; t++)); do
    lsn=$(val $port "SELECT lsn FROM _meta" 2>/dev/null || true)
    [ -n "$lsn" ] && [ "$lsn" != "0" ] && break
    sleep 1
  done
  [ -n "$lsn" ] && [ "$lsn" != "0" ] || cluster_fail "$db: replicator chưa snapshot xong: $(tail -n 5 "$PG_LOG")"
  ok $port "INSERT INTO notes VALUES (1, 'a', 0)" "$db"
}

check_db() {
  local db=$1 port=$2
  ok $port "UPDATE notes SET body = 'results' WHERE id = 1" "$db: tên bảng partition trong chuỗi của UPDATE"
  [ "$(val $port "SELECT body FROM notes WHERE id = 1")" = "results" ] || cluster_fail "$db: UPDATE không ghi"
  ok $port "INSERT INTO notes VALUES (2, 'from results', 0)" "$db: tên bảng partition trong chuỗi của INSERT"
  ok $port "UPDATE notes SET results = 5 WHERE id = 1" "$db: cột trùng tên bảng partition trong UPDATE"
  ok $port "INSERT INTO notes (id, body, results) VALUES (3, 'x', 1)" "$db: cột trùng tên bảng partition trong INSERT"
  ok $port "DELETE FROM notes WHERE body = 'results' AND results = 5" "$db: DELETE nhắc tên bảng partition"
  [ "$(val $port "SELECT count(*) FROM notes")" = "2" ] || cluster_fail "$db: số dòng notes sai: $(val $port "SELECT count(*) FROM notes")"
  [ "$(val $port "SELECT max(results) FROM notes")" = "1" ] || cluster_fail "$db: đọc cột results sai"
  rejected $port "UPDATE results SET seq = 1 WHERE test_id = 1" "$db"
  rejected $port "DELETE FROM results WHERE test_id = 1" "$db"
  rejected $port "INSERT INTO notes SELECT seq, 'x', 0 FROM results WHERE test_id = 1" "$db"
  rejected $port "UPDATE notes SET body = 'y' FROM results WHERE notes.id = results.seq" "$db"
  echo "$db: tên bảng partition trong chuỗi hoặc tên cột không bị từ chối, ghi thật vào bảng partition vẫn bị từ chối"
}

setup_db $DB1 $P1
setup_db $DB2 $P2
check_db $DB1 $P1
check_db $DB2 $P2
rejected $P2 "INSERT INTO results VALUES (1, 1)" "$DB2: INSERT vào bảng partition khi only=off"

cluster_stop
echo "PASS: endpoint chỉ từ chối câu lệnh có bảng đích hoặc nguồn là bảng partition, không từ chối vì chuỗi hoặc tên cột trùng tên"
