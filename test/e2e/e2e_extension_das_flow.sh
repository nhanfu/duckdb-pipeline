#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
PORT=${EPORT:-9606}
TESTS=${TESTS:-6}
POINTS=${POINTS:-3000}
BATCH=${BATCH:-250}

printf '%s\n' \
  "db=$DBNAME tables=testlist_table:appender,iv_basic_table:appender listen=127.0.0.1:$PORT" \
  "partition db=$DBNAME name=tests key=test_id file=tests/test_{key}.duckdb max-open-files=4" \
  "table db=$DBNAME name=iv_basic_table write=partition:tests>appender read=partition:tests" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
sleep 3

PSQL $DBNAME "CREATE TABLE testlist_table(test_id int4 PRIMARY KEY, status text NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE TABLE iv_basic_table(test_id int4 NOT NULL, channel int2 NOT NULL, point int4 NOT NULL, voltage float8, current float8, ts timestamptz)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_${DBNAME}_pub FOR TABLE testlist_table, iv_basic_table" >/dev/null

for ((t = 1; t <= TESTS; t++)); do
  PSQL $DBNAME "INSERT INTO testlist_table VALUES ($((100 + t)), 'running')" >/dev/null
done

writer() {
  local tid=$1 b
  for ((b = 0; b < POINTS; b += BATCH)); do
    PSQL $DBNAME "INSERT INTO iv_basic_table SELECT $tid, (g % 8) + 1, g, g * 0.01, g * 0.001, timestamptz '2026-12-09 00:00:00+00' + g * interval '1 second' FROM generate_series($((b + 1)), $((b + BATCH))) g" >/dev/null
  done
  PSQL $DBNAME "UPDATE testlist_table SET status = 'done' WHERE test_id = $tid" >/dev/null
}

for ((t = 1; t <= TESTS; t++)); do
  writer $((100 + t)) &
done
wait

for ((i = 0; i < 60; i++)); do
  ok=$(PSQL $DBNAME "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) FROM pg_replication_slots WHERE slot_name = 'duck_$DBNAME'" 2>/dev/null || true)
  [ "$ok" = "t" ] && break
  sleep 1
done
[ "$ok" = "t" ] || cluster_fail "replicator chưa flush hết WAL: $(tail -n 5 "$PG_LOG")"

IDS=""
for ((t = 1; t <= TESTS; t++)); do
  id=$((100 + t))
  IDS="${IDS:+$IDS,}$id"
  want=$(PSQL $DBNAME "SELECT count(*) || ' ' || sum(point) || ' ' || round(sum(voltage)) FROM iv_basic_table WHERE test_id = $id")
  got=$(q "SELECT count(*), sum(point), CAST(round(sum(voltage)) AS BIGINT) FROM iv_basic_table WHERE test_id = $id" | sed -n 2p | tr -s ' \t' ' ' | sed 's/ *$//')
  [ "$(echo "$got" | awk '{print $1, $2, $3}')" = "$want" ] || cluster_fail "test $id: endpoint [$got] khác Postgres [$want]"
done
echo "đọc từng test_id khớp Postgres"

all_want=$(PSQL $DBNAME "SELECT count(*) FROM iv_basic_table WHERE test_id IN ($IDS)")
all_got=$(q "SELECT count(*) FROM iv_basic_table WHERE test_id IN ($IDS)" | sed -n 2p | tr -d ' \t')
[ "$all_got" = "$all_want" ] || cluster_fail "IN nhiều test: endpoint $all_got khác Postgres $all_want"
echo "đọc IN nhiều test khớp Postgres"

done_got=$(q "SELECT count(*) FROM testlist_table WHERE status = 'done'" | sed -n 2p | tr -d ' \t')
[ "$done_got" = "$TESTS" ] || cluster_fail "testlist_table: $done_got test done, cần $TESTS"
echo "trạng thái test (bảng ngoài partition) khớp"

cluster_stop
echo "PASS: luồng DAS giả lập ($TESTS test ghi song song, đọc qua endpoint khớp Postgres)"
