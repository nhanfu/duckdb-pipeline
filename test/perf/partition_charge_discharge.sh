#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
PORT=${EPORT:-9607}
TESTS=${TESTS:-8}
POINTS=${POINTS:-500000}
PPC=${PPC:-2000}
BATCH=${BATCH:-50000}
MAXOPEN=${MAXOPEN:-4}
WAIT_S=${WAIT_S:-900}
CHART_RUNS=${CHART_RUNS:-5}
CHART_MAX=${CHART_MAX:-2500}
CHART_LAST=${CHART_LAST:-10}
CHART_BUDGET_MS=${CHART_BUDGET_MS:-1000}

PARTITIONED=${PARTITIONED:-1}
if [ "$PARTITIONED" = "1" ]; then
  printf '%s\n' \
    "db=$DBNAME tables=testlist_table:appender,iv_basic_table:appender listen=127.0.0.1:$PORT" \
    "partition db=$DBNAME name=tests key=test_id file=tests/test_{key}.duckdb max-open-files=$MAXOPEN" \
    "table db=$DBNAME name=iv_basic_table write=partition:tests>appender read=partition:tests" \
    > "$WORK/databases.conf"
else
  printf '%s\n' \
    "db=$DBNAME tables=testlist_table:appender,iv_basic_table:appender listen=127.0.0.1:$PORT" \
    > "$WORK/databases.conf"
fi

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
sleep 3

PSQL $DBNAME "CREATE TABLE testlist_table(test_id int4 PRIMARY KEY, status text NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE TABLE iv_basic_table(test_id int4 NOT NULL, channel int2 NOT NULL, cycle int4 NOT NULL, point int4 NOT NULL, step text NOT NULL, current float8, voltage float8, ts timestamptz NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_${DBNAME}_pub FOR TABLE testlist_table, iv_basic_table" >/dev/null
for ((t = 1; t <= TESTS; t++)); do
  PSQL $DBNAME "INSERT INTO testlist_table VALUES ($((100 + t)), 'running')" >/dev/null
done

H=$((PPC / 2))
writer() {
  local tid=$1 b
  for ((b = 0; b < POINTS; b += BATCH)); do
    PSQL $DBNAME "INSERT INTO iv_basic_table
      SELECT $tid, (g % 8) + 1, (g / $PPC)::int, g,
             CASE WHEN g % $PPC < $H THEN 'charge' ELSE 'discharge' END,
             CASE WHEN g % $PPC < $H THEN 1.0 ELSE -1.0 END,
             CASE WHEN g % $PPC < $H THEN 3.0 + 1.2 * ((g % $PPC) / $H::float8)
                  ELSE 4.2 - 1.2 * ((g % $PPC - $H) / $H::float8) END,
             timestamptz '2026-12-09 00:00:00+00' + g * interval '1 second'
      FROM generate_series($((b + 1)), $((b + BATCH))) g" >/dev/null
  done
  PSQL $DBNAME "UPDATE testlist_table SET status = 'done' WHERE test_id = $tid" >/dev/null
}

START=$(date +%s.%N)
for ((t = 1; t <= TESTS; t++)); do
  writer $((100 + t)) &
done
wait
WRITTEN=$(date +%s.%N)

for ((i = 0; i < WAIT_S; i++)); do
  ok=$(PSQL $DBNAME "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) FROM pg_replication_slots WHERE slot_name = 'duck_$DBNAME'" 2>/dev/null || true)
  [ "$ok" = "t" ] && break
  sleep 1
done
[ "$ok" = "t" ] || cluster_fail "replicator chưa flush hết WAL sau ${WAIT_S}s: $(tail -n 5 "$PG_LOG")"
FLUSHED=$(date +%s.%N)

TOTAL=$((TESTS * POINTS))
awk -v s="$START" -v w="$WRITTEN" -v f="$FLUSHED" -v n="$TOTAL" 'BEGIN {
  printf "ghi PG: %d dòng trong %.1fs (%.0f dòng/s)\n", n, w - s, n / (w - s);
  printf "replicator bắt kịp sau khi ghi xong: %.1fs (tổng %.0f dòng/s từ lúc bắt đầu ghi)\n", f - w, n / (f - s);
}'

IDS=""
for ((t = 1; t <= TESTS; t++)); do
  id=$((100 + t))
  IDS="${IDS:+$IDS,}$id"
  want=$(PSQL $DBNAME "SELECT count(*) || ' ' || sum(point) || ' ' || sum(cycle) || ' ' || count(*) FILTER (WHERE step = 'charge') FROM iv_basic_table WHERE test_id = $id")
  got=$(q "SELECT count(*), sum(point), sum(cycle), count(*) FILTER (WHERE step = 'charge') FROM iv_basic_table WHERE test_id = $id" | sed -n 2p | tr -s ' \t' ' ' | sed 's/ *$//')
  [ "$got" = "$want" ] || cluster_fail "test $id: endpoint [$got] khác Postgres [$want]"
done
echo "đọc từng test_id khớp Postgres ($TESTS test, $POINTS điểm/test, $PPC điểm/chu kỳ)"

all_want=$(PSQL $DBNAME "SELECT count(*) FROM iv_basic_table WHERE test_id IN ($IDS)")
all_got=$(q "SELECT count(*) FROM iv_basic_table WHERE test_id IN ($IDS)" | sed -n 2p | tr -d ' \t')
[ "$all_got" = "$all_want" ] || cluster_fail "IN nhiều test: endpoint $all_got khác Postgres $all_want"
[ "$all_got" = "$TOTAL" ] || cluster_fail "IN nhiều test: $all_got dòng, cần $TOTAL"
echo "đọc IN nhiều test khớp: $all_got dòng"

LAST_CYCLE=$((POINTS / PPC - 1))
FIRST_CYCLE=$((LAST_CYCLE - CHART_LAST + 1))
STRIDE=$(( (CHART_LAST * PPC + CHART_MAX - 1) / CHART_MAX ))
CHART_SQL() { echo "SELECT epoch_us(ts) AS test_time, voltage, current FROM iv_basic_table WHERE test_id = $1 AND cycle >= $FIRST_CYCLE AND point % $STRIDE = 0 ORDER BY point LIMIT $CHART_MAX"; }
CHART_EXPECT=$((CHART_LAST * PPC / STRIDE))

echo "query-charts giả lập: last $CHART_LAST chu kỳ (cycle $FIRST_CYCLE..$LAST_CYCLE), maxCount $CHART_MAX, stride $STRIDE, $CHART_RUNS lần/test"
CHART_FAIL=""
for ((t = 1; t <= TESTS; t++)); do
  id=$((100 + t))
  want_rows=$(PSQL $DBNAME "SELECT count(*) FROM (SELECT 1 FROM iv_basic_table WHERE test_id = $id AND cycle >= $FIRST_CYCLE AND point % $STRIDE = 0 ORDER BY point LIMIT $CHART_MAX) x")
  [ "$want_rows" -le "$CHART_MAX" ] || cluster_fail "test $id: dữ liệu chart $want_rows dòng vượt maxCount $CHART_MAX"
  times=()
  for ((r = 0; r < CHART_RUNS; r++)); do
    t0=$(date +%s%3N)
    out=$(q "$(CHART_SQL $id)")
    t1=$(date +%s%3N)
    got_rows=$(( $(echo "$out" | wc -l) - 2 ))
    [ "$got_rows" = "$want_rows" ] || cluster_fail "test $id: chart trả $got_rows dòng, Postgres $want_rows: $(echo "$out" | head -n 2) ... $(echo "$out" | tail -n 2)"
    times+=($((t1 - t0)))
  done
  sorted=$(printf '%s\n' "${times[@]}" | sort -n)
  med=$(echo "$sorted" | sed -n "$(( (CHART_RUNS + 1) / 2 ))p")
  mx=$(echo "$sorted" | tail -n 1)
  echo "test $id: $got_rows dòng, median ${med} ms, max ${mx} ms"
  [ "$mx" -le "$CHART_BUDGET_MS" ] || CHART_FAIL="$CHART_FAIL test$id(${mx}ms)"
done
[ -z "$CHART_FAIL" ] || cluster_fail "query-charts vượt ngân sách ${CHART_BUDGET_MS}ms:$CHART_FAIL"
echo "query-charts đạt ngân sách ${CHART_BUDGET_MS}ms cho mọi test"

cluster_stop
echo "PASS: schedule charge-discharge $TESTS test × $POINTS điểm (partitioned=$PARTITIONED) đã ghi, replicate và đọc khớp"
