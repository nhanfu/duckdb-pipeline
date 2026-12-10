#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
PORT=${EPORT:-9608}
EPORT=$PORT
TESTS=${TESTS:-8}
POINTS=${POINTS:-500000}
PPC=${PPC:-2000}
BATCH=${BATCH:-50000}
CHART_RUNS=${CHART_RUNS:-5}
CHART_MAX=${CHART_MAX:-2500}
CHART_LAST=${CHART_LAST:-10}
CHART_BUDGET_MS=${CHART_BUDGET_MS:-1000}

if [ $((POINTS % PPC)) -ne 0 ]; then
  echo "POINTS phải là bội của PPC" >&2
  exit 2
fi

PARTITION=${PARTITION:-0}
WRITER=${WRITER:-appender}
MAXOPEN=${MAXOPEN:-8}
printf '%s\n' \
  "db=$DBNAME tables=testlist_table:appender,iv_basic_table:appender only=on listen=127.0.0.1:$PORT" \
  > "$WORK/databases.conf"
if [ "$PARTITION" = "1" ]; then
  printf '%s\n' \
    "partition db=$DBNAME name=tests key=test_id file=tests/test_{key}.duckdb max-open-files=$MAXOPEN writer=$WRITER" \
    "table db=$DBNAME name=iv_basic_table write=partition:tests>appender read=partition:tests" \
    >> "$WORK/databases.conf"
fi

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
sleep 3

PSQL $DBNAME "CREATE TABLE testlist_table(test_id int4 PRIMARY KEY, status text NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE TABLE iv_basic_table(test_id int4 NOT NULL, channel int2 NOT NULL, cycle int4 NOT NULL, point int4 NOT NULL, step text NOT NULL, current float8, voltage float8, ts timestamptz NOT NULL)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_${DBNAME}_pub FOR TABLE testlist_table, iv_basic_table" >/dev/null
sleep 8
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

TOTAL=$((TESTS * POINTS))
awk -v s="$START" -v w="$WRITTEN" -v n="$TOTAL" 'BEGIN {
  printf "ghi qua PG (duckdb_only): %d dòng trong %.1fs (%.0f dòng/s)\n", n, w - s, n / (w - s);
}'

SUM_POINT=$((POINTS * (POINTS + 1) / 2))
EXP_CHARGE=$((POINTS / 2))
IDS=""
for ((t = 1; t <= TESTS; t++)); do
  id=$((100 + t))
  IDS="${IDS:+$IDS,}$id"
  want="$POINTS $SUM_POINT $EXP_CHARGE"
  got=$(q "SELECT count(*), sum(point), count(*) FILTER (WHERE step = 'charge') FROM iv_basic_table WHERE test_id = $id" | sed -n 2p | tr -s ' \t' ' ' | sed 's/ *$//')
  [ "$got" = "$want" ] || cluster_fail "test $id: đọc [$got], cần [$want]"
done
echo "đọc từng test_id khớp công thức ($TESTS test, $POINTS điểm/test)"

all_got=$(q "SELECT count(*) FROM iv_basic_table WHERE test_id IN ($IDS)" | sed -n 2p | tr -d ' \t')
[ "$all_got" = "$TOTAL" ] || cluster_fail "IN nhiều test: $all_got dòng, cần $TOTAL"
done_got=$(q "SELECT count(*) FROM testlist_table WHERE status = 'done'" | sed -n 2p | tr -d ' \t')
[ "$done_got" = "$TESTS" ] || cluster_fail "testlist_table: $done_got test done, cần $TESTS"
echo "đọc IN nhiều test và trạng thái khớp: $all_got dòng"

LAST_CYCLE=$((POINTS / PPC - 1))
FIRST_CYCLE=$((LAST_CYCLE - CHART_LAST + 1))
STRIDE=$(( (CHART_LAST * PPC + CHART_MAX - 1) / CHART_MAX ))
CHART_SQL() { echo "SELECT epoch_us(ts) AS test_time, voltage, current FROM iv_basic_table WHERE test_id = $1 AND cycle >= $FIRST_CYCLE AND point % $STRIDE = 0 ORDER BY point LIMIT $CHART_MAX"; }
lo=$(( FIRST_CYCLE * PPC > 1 ? FIRST_CYCLE * PPC : 1 ))
hi=$POINTS
window=$(( hi / STRIDE - (lo - 1) / STRIDE ))
[ "$window" -gt "$CHART_MAX" ] && want_rows=$CHART_MAX || want_rows=$window

echo "query-charts giả lập: last $CHART_LAST chu kỳ (cycle $FIRST_CYCLE..$LAST_CYCLE), maxCount $CHART_MAX, stride $STRIDE, $CHART_RUNS lần/test"
CHART_FAIL=""
for ((t = 1; t <= TESTS; t++)); do
  id=$((100 + t))
  times=()
  for ((r = 0; r < CHART_RUNS; r++)); do
    t0=$(date +%s%3N)
    out=$(q "$(CHART_SQL $id)")
    t1=$(date +%s%3N)
    got_rows=$(( $(echo "$out" | wc -l) - 2 ))
    [ "$got_rows" = "$want_rows" ] || cluster_fail "test $id: chart trả $got_rows dòng, cần $want_rows: $(echo "$out" | head -n 2)"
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
echo "PASS: schedule charge-discharge $TESTS test × $POINTS điểm (duckdb_only, partition=$PARTITION writer=$WRITER) đã ghi và đọc đúng"
