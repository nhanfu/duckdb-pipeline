#!/bin/bash
# E2E đo tốc độ replicate: sinh N dòng trên Postgres, đo thời gian tới khi node khớp số dòng và checksum.
ROOT=$(cd "$(dirname "$0")/.." && pwd)
N=${1:-100000}; BATCH=${2:-10000}; MODE=${3:-concurrent}
[ "$MODE" = concurrent -o "$MODE" = after ] || { echo "mode phải là concurrent|after"; exit 2; }
DNODE=${DNODE:-$ROOT/zig-out/bin/duck-node}
CTL=$ROOT/zig-out/bin/duckctl
DB=duck_bench
PORT=9530
TOK=benchtok
DIR=/tmp/duck_bench
CFG=$DIR/duck.yaml
SUDO="sudo -n -u postgres"
PQD() { $SUDO psql -d postgres -Atq -v ON_ERROR_STOP=1 -c "$1"; }
PQ()  { $SUDO psql -d $DB -Atq -v ON_ERROR_STOP=1 -c "SET duck.route_reads=off" -c "$1" | tail -n 1; }
now() { date +%s.%N; }
fail() { echo "FAIL: $*"; exit 1; }

mkdir -p $DIR; sudo -n chgrp postgres $DIR 2>/dev/null; chmod 775 $DIR
PIDS=$(ss -ltnp | grep ":$PORT " | sed 's/.*pid=\([0-9]*\).*/\1/' | sort -u)
[ -n "$PIDS" ] && kill $PIDS && sleep 1

PQD "ALTER SYSTEM SET duck.enabled = off" >/dev/null; PQD "SELECT pg_reload_conf()" >/dev/null
for t in $(seq 1 100); do [ "$(PQD 'SELECT count(*) FROM duck_workers()')" = 0 ] && break; sleep 0.2; done
PQD "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE database = '$DB' AND active" >/dev/null
for t in $(seq 1 100); do [ "$(PQD "SELECT count(*) FROM pg_replication_slots WHERE database = '$DB' AND active")" = 0 ] && break; sleep 0.3; done
for sl in $(PQD "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'duck\_bench%'"); do
  $SUDO psql -d $DB -Atq -c "SELECT pg_drop_replication_slot('$sl')" >/dev/null || fail "không drop được slot $sl"
done
PQD "DROP DATABASE IF EXISTS $DB WITH (FORCE)" >/dev/null
PQD "CREATE DATABASE $DB" >/dev/null || fail "tạo database"
PQD "ALTER DATABASE $DB SET duck.route_reads = off" >/dev/null || fail "tắt đọc định tuyến"
$SUDO psql -d $DB -Atq -c "CREATE EXTENSION duck" >/dev/null || fail "CREATE EXTENSION duck"
$SUDO psql -d $DB -Atq -c "CREATE TABLE public.t(id BIGINT PRIMARY KEY, val INTEGER, name TEXT)" >/dev/null
$SUDO psql -d $DB -Atq -c "CREATE TABLE public.bench_mark(id BIGSERIAL PRIMARY KEY)" >/dev/null
PQD "ALTER SYSTEM RESET duck.enabled" >/dev/null; PQD "SELECT pg_reload_conf()" >/dev/null
for t in $(seq 1 50); do [ "$(PQD 'SHOW duck.enabled')" = on ] && break; sleep 0.2; done

rm -f $DIR/node.duckdb $DIR/node.duckdb.wal
printf '%s\n' "$TOK" > $DIR/node.token; sudo -n chgrp postgres $DIR/node.token 2>/dev/null; chmod 640 $DIR/node.token
nohup "$DNODE" serve $DIR/node.duckdb $PORT $TOK > $DIR/node.log 2>&1 &
for t in $(seq 1 50); do ss -ltn | grep -q ":$PORT " && break; sleep 0.2; done
cat > $CFG <<EOY
nodes:
  - { name: b1, uri: "node:localhost:$PORT", token_file: $DIR/node.token${APPENDER:+, appender: true} }
node_timeout_s: 300
replicate:
  database: $DB
  schemas:
    - public
EOY
$CTL -c $CFG load >/dev/null || fail "nạp cấu hình"
PQD "SELECT duck_start()" >/dev/null
sleep 2

PGSUM="SELECT count(*)::text || '|' || coalesce(sum(id),0)::text || '|' || coalesce(sum(val),0)::text FROM t"
NODESUM="SELECT count(*)::VARCHAR || '|' || coalesce(sum(id),0)::VARCHAR || '|' || coalesce(sum(val),0)::VARCHAR FROM public.t"

relay_off() { PQD "ALTER SYSTEM SET duck.enabled = off" >/dev/null; PQD "SELECT pg_reload_conf()" >/dev/null; for t in $(seq 1 100); do [ "$(PQD 'SELECT count(*) FROM duck_workers()')" = 0 ] && break; sleep 0.2; done; }
relay_on() { PQD "ALTER SYSTEM RESET duck.enabled" >/dev/null; PQD "SELECT pg_reload_conf()" >/dev/null; for t in $(seq 1 50); do [ "$(PQD 'SHOW duck.enabled')" = on ] && break; sleep 0.2; done; PQD "SELECT duck_start()" >/dev/null; }
[ "$MODE" = after ] && relay_off
gen=$(now)
s=$gen
for ((lo=1; lo<=N; lo+=BATCH)); do
  hi=$((lo+BATCH-1)); [ $hi -gt $N ] && hi=$N
  PQ "INSERT INTO t SELECT g, (g % 100000), 'ten ' || g FROM generate_series($lo,$hi) g" >/dev/null || fail "insert $lo..$hi"
done
e_pg=$(now)
PQ "INSERT INTO bench_mark DEFAULT VALUES" >/dev/null || fail "ghi dấu"
TARGET=$(PQ "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint")
if [ "$MODE" = after ]; then relay_on; fi
s=$(now)
expect="$N|$((N*(N+1)/2))|$(python3 -c "print(sum(g%100000 for g in range(1,$N+1)))")"
want=""
for t in $(seq 1 1200); do
  want=$(PQ "$PGSUM")
  [ "$want" = "$expect" ] && break
  sleep 0.05
done
e_vis=$(now)
[ "$want" = "$expect" ] || fail "Postgres không hiển thị đủ dữ liệu: có '$want', mong đợi '$expect'"
pg_vis=$(echo "$e_vis - $gen" | bc)
applied=0
for t in $(seq 1 6000); do
  applied=$($SUDO psql -d $DB -Atq -c "SELECT coalesce(max(applied),0) FROM duck_ctl.node_status WHERE name = 'b1'")
  [ "$applied" -ge "$TARGET" ] 2>/dev/null && break
  sleep 0.02
done
e=$(now)
if [ "$applied" -lt "$TARGET" ] 2>/dev/null; then echo "CHƯA ÁP HẾT: applied=$applied target=$TARGET"; exit 1; fi
total=$(echo "$e - $s" | bc)
pgt=$(echo "$e_pg - $gen" | bc)
PIDS=$(ss -ltnp | grep ":$PORT " | sed 's/.*pid=\([0-9]*\).*/\1/' | sort -u)
[ -n "$PIDS" ] && kill $PIDS && sleep 2
got=$(duckdb -noheader -csv "$DIR/node.duckdb" "$NODESUM" 2>&1 | tail -n 1)
if [ "$got" != "$want" ]; then
  echo "CHƯA KHỚP: postgres=$want node=$got"; exit 1
fi
printf 'mode=%s N=%s batch=%s | insert xong %.2fs | Postgres hiển thị đủ sau %.2fs | node áp hết sau %.2fs (tính từ lúc bắt đầu replicate) | %.0f dòng/s end-to-end | checksum khớp: %s\n' \
  "$MODE" "$N" "$BATCH" "$pgt" "$pg_vis" "$total" "$(echo "$N / $total" | bc -l)" "$want"
