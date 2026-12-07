#!/bin/bash
# E2E đo tốc độ replicate: sinh N dòng trên Postgres, đo thời gian tới khi node khớp số dòng và checksum.
# dùng: test/bench_replicate.sh [N=100000] [batch=10000]
ROOT=$(cd "$(dirname "$0")/.." && pwd)
N=${1:-100000}; BATCH=${2:-10000}
DNODE=$ROOT/zig-out/bin/duck-node
CTL=$ROOT/zig-out/bin/duckctl
DB=duck_bench
PORT=9530
TOK=benchtok
DIR=/tmp/duck_bench
CFG=$DIR/duck.yaml
SUDO="sudo -n -u postgres"
PQD() { $SUDO psql -d postgres -Atq -v ON_ERROR_STOP=1 -c "$1"; }
PQ()  { $SUDO psql -d $DB -Atq -v ON_ERROR_STOP=1 -c "$1"; }
NQ()  { "$DNODE" query $PORT $TOK "SET search_path = 'public,main'; $1" 2>&1 | tail -n 1; }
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
$SUDO psql -d $DB -Atq -c "CREATE EXTENSION duck" >/dev/null || fail "CREATE EXTENSION duck"
$SUDO psql -d $DB -Atq -c "CREATE TABLE public.t(id BIGINT PRIMARY KEY, amount NUMERIC(18,2), name TEXT, created DATE)" >/dev/null
PQD "ALTER SYSTEM RESET duck.enabled" >/dev/null; PQD "SELECT pg_reload_conf()" >/dev/null
for t in $(seq 1 50); do [ "$(PQD 'SHOW duck.enabled')" = on ] && break; sleep 0.2; done

rm -f $DIR/node.duckdb $DIR/node.duckdb.wal
printf '%s\n' "$TOK" > $DIR/node.token; sudo -n chgrp postgres $DIR/node.token 2>/dev/null; chmod 640 $DIR/node.token
nohup "$DNODE" serve $DIR/node.duckdb $PORT $TOK > $DIR/node.log 2>&1 &
for t in $(seq 1 50); do [ "$(NQ 'SELECT 1')" = 1 ] && break; sleep 0.2; done
cat > $CFG <<EOY
nodes:
  - { name: b1, uri: "node:localhost:$PORT", token_file: $DIR/node.token }
node_timeout_s: 300
replicate:
  database: $DB
  schemas:
    - public
EOY
$CTL -c $CFG load >/dev/null || fail "nạp cấu hình"
PQD "SELECT duck_start()" >/dev/null
sleep 2

# nút chờ: node khớp Postgres về số dòng và checksum
PGSUM="SELECT count(*)::text || '|' || coalesce(sum(id),0)::text || '|' || coalesce(sum(amount),0)::text FROM t"
NDSUM="SELECT count(*)::VARCHAR || '|' || coalesce(sum(id),0)::VARCHAR || '|' || coalesce(sum(amount),0)::VARCHAR FROM t"

s=$(now)
gen=$(now)
for ((lo=1; lo<=N; lo+=BATCH)); do
  hi=$((lo+BATCH-1)); [ $hi -gt $N ] && hi=$N
  PQ "INSERT INTO t SELECT g, (g % 100000)/100.0, 'ten ' || g, DATE '2025-01-01' + (g % 365) FROM generate_series($lo,$hi) g" >/dev/null || fail "insert $lo..$hi"
done
e_pg=$(now)
expect="$N|$((N*(N+1)/2))|$(python3 -c "print(f'{sum((g%100000)/100 for g in range(1,$N+1)):.2f}')")"
# commit đã trả về nhưng Postgres chưa hiển thị cho session khác: đo độ trễ này riêng
want=""
for t in $(seq 1 1200); do
  want=$(PQ "$PGSUM")
  [ "$want" = "$expect" ] && break
  sleep 0.05
done
e_vis=$(now)
[ "$want" = "$expect" ] || fail "Postgres không hiển thị đủ dữ liệu: có '$want', mong đợi '$expect'"
pg_vis=$(echo "$e_vis - $gen" | bc)
got=""
for t in $(seq 1 3000); do
  got=$(NQ "$NDSUM")
  [ "$got" = "$want" ] && break
  sleep 0.05
done
e=$(now)
if [ "$got" != "$want" ]; then
  echo "CHƯA KHỚP sau $(echo "$e - $s" | bc)s: postgres=$want node=$got"; exit 1
fi
total=$(echo "$e - $s" | bc)
pgt=$(echo "$e_pg - $gen" | bc)
printf 'N=%s batch=%s | insert xong %.2fs | Postgres hiển thị đủ sau %.2fs | node khớp sau %.2fs (tính từ lúc bắt đầu insert) | %.0f dòng/s end-to-end | checksum khớp: %s\n' \
  "$N" "$BATCH" "$pgt" "$pg_vis" "$total" "$(echo "$N / $total" | bc -l)" "$want"
