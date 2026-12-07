#!/bin/bash
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
set -u

DNODE=$ROOT/zig-out/bin/duck-node
CTL=$ROOT/zig-out/bin/duckctl
REPORTS=$ROOT/test/odoo/reports
DB=duck_odoo20
DIR=/tmp/duck_odoo20
PORT=9520
TOK=odoo20tok
CFG=$DIR/duck.yaml
RES=$DIR/results.txt
SUDO="sudo -n -u postgres"
TAB=$(printf '\t')

PQD() { $SUDO psql -d postgres -Atq -v ON_ERROR_STOP=1 -c "$1"; }
PQ()  { $SUDO psql -d $DB -Atq -F "$TAB" -v ON_ERROR_STOP=1 -c "$1"; }
NQ()  { "$DNODE" query $PORT $TOK "SET search_path = 'public,main'; $1" 2>&1; }
now() { date +%s.%N; }
secs() { echo "$1 - $2" | bc; }
med() { for i in 1 2 3; do s=$(now); "$@" >/dev/null 2>&1; e=$(now); secs $e $s; done | sort -n | sed -n 2p; }
log() { echo "$*" | tee -a $RES; }

mkdir -p $DIR; sudo -n chgrp postgres $DIR 2>/dev/null; chmod 775 $DIR
: > $RES

log "== 0. Relay trỏ tới $DB"
PQD "ALTER SYSTEM SET duck.enabled = off" >/dev/null; PQD "SELECT pg_reload_conf()" >/dev/null
for t in $(seq 1 100); do [ "$(PQD 'SELECT count(*) FROM duck_workers()')" = 0 ] && break; sleep 0.2; done
for t in $(seq 1 100); do [ "$(PQD "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'duck\_slot%' AND active")" = 0 ] && break; sleep 0.3; done
PQD "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name LIKE 'duck\_slot%' AND active" >/dev/null
for t in $(seq 1 100); do [ "$(PQD "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'duck\_slot%' AND active")" = 0 ] && break; sleep 0.3; done
for row in $(PQD "SELECT database || ':' || slot_name FROM pg_replication_slots WHERE slot_name LIKE 'duck\_slot%'"); do
  d=${row%%:*}; sl=${row#*:}
  $SUDO psql -d $d -Atq -c "SELECT pg_drop_replication_slot('$sl')" >/dev/null || exit 1
done

$SUDO psql -d $DB -Atq -c "CREATE EXTENSION IF NOT EXISTS duck" >/dev/null
$SUDO psql -d $DB -Atq -c "DELETE FROM duck_ctl.node_status" -c "DELETE FROM duck_ctl.relay_status" -c "DELETE FROM duck_ctl.node_flag" -c "DELETE FROM duck_ctl.scope" >/dev/null 2>&1
PQD "ALTER SYSTEM RESET duck.enabled" >/dev/null; PQD "SELECT pg_reload_conf()" >/dev/null
for t in $(seq 1 50); do [ "$(PQD 'SHOW duck.enabled')" = on ] && break; sleep 0.2; done
PQD "SELECT duck_start()" >/dev/null

PIDS=$(ss -ltnp | grep ":$PORT " | sed 's/.*pid=\([0-9]*\).*/\1/' | sort -u)
[ -n "$PIDS" ] && kill $PIDS && sleep 1
rm -f $DIR/node.duckdb $DIR/node.duckdb.wal
printf '%s\n' "$TOK" > $DIR/node.token; sudo -n chgrp postgres $DIR/node.token; chmod 640 $DIR/node.token
nohup "$DNODE" serve $DIR/node.duckdb $PORT $TOK > $DIR/node.log 2>&1 &
for t in $(seq 1 50); do [ "$("$DNODE" query $PORT $TOK 'SELECT 1' 2>&1)" = 1 ] && break; sleep 0.2; done
log "node nghe tại cổng $PORT"

cat > $CFG <<EOF
nodes:
  - { name: o1, uri: "node:localhost:$PORT", token_file: $DIR/node.token }
node_timeout_s: 300
replicate:
  database: $DB
  schemas:
    - public
EOF
$CTL -c $CFG load >/dev/null && log "nạp cấu hình YAML (database $DB, 1 node)"

COUNTS_SQL=$($SUDO psql -d $DB -Atq -c "SELECT string_agg(format('SELECT %L AS t, count(*) AS c FROM %I', table_name, table_name), ' UNION ALL ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE' AND table_name NOT LIKE 'duck\_%' AND table_name <> '_ddl_log'")
pg_counts() { $SUDO psql -d $DB -Atq -F "$TAB" -c "$COUNTS_SQL" | sort; }

log "== 1. Bootstrap: mọi bảng public khớp số dòng"
s=$(now)
for t in $(seq 1 3600); do
  pg=$(pg_counts)
  nd=$(NQ "$COUNTS_SQL" | sort)
  [ "$nd" = "$pg" ] && break
  sleep 2
done
e=$(now)
tables=$(echo "$pg" | wc -l)
if [ "$nd" = "$pg" ]; then
  log "  $tables bảng khớp trên node sau $(secs $e $s)s"
else
  log "  CHƯA khớp sau $(secs $e $s)s: $(diff <(echo "$pg") <(echo "$nd") | grep -c '^<') bảng còn lệch"
fi
log "  tổng dòng Postgres: $(echo "$pg" | awk -F"$TAB" '{s+=$2} END {print s}')"

log "== 2. Báo cáo: Postgres vs node (median 3 lần, chưa index)"
for f in $REPORTS/r1_doanh_thu_thang.sql $REPORTS/r2_cong_no_phai_thu.sql $REPORTS/r3_bat_bien_nghiep_vu.sql; do
  name=$(basename "$f" .sql)
  sql=$(sed '/^--/d' "$f")
  pg_out=$(PQ "$sql" | tail -n 1)
  nd_out=$(NQ "$sql" | tail -n 1)
  pg_t=$(med PQ "$sql")
  nd_t=$(med NQ "$sql")
  ok=$([ "$pg_out" = "$nd_out" ] && echo khop || echo LECH)
  log "  $name: Postgres ${pg_t}s | node ${nd_t}s | $ok"
  log "      PG:   $pg_out"
  log "      node: $nd_out"
done
log "== xong"
