#!/bin/bash
# E2E trên database Odoo thật (Odoo 17 trong container duck-odoo, database duck_odoo_e2e).
# Kiểm tra: (1) bản chiếu đầy đủ sau bootstrap, (2) hiệu năng: tốc độ sinh đơn, độ trễ đồng bộ
# và thời gian truy vấn báo cáo trên node so với Postgres, (3) báo cáo nghiệp vụ và bất biến kế toán
# trên Postgres và các node phải khớp nhau.
# Phiên sinh dữ liệu đặt duck.wait_timeout_ms=600000: node không kịp LSN thì đọc sau ghi lỗi thay vì chờ 5 giây.
# Yêu cầu: container duck-odoo đang chạy, database duck_odoo_e2e đã cài module (sale, account, stock),
# mật khẩu odoo trong ~/.config/duck-odoo/env. Chạy xong, cấu hình relay trỏ tới database Odoo;
# chạy lại test/e2e.sh để đưa relay về database postgres.
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DNODE=$ROOT/zig-out/bin/duck-node
CTL="$ROOT/zig-out/bin/duckctl"
REPORTS=$ROOT/test/odoo/reports
GEN=$ROOT/test/odoo/gen_orders.py
N=3; BASE=9494; ORDERS=2000; BATCH=200
while getopts "n:p:o:h" o; do
  case $o in
    n) N=$OPTARG ;;
    p) BASE=$OPTARG ;;
    o) ORDERS=$OPTARG ;;
    *) echo "dùng: $0 [-n số_node] [-p cổng_node_đầu] [-o số_đơn_sinh_thêm]"; exit 2 ;;
  esac
done
DB=duck_odoo_e2e
CONTAINER=duck-odoo
DIR=/tmp/duck_odoo_e2e
CFG=$DIR/duck_odoo_e2e.yaml
QUEUE=$DIR/queue
. ~/.config/duck-odoo/env
PSQL="sudo -n -u postgres psql -d postgres -Atq"
TAB=$(printf '\t')
PSQLD() { sudo -n -u postgres psql -d $DB -Atq -F "$TAB" "$@"; }
port() { echo $((BASE + $1 - 1)); }
NODEX() { local i=$1 sql=$2; "$DNODE" query "$(port $i)" "tok$i" "$sql" 2>&1; }
NODE() { NODEX "$1" "SET search_path = 'public,main'; $2"; }
fail=0
ok()   { echo "  ok   $1"; }
bad()  { echo "  FAIL $1 (mong đợi '$2', nhận '$3')"; fail=1; }
expect() { [ "$3" = "$2" ] && ok "$1" || bad "$1" "$2" "$3"; }
now() { date +%s.%N; }
secs() { echo "$1 - $2" | bc; }

[ "$N" -ge 1 ] || { echo "số node phải >= 1"; exit 2; }
docker inspect -f '{{.State.Running}}' $CONTAINER 2>/dev/null | grep -q true || { echo "container $CONTAINER không chạy"; exit 2; }
$PSQL -c "SELECT 1 FROM pg_database WHERE datname='$DB'" | grep -q 1 || { echo "không có database $DB"; exit 2; }

# Bảng so sánh số dòng của mọi bảng public, một truy vấn UNION ALL cho cả Postgres lẫn node.
COUNTS_SQL=$(PSQLD -c "SELECT string_agg(format('SELECT %L AS t, count(*) AS c FROM %I', table_name, table_name), ' UNION ALL ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE' AND table_name NOT LIKE 'duck\_%' AND table_name <> '_ddl_log'")
pg_counts() { PSQLD -c "$COUNTS_SQL" | sort; }
node_counts() { NODE "$1" "$COUNTS_SQL" | sort; }
pg_total() { PSQLD -c "SELECT sum(c) FROM ($COUNTS_SQL) x"; }

echo "== 0. Chuẩn bị: duck trong database $DB, $N node, cấu hình relay trỏ tới $DB"
mkdir -p $DIR; sudo -n chgrp postgres $DIR 2>/dev/null; chmod 775 $DIR
$PSQL -c "ALTER SYSTEM SET duck.enabled = off" -c "SELECT pg_reload_conf()" >/dev/null
for t in $(seq 1 100); do [ "$($PSQL -c 'SELECT count(*) FROM duck_workers()')" = 0 ] && break; sleep 0.2; done
$PSQL -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='duck_slot'" >/dev/null
PSQLD -c "CREATE EXTENSION IF NOT EXISTS duck" >/dev/null
PSQLD -c "DELETE FROM duck_ctl.node_status" -c "DELETE FROM duck_ctl.relay_status" -c "DELETE FROM duck_ctl.node_flag" -c "DELETE FROM duck_ctl.scope" >/dev/null 2>&1
$PSQL -c "ALTER SYSTEM RESET duck.enabled" -c "SELECT pg_reload_conf()" >/dev/null
for t in $(seq 1 50); do [ "$($PSQL -c 'SHOW duck.enabled')" = on ] && break; sleep 0.2; done
$PSQL -c "SELECT duck_start()" >/dev/null
pkill -f "[d]uck-node serve /tmp/duck_node" ; sleep 1
rm -rf $QUEUE
for i in $(seq 1 $N); do
  rm -f /tmp/duck_node$i.duckdb /tmp/duck_node$i.duckdb.wal
  printf 'tok%s\n' "$i" > $DIR/n$i.token; sudo -n chgrp postgres $DIR/n$i.token; chmod 640 $DIR/n$i.token
  nohup "$DNODE" serve /tmp/duck_node$i.duckdb "$(port $i)" "tok$i" >$DIR/node_$i.log 2>&1 &
done
for i in $(seq 1 $N); do
  for t in $(seq 1 50); do [ "$(NODEX $i 'SELECT 1')" = 1 ] && break; sleep 0.2; done
  expect "node n$i nghe tại cổng $(port $i)" "1" "$(NODEX $i 'SELECT 1')"
done
{
  [ "$N" -gt 1 ] && echo "queue: { path: $QUEUE }"
  echo "nodes:"
  for i in $(seq 1 $N); do printf '  - { name: n%s, uri: "node:localhost:%s", token_file: %s/n%s.token }\n' "$i" "$(port $i)" "$DIR" "$i"; done
  echo "node_timeout_s: 120"
  echo "replicate:"
  echo "  database: $DB"
  echo "  schemas:"
  echo "    - public"
} > $CFG
$CTL -c $CFG load >/dev/null && ok "nạp cấu hình YAML (database $DB)"

echo "== 1. Bootstrap: mọi bảng public khớp số dòng trên Postgres và $N node"
for t in $(seq 1 900); do
  pg=$(pg_counts)
  all=1
  for i in $(seq 1 $N); do [ "$(node_counts $i)" = "$pg" ] || { all=0; break; }; done
  [ $all = 1 ] && break
  sleep 2
done
tables=$(echo "$pg" | wc -l)
if [ $all = 1 ]; then ok "$tables bảng khớp trên $N node"; else bad "bootstrap $tables bảng" "khớp" "lệch ở node n$i"; fi

echo "== 2. Hiệu năng sinh đơn và đồng bộ ($ORDERS đơn mới)"
before_total=$(pg_total)
t_gen0=$(now)
docker exec -i -e ODOO_N=$ORDERS -e ODOO_BATCH=$BATCH -e PGOPTIONS="-c duck.wait_timeout_ms=600000" $CONTAINER odoo shell --no-http --db_host=127.0.0.1 --db_port=5432 --db_user=odoo --db_password="$ODOO_DB_PASSWORD" -d $DB < "$GEN" > $DIR/gen.log 2>&1
gen_rc=$?
t_gen1=$(now)
expect "sinh $ORDERS đơn không lỗi" "0" "$gen_rc"
gen_secs=$(secs $t_gen1 $t_gen0)
after_total=$(pg_total)
rows=$((after_total - before_total))
echo "  sinh xong sau ${gen_secs}s, thêm $rows dòng trên Postgres"
t_conv0=$(now)
for t in $(seq 1 1800); do
  pg=$(pg_counts)
  all=1
  for i in $(seq 1 $N); do [ "$(node_counts $i)" = "$pg" ] || { all=0; break; }; done
  [ $all = 1 ] && break
  sleep 1
done
t_conv1=$(now)
lag=$(secs $t_conv1 $t_conv0)
if [ $all = 1 ]; then ok "node bắt kịp Postgres sau ${lag}s (độ trễ sau commit cuối)"; else bad "node bắt kịp Postgres" "khớp" "chưa khớp ở n$i sau ${lag}s"; fi
echo "  thông lượng ước tính: $(echo "scale=0; $rows / ($gen_secs + $lag)" | bc) dòng/s (tính cả thời gian sinh)"

echo "== 3. Báo cáo nghiệp vụ: kết quả trên node khớp Postgres, đo thời gian"
for f in $REPORTS/*.sql; do
  name=$(basename "$f" .sql)
  sql=$(sed '/^--/d' "$f")
  t0=$(now); pg_out=$(PSQLD -c "$(cat "$f" | sed '/^--/d')" 2>&1); t1=$(now)
  pg_secs=$(secs $t1 $t0)
  echo "  $name: Postgres ${pg_secs}s -> $pg_out"
  for i in $(seq 1 $N); do
    t0=$(now); nd_out=$(NODE $i "$sql" 2>&1 | tail -n 1); t1=$(now)
    nd_secs=$(secs $t1 $t0)
    echo "    n$i ${nd_secs}s -> $nd_out"
    expect "$name khớp Postgres trên n$i" "$pg_out" "$nd_out"
  done
done

echo "== 4. Bất biến kế toán: mọi nguồn đều 0 dòng vi phạm"
inv=$(sed '/^--/d' "$REPORTS/r3_bat_bien_nghiep_vu.sql")
pg_inv=$(PSQLD -c "$inv" | tail -n 1)
echo "  Postgres: $pg_inv (cột: lệch tiền hàng, không cân, số hóa đơn đã ghi sổ; cách nhau bằng tab)"
expect "Postgres không có dòng vi phạm" "0${TAB}0" "$(echo "$pg_inv" | cut -f1,2)"
for i in $(seq 1 $N); do
  nd_inv=$(NODE $i "$inv" | tail -n 1)
  expect "n$i không có dòng vi phạm" "0${TAB}0" "$(echo "$nd_inv" | cut -f1,2)"
  expect "n$i có cùng số hóa đơn ghi sổ" "$(echo "$pg_inv" | cut -f3)" "$(echo "$nd_inv" | cut -f3)"
done

echo
[ $fail = 0 ] && echo "TẤT CẢ ĐẠT (Odoo, $N node)" || echo "CÓ LỖI (Odoo, $N node)"
exit $fail
