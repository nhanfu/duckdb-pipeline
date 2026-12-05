#!/bin/bash
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DNODE=$ROOT/zig-out/bin/duck-node
N=1; BASE=9494
ONLY=""
while getopts "n:p:qs:h" o; do
  case $o in
    n) N=$OPTARG ;;
    p) BASE=$OPTARG ;;
    q) ONLY="1 2 5 10" ;;
    s) ONLY="$OPTARG" ;;
    *) echo "dùng: $0 [-n số_node] [-p cổng_node_đầu] [-q (smoke: mục 1 2 5 10)] [-s \"danh sách mục\"]"; exit 2 ;;
  esac
done
[[ "$N" =~ ^[0-9]+$ ]] && [ "$N" -ge 1 ] || { echo "số node phải là số nguyên >= 1"; exit 2; }

DIR=/tmp/duck_e2e
CFG=$DIR/duck_e2e.yaml
QUEUE=$DIR/queue
VICTIM=$N
PSQL="sudo -n -u postgres psql -d postgres -Atq"
CTL="$ROOT/zig-out/bin/duckctl"
port() { echo $((BASE + $1 - 1)); }
NODEX() { local i=$1 sql=${2//\'\'/\'}; "$DNODE" query "$(port $i)" "tok$i" "$sql" 2>&1 | tail -n 1; }
NODE() { NODEX "$1" "SET search_path = 'public,main'; $2"; }
REMOVED() { $PSQL -c "SELECT coalesce((SELECT removed::int FROM duck_ctl.node_flag WHERE name='n$1'), 0)"; }
SCOPEHASH() { $PSQL -c "SELECT coalesce((SELECT v FROM duck_ctl.scope WHERE k='scope'), '')"; }
PGD() { $PSQL -c "SET duck.route_reads=off" -c "$1" | tail -n 1; }
NODES_GUC() { local s="" i; for i in $(seq 1 $N); do s+="${s:+,}n$i=node:localhost:$(port $i)#tok$i"; done; echo "$s"; }
nodes_block() {
  local i o
  for i in $(seq 1 $N); do
    if [ "$1" = inline ]; then o="token: tok$i"; else o="token_file: $DIR/n$i.token"; fi
    [ "${APPENDER:-0}" = 1 ] && o="$o, appender: true"
    printf '  - { name: n%s, uri: "node:localhost:%s", %s }\n' "$i" "$(port $i)" "$o"
  done
}
write_cfg() {
  {
    [ "$N" -gt 1 ] && echo "queue: { path: $QUEUE }"
    echo "nodes:"; nodes_block "${2:-file}"
    echo "node_timeout_s: 10"
    echo "replicate:"
    echo "  database: postgres"
    echo "  schemas:"
    printf '%b\n' "$1"
  } > $CFG
}
start_node() { nohup "$DNODE" serve /tmp/duck_node$1.duckdb "$(port $1)" "tok$1" >$DIR/node_$1.log 2>&1 & }
fail=0
want() { [ -z "$ONLY" ] || [[ " $ONLY " == *" $1 "* ]]; }
ok()   { echo "  ok   $1"; }
bad()  { echo "  FAIL $1 (mong đợi '$2', nhận '$3')"; fail=1; }
expect() { [ "$3" = "$2" ] && ok "$1" || bad "$1" "$2" "$3"; }
waitnode() {
  local v="" fi_=0
  for t in $(seq 1 ${4:-100}); do
    fi_=0
    for i in $(seq 1 $N); do v=$(NODE $i "$2"); [ "$v" = "$3" ] || { fi_=$i; break; }; done
    [ $fi_ = 0 ] && { ok "$1 (đủ $N node)"; return; }
    sleep 0.2
  done
  bad "$1 (node n$fi_)" "$3" "$v"
}
waitlsn() {
  local t="" v="" i fi_=0
  for t in $(seq 1 ${3:-300}); do
    fi_=0
    for i in $(seq 1 $N); do v=$(NODEX $i "SELECT CASE WHEN lsn >= $2 THEN 1 ELSE 0 END FROM main._sync_offset"); [ "$v" = 1 ] || { fi_=$i; break; }; done
    [ $fi_ = 0 ] && { ok "$1 (đủ $N node)"; return; }
    sleep 0.2
  done
  bad "$1 (node n$fi_)" "1" "${v:-0}"
}
waitfor() { for i in $(seq 1 ${4:-100}); do v=$(eval "$2"); [ "$v" = "$3" ] && { ok "$1"; return; }; sleep 0.2; done; bad "$1" "$3" "$v"; }
workers() { $PSQL -c "SELECT count(*) FROM duck_workers()"; }
disable_relay() {
  $PSQL -c "ALTER SYSTEM SET duck.enabled = off" -c "SELECT pg_reload_conf()" >/dev/null
  for t in $(seq 1 100); do [ "$(workers)" = 0 ] && break; sleep 0.2; done
}
enable_relay() {
  $PSQL -c "ALTER SYSTEM RESET duck.enabled" -c "SELECT pg_reload_conf()" >/dev/null
  for t in $(seq 1 50); do [ "$($PSQL -c 'SHOW duck.enabled')" = on ] && break; sleep 0.2; done
  $PSQL -c "SELECT duck_start()" >/dev/null
}

echo "== 0. Chuẩn bị: $N node duck-node (cổng $BASE..$(port $N)), token riêng từng node"
pkill -f "[d]uck-node serve /tmp/duck_node" ; pkill -f "[d]uckdb -no-agent /tmp/duck_node" ; sleep 1
mkdir -p $DIR
sudo -n chgrp postgres $DIR && chmod 775 $DIR
disable_relay
for t in $(seq 1 100); do [ "$(workers)" = 0 ] && break; sleep 0.2; done
$PSQL -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='duck_slot'" >/dev/null
$PSQL -c "DELETE FROM duck_ctl.node_status" -c "DELETE FROM duck_ctl.relay_status" -c "DELETE FROM duck_ctl.node_flag" -c "DELETE FROM duck_ctl.scope" >/dev/null
enable_relay
rm -rf $QUEUE
for i in $(seq 1 $N); do
  rm -f /tmp/duck_node$i.duckdb /tmp/duck_node$i.duckdb.wal
  printf 'tok%s\n' "$i" > $DIR/n$i.token; sudo -n chgrp postgres $DIR/n$i.token; chmod 640 $DIR/n$i.token
  start_node $i
done
for i in $(seq 1 $N); do
  for t in $(seq 1 50); do [ "$(NODEX $i 'SELECT 1')" = 1 ] && break; sleep 0.2; done
  expect "node n$i nghe tại cổng $(port $i)" "1" "$(NODEX $i 'SELECT 1')"
done
$PSQL -c "ALTER SYSTEM SET duck.nodes = '$(NODES_GUC)'" -c "ALTER SYSTEM SET duck.queue_path = '$([ $N -gt 1 ] && echo $QUEUE)'" -c "SELECT pg_reload_conf()" >/dev/null
if [ "${APPENDER:-0}" = 1 ]; then
  write_cfg "    - public"
  $CTL -c $CFG load >/dev/null && echo "  (APPENDER=1: nạp cấu hình YAML có appender: true cho mọi node)"
fi

if want 1; then
echo "== 1. DML đi tới các node"
$PSQL -c "DROP TABLE IF EXISTS e_users CASCADE" -c "CREATE TABLE e_users(id int primary key, name text, tags text[])" -c "INSERT INTO e_users VALUES (1,'an','{a,b}'),(2,'binh',NULL)"
waitnode "insert" "SELECT count(*) FROM e_users" 2
$PSQL -c "UPDATE e_users SET name='an2' WHERE id=1" -c "DELETE FROM e_users WHERE id=2"
waitnode "update+delete" "SELECT string_agg(name,',') FROM e_users" "an2"
fi

if want 2; then
echo "== 2. DDL đi tới các node"
$PSQL -c "ALTER TABLE e_users ADD COLUMN age int" -c "UPDATE e_users SET age=7 WHERE id=1"
waitnode "alter add column" "SELECT age FROM e_users WHERE id=1" 7
$PSQL -c "CREATE TABLE e_nopk(a int, b text)" -c "INSERT INTO e_nopk VALUES (1,'x'),(1,'x')" -c "UPDATE e_nopk SET b='y' WHERE a=1"
waitnode "bảng không khóa chính (REPLICA IDENTITY FULL)" "SELECT count(*) FROM e_nopk WHERE b='y'" 2
$PSQL -c "DROP TABLE e_nopk"
waitnode "drop table" "SELECT count(*) FROM duckdb_tables() WHERE table_name='e_nopk'" 0
fi

if want 3; then
echo "== 3. Đọc được định tuyến tới node"
for i in $(seq 1 $N); do NODEX $i "UPDATE public.e_users SET name=''TU_NODE'' WHERE id=1" >/dev/null; done
expect "route_reads=on đọc từ node" "TU_NODE" "$($PSQL -c 'SELECT name FROM e_users WHERE id=1')"
expect "route_reads=off đọc từ Postgres" "an2" "$($PSQL -c "SET duck.route_reads=off" -c 'SELECT name FROM e_users WHERE id=1' | tail -n 1)"
for i in $(seq 1 $N); do NODEX $i "UPDATE public.e_users SET name=''an2'' WHERE id=1" >/dev/null; done
fi

if want 4; then
echo "== 4. Quy tắc không định tuyến"
for i in $(seq 1 $N); do NODEX $i "UPDATE public.e_users SET name=''TU_NODE'' WHERE id=1" >/dev/null; done
expect "trong transaction đã ghi: đọc Postgres" "an2" "$($PSQL -c 'BEGIN' -c "UPDATE e_users SET age=8 WHERE id=1" -c 'SELECT name FROM e_users WHERE id=1' -c 'ROLLBACK' | grep -v '^BEGIN\|^UPDATE\|^ROLLBACK')"
expect "FOR UPDATE: đọc Postgres" "an2" "$($PSQL -c 'BEGIN' -c 'SELECT name FROM e_users WHERE id=1 FOR UPDATE' -c 'ROLLBACK' | grep -v '^BEGIN\|^ROLLBACK')"
expect "bảng không replicate (pg_catalog): đọc Postgres" "1" "$($PSQL -c "SELECT count(*) FROM pg_class WHERE relname='e_users'")"
for i in $(seq 1 $N); do NODEX $i "UPDATE public.e_users SET name=''an2'' WHERE id=1" >/dev/null; done
fi

if want 5; then
echo "== 5. Read-after-write"
$PSQL -c "TRUNCATE e_users" >/dev/null
waitnode "truncate lan tới node" "SELECT count(*) FROM e_users" 0
SQL=""; for i in $(seq 1 60); do SQL="$SQL INSERT INTO e_users(id,name) VALUES ($i,'r$i'); SELECT count(*) FROM e_users;"; done
res=$(echo "$SQL" | $PSQL | grep -v '^INSERT' | tr '\n' ' ')
want=$(seq 1 60 | tr '\n' ' ')
expect "60 lần ghi-rồi-đọc thấy ngay" "$want" "$res"
fi

if want 5; then
echo "== 5b. Commit không thuộc publication (sequence) không làm read-after-write treo"
$PSQL -c "CREATE SEQUENCE IF NOT EXISTS e_seq" >/dev/null
t0=$(date +%s%N)
out=$(printf "SELECT nextval('e_seq');\nSELECT count(*) FROM e_users;\n" | $PSQL 2>&1 | tail -n 1)
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
[[ "$out" =~ ^[0-9]+$ ]] && ok "đọc ngay sau commit sequence: $out dòng trong ${ms}ms" || bad "đọc sau commit sequence" "số dòng" "$out"
[ "$ms" -lt 3000 ] && ok "không phải chờ hết timeout (${ms}ms < 3000ms)" || bad "độ trễ" "<3000ms" "${ms}ms"
fi

if want 6; then
echo "== 6. Rơi về Postgres khi node không hiểu truy vấn"
expect "hàm chỉ có ở Postgres" "1" "$($PSQL -c "SELECT count(*) FROM e_users WHERE pg_catalog.pg_get_userbyid(10) = 'postgres' AND id=1")"
expect "cast kiểu Postgres" "1" "$($PSQL -c "SELECT count(*) FROM e_users WHERE id = '1'::oid::int")"
fi

if want 7; then
echo "== 7. duck_query / duck_wait_lsn"
expect "duck_query trả jsonb" "1" "$($PSQL -c "SELECT (duck_query('n1','SELECT 1 AS x')->>'x')")"
expect "duck_wait_lsn đạt" "t" "$($PSQL -c "INSERT INTO e_users(id,name) VALUES (999,'w')" -c "SELECT duck_wait_lsn('n1', duck_last_commit_lsn(), 5000)" | tail -n 1)"
expect "duck_wait_lsn hết hạn với LSN xa" "f" "$($PSQL -c "SELECT duck_wait_lsn('n1', (pg_current_wal_lsn() + 1000000000), 300)")"
fi

if want 8; then
echo "== 8. Slot tiến lên khi các node đã áp"
a=$($PSQL -c "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_slot'")
$PSQL -c "INSERT INTO e_users(id,name) VALUES (1000,'s')" >/dev/null; sleep 3
b=$($PSQL -c "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_slot'")
[ "$b" -gt "$a" ] && ok "confirmed_flush_lsn tăng ($a -> $b)" || bad "slot tiến" "tăng" "$a -> $b"
fi

if want 9; then
echo "== 9. Relay dừng rồi chạy lại (duck.enabled tắt/bật): ghi vẫn chạy, không mất event"
base=$(PGD "SELECT count(*) FROM e_users")
disable_relay
for i in $(seq 1 20); do $PSQL -c "INSERT INTO e_users(id,name) VALUES ($((2000+i)),'relay_dung')" >/dev/null; done
expect "ghi vẫn thành công khi relay dừng" "$((base+20))" "$(PGD 'SELECT count(*) FROM e_users')"
enable_relay
waitnode "node bắt kịp sau khi relay chạy lại" "SELECT count(*) FROM e_users" "$((base+20))"
sleep 3
c1=$($PSQL -c "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_slot'")
$PSQL -c "INSERT INTO e_users(id,name) VALUES (3000,'sau_restart_relay')" >/dev/null; sleep 3
c2=$($PSQL -c "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_slot'")
[ "$c2" -gt "$c1" ] && ok "slot tiếp tục tiến sau khi relay chạy lại" || bad "slot tiến" "tăng" "$c1 -> $c2"
fi

if want 10; then
echo "== 10. Node chết quá hạn (n$VICTIM) bị loại, quay lại thì bootstrap từ snapshot Postgres"
pkill -f "[d]uck-node serve /tmp/duck_node$VICTIM.duckdb"; sleep 1
for i in $(seq 1 10); do $PSQL -c "INSERT INTO e_users(id,name) VALUES ($((4000+i)),'node_chet')" >/dev/null; done
$PSQL -c "DELETE FROM e_users WHERE id = 2001" >/dev/null
for t in $(seq 1 40); do [ "$(REMOVED $VICTIM)" = 1 ] && break; sleep 1; done
expect "node n$VICTIM bị đánh dấu removed" "1" "$(REMOVED $VICTIM)"
for i in $(seq 1 $N); do [ $i = $VICTIM ] || expect "node n$i vẫn hoạt động" "0" "$(REMOVED $i)"; done
start_node $VICTIM
want=$(PGD "SELECT count(*) FROM e_users")
for t in $(seq 1 90); do [ "$(REMOVED $VICTIM)" = 0 ] && break; sleep 1; done
waitnode "node bootstrap lại, dữ liệu khớp Postgres" "SELECT count(*) FROM e_users" "$want"
expect "bản ghi đã xóa lúc node chết không còn" "0" "$(NODE $VICTIM "SELECT count(*) FROM e_users WHERE id=2001")"
expect "cờ removed được xóa" "0" "$(REMOVED $VICTIM)"
$PSQL -c "INSERT INTO e_users(id,name) VALUES (5000,'sau_bootstrap')" >/dev/null
waitnode "tiếp tục nhận event sau bootstrap" "SELECT name FROM e_users WHERE id=5000" "sau_bootstrap"
fi

if want 12; then
echo "== 12. Đọc: định tuyến đúng và truy vấn thực tế cho kết quả khớp Postgres"
cmp_q() {
  local pg nd i
  pg=$($PSQL -c "SET duck.route_reads=off" -c "$2" 2>&1 | tail -n 1)
  for i in $(seq 1 $N); do
    local q="${2//e_read/public.e_read}"
    q="${q//e_dim/public.e_dim}"
    nd=$(NODEX $i "${q//\'/\'\'}")
    expect "$1 (n$i)" "$pg" "$nd"
  done
}
LSN_E_READ=$($PSQL -c "DROP TABLE IF EXISTS e_read, e_dim CASCADE" -c "CREATE TABLE e_dim(code text PRIMARY KEY, label text)" -c "INSERT INTO e_dim VALUES ('north','Bắc'),('south','Nam'),('east','Đông'),('west','Tây')" -c "CREATE TABLE e_read(id bigint PRIMARY KEY, region text, status text, amount numeric(12,2), flag boolean, ts timestamptz, tags text[], j jsonb, name text, qty int)" -c "INSERT INTO e_read SELECT g, (ARRAY['north','south','east','west'])[1+g%4], (ARRAY['open','closed','hold'])[1+g%3], round((g*37 % 100000)/100.0, 2), g%2=0, timestamptz '2026-06-01' + make_interval(hours => g), ARRAY['t'||(g%5),'u'||(g%7)], jsonb_build_object('k', g%10, 'tag', 'x'||(g%3)), CASE WHEN g%11=0 THEN NULL ELSE 'Tên '||g||' ñ' END, CASE WHEN g%13=0 THEN NULL ELSE g%50 END FROM generate_series(1,20000) g" -c "SELECT duck_last_commit_lsn() - '0/0'::pg_lsn" | tail -n 1)
expect "Postgres có đủ dữ liệu sau khi tạo" "20000" "$($PSQL -c "SET duck.route_reads=off" -c 'SELECT count(*) FROM e_read' | tail -n 1)"
waitlsn "node đã áp tới LSN commit tạo e_read" "$LSN_E_READ" 1500

echo "-- routing"
expect "route_reads=on: đếm đúng trên Postgres" "20000" "$($PSQL -c 'SELECT count(*) FROM e_read')"
for i in $(seq 1 $N); do NODEX $i "UPDATE public.e_read SET name=''NODE_ONLY'' WHERE id=1" >/dev/null; done
expect "routing: dòng chỉ có trên node được trả về" "NODE_ONLY" "$($PSQL -c 'SELECT name FROM e_read WHERE id=1')"
expect "routing: aggregate có điều kiện đi tới node" "1" "$($PSQL -c "SELECT count(*) FROM e_read WHERE name='NODE_ONLY'")"
expect "routing: route_reads=off đọc Postgres" "0" "$($PSQL -c "SET duck.route_reads=off" -c "SELECT count(*) FROM e_read WHERE name='NODE_ONLY'" | tail -n 1)"
for i in $(seq 1 $N); do NODEX $i "UPDATE public.e_read SET name=''Tên 1 ñ'' WHERE id=1" >/dev/null; done
expect "routing: đã khôi phục dòng trên node" "Tên 1 ñ" "$($PSQL -c 'SELECT name FROM e_read WHERE id=1')"

echo "-- truy vấn thực tế (so Postgres và node)"
cmp_q "lọc BETWEEN và AND" "SELECT count(*) FROM e_read WHERE status='open' AND amount BETWEEN 10 AND 500"
cmp_q "group by, sum numeric" "SELECT string_agg(region||':'||c||':'||s, '|' ORDER BY region) FROM (SELECT region, count(*) c, sum(amount) s FROM e_read GROUP BY region) t"
cmp_q "join với bảng nhỏ" "SELECT count(*)||'|'||sum(r.qty) FROM e_read r JOIN e_dim d ON d.code = r.region WHERE d.label <> 'Nam'"
cmp_q "window row_number top 1 mỗi nhóm" "SELECT string_agg(region||'='||id, '|' ORDER BY region) FROM (SELECT region, id, row_number() OVER (PARTITION BY region ORDER BY amount DESC, id) rn FROM e_read) t WHERE rn=1"
cmp_q "NULL: count và count distinct" "SELECT count(*)||'|'||count(name)||'|'||count(qty)||'|'||count(DISTINCT coalesce(qty,-1)) FROM e_read"
cmp_q "IS DISTINCT FROM với NULL" "SELECT count(*) FROM e_read WHERE name IS DISTINCT FROM 'Tên 5 ñ'"
cmp_q "text Unicode và NULL" "SELECT string_agg(coalesce(name,'<null>'), '|' ORDER BY id) FROM (SELECT id, name FROM e_read WHERE id <= 30) t"
cmp_q "LIKE và length Unicode" "SELECT count(*)||'|'||sum(length(name)) FROM e_read WHERE name LIKE 'Tên 1%'"
cmp_q "unnest mảng" "SELECT count(*) FROM e_read t, unnest(t.tags) AS u(x) WHERE x LIKE 't%'"
cmp_q "ngày giờ theo tháng" "SELECT string_agg(y||'-'||m||':'||c, '|' ORDER BY y, m) FROM (SELECT extract(year FROM ts)::int y, extract(month FROM ts)::int m, count(*) c FROM e_read GROUP BY 1,2) t"
cmp_q "jsonb ->>" "SELECT count(*) FROM e_read WHERE j->>'tag' = 'x1'"
cmp_q "FILTER và CASE" "SELECT count(*) FILTER (WHERE flag)||'|'||count(*) FILTER (WHERE NOT flag)||'|'||sum(CASE WHEN status='hold' THEN 1 ELSE 0 END) FROM e_read"
cmp_q "LIMIT OFFSET có ORDER BY" "SELECT string_agg(id::text, '|' ORDER BY id) FROM (SELECT id FROM e_read ORDER BY id LIMIT 5 OFFSET 100) t"
cmp_q "EXISTS và IN" "SELECT count(*) FROM e_read r WHERE EXISTS (SELECT 1 FROM e_dim d WHERE d.code = r.region AND d.label LIKE 'B%') AND r.qty IN (1,2,3)"
cmp_q "CTE với DISTINCT" "WITH x AS (SELECT DISTINCT region, status FROM e_read) SELECT count(*) FROM x"
cmp_q "numeric chính xác" "SELECT sum(amount)::text FROM e_read WHERE region='north'"
cmp_q "max, min có NULL" "SELECT coalesce(max(qty),-1)||'|'||min(qty) FROM e_read"
cmp_q "avg làm tròn" "SELECT round(avg(amount),2)::text FROM e_read"
fi

if want 11; then
echo "== 11. duckctl: file cấu hình YAML, phạm vi replicate, start/stop, reload"
(cd "$ROOT" && zig build 2>&1 | tail -3)
CTL="$ROOT/zig-out/bin/duckctl"

printf 'replicate:\n  database: postgres\n' > $DIR/bad.yaml
$CTL -c $DIR/bad.yaml check >$DIR/bad.out 2>&1; rc=$?
expect "check từ chối cấu hình thiếu schemas (mã thoát 1)" "1" "$rc"
grep -q "schemas" $DIR/bad.out && ok "thông báo lỗi nêu rõ khóa thiếu" || bad "thông báo lỗi" "chứa 'schemas'" "$(cat $DIR/bad.out)"
write_cfg "    - name: public\n      tables: [khong_ton_tai_xyz]"
$CTL -c $CFG load >$DIR/bad.out 2>&1; rc=$?
expect "load từ chối bảng không tồn tại (mã thoát 1)" "1" "$rc"
expect "file cấu hình hỏng không được áp" "" "$($PSQL -c "SHOW duck.config_file")"

$PSQL -c "SET client_min_messages=warning" -c "DROP SCHEMA IF EXISTS e_in CASCADE" -c "DROP SCHEMA IF EXISTS e_out CASCADE" -c "CREATE SCHEMA e_in" -c "CREATE TABLE e_in.t(id int primary key, v text)" -c "INSERT INTO e_in.t VALUES (1,'a')" >/dev/null
write_cfg "    - public\n    - e_in"
$CTL -c $CFG check >/dev/null && ok "check chấp nhận cấu hình hợp lệ" || bad "check" "mã 0" "lỗi"
$CTL -c $CFG load && ok "load" || bad "load" "mã 0" "lỗi"
expect "server dùng đúng file cấu hình" "$CFG" "$($PSQL -c "SHOW duck.config_file")"
waitfor "publication theo phạm vi YAML (comment duck-scope)" "$PSQL -c \"SELECT left(obj_description(oid,'pg_publication'),11) FROM pg_publication WHERE pubname='duck_pub'\"" "duck-scope:" 150
waitfor "relay chạy sau khi nạp" "workers" 1 150
expect "bảng trong phạm vi: public.e_users, e_in.t" "1" "$($PSQL -c "SELECT count(*) FROM duck_replicated_tables() WHERE schemaname='e_in' AND tablename='t'")"

$PSQL -c "CREATE SCHEMA e_out" -c "CREATE TABLE e_out.t(id int primary key)" -c "INSERT INTO e_out.t VALUES (1),(2)" \
      -c "CREATE TABLE e_in.t2(id int primary key)" -c "INSERT INTO e_in.t2 VALUES (1)" -c "INSERT INTO e_in.t VALUES (2,'b')" >/dev/null
waitnode "bảng tạo sau trong schema được replicate" "SELECT count(*) FROM e_in.t2" 1
waitnode "dữ liệu bảng trong phạm vi" "SELECT count(*) FROM e_in.t" 2
for i in $(seq 1 $N); do expect "n$i: bảng ngoài phạm vi không được tạo" "0" "$(NODE $i "SELECT count(*) FROM duckdb_tables() WHERE schema_name='e_out'")"; done
expect "bảng ngoài phạm vi vẫn đọc được (từ Postgres)" "2" "$($PSQL -c "SELECT count(*) FROM e_out.t")"
for i in $(seq 1 $N); do NODEX $i "UPDATE e_in.t SET v=''TU_NODE'' WHERE id=1" >/dev/null; done
expect "bảng trong phạm vi được định tuyến tới node" "TU_NODE" "$($PSQL -c "SELECT v FROM e_in.t WHERE id=1")"
for i in $(seq 1 $N); do NODEX $i "UPDATE e_in.t SET v=''a'' WHERE id=1" >/dev/null; done

h0=$(SCOPEHASH)
write_cfg "    - public\n    - name: e_in\n      tables: [t]"
$CTL -c $CFG reload && ok "reload" || bad "reload" "mã 0" "lỗi"
waitfor "băm phạm vi trong duck_ctl đổi" "[ \"\$(SCOPEHASH)\" != \"$h0\" ] && echo doi" doi 150
waitfor "node dựng lại xong (cờ removed xóa)" "REMOVED $VICTIM" 0 400
want=$(PGD "SELECT count(*) FROM e_users")
waitnode "dữ liệu khớp Postgres sau khi dựng lại" "SELECT count(*) FROM e_users" "$want"
expect "phạm vi mới chỉ còn e_in.t" "t" "$($PSQL -c "SELECT string_agg(tablename, ',') FROM duck_replicated_tables() WHERE schemaname='e_in'")"
$PSQL -c "INSERT INTO e_in.t2 VALUES (99)" -c "INSERT INTO e_in.t VALUES (3,'c')" >/dev/null
waitnode "bảng còn trong phạm vi vẫn nhận event" "SELECT count(*) FROM e_in.t" 3
for i in $(seq 1 $N); do expect "n$i: bảng đã ra khỏi phạm vi ngừng nhận event" "1" "$(NODE $i "SELECT count(*) FROM e_in.t2")"; done

$CTL -c $CFG status | grep -q "worker duck relay" && ok "status liệt kê worker" || bad "status" "có 'worker duck relay'" "thiếu"
for i in $(seq 1 $N); do $CTL -c $CFG status | grep -q "^node n$i" && ok "status có dòng node n$i" || bad "status" "có dòng node n$i" "thiếu"; done
$CTL -c $CFG stop && ok "stop" || bad "stop" "mã 0" "lỗi"
expect "không còn worker nào" "0" "$(workers)"
$PSQL -c "INSERT INTO e_users(id,name) VALUES (6000,'khi_dung')" >/dev/null; sleep 2
expect "đang dừng: node không nhận event" "0" "$(NODE 1 "SELECT count(*) FROM e_users WHERE id=6000")"
expect "đang dừng: đọc đi thẳng Postgres (tắt định tuyến)" "khi_dung" "$($PSQL -c "SELECT name FROM e_users WHERE id=6000")"
$CTL -c $CFG start && ok "start" || bad "start" "mã 0" "lỗi"
expect "relay chạy lại" "1" "$(workers)"
waitnode "node bắt kịp event ghi lúc dừng" "SELECT name FROM e_users WHERE id=6000" "khi_dung"
$CTL -c $CFG restart >/dev/null && ok "restart" || bad "restart" "mã 0" "lỗi"
expect "restart: worker chạy lại" "1" "$(workers)"
$PSQL -c "INSERT INTO e_users(id,name) VALUES (6001,'sau_restart')" >/dev/null
waitnode "restart: vẫn đồng bộ" "SELECT name FROM e_users WHERE id=6001" "sau_restart"

write_cfg "    - public" file
$CTL -c $CFG reload >/dev/null && ok "reload với token_file" || bad "reload token_file" "mã 0" "lỗi"
$PSQL -c "INSERT INTO e_users(id,name) VALUES (7000,'token_file')" >/dev/null
waitnode "node nhận event khi token đọc từ file" "SELECT name FROM e_users WHERE id=7000" "token_file"
chmod 644 $DIR/n1.token
$CTL -c $CFG check >$DIR/bad.out 2>&1; rc=$?
expect "check từ chối file token cho người khác đọc (mã thoát 1)" "1" "$rc"
grep -q "cho người khác truy cập" $DIR/bad.out && ok "thông báo nêu rõ lý do và cách sửa" || bad "thông báo quyền" "chứa 'cho người khác truy cập'" "$(cat $DIR/bad.out)"
chmod 640 $DIR/n1.token
write_cfg "    - public" inline; chmod 644 $CFG
$CTL -c $CFG check >$DIR/bad.out 2>&1; rc=$?
expect "check từ chối token viết thẳng khi file cấu hình ai cũng đọc được" "1" "$rc"
chmod 640 $CFG; $CTL -c $CFG check >/dev/null && ok "mode 640 thì chấp nhận" || bad "mode 640" "mã 0" "lỗi"
write_cfg "    - public" file; chmod 644 $CFG
$CTL -c $CFG reload >/dev/null

$PSQL -c "DROP ROLE IF EXISTS e_plain" -c "CREATE ROLE e_plain" >/dev/null
out=$($PSQL -c "SET ROLE e_plain" -c "SHOW duck.nodes" 2>&1 | tail -n 1)
echo "$out" | grep -qi "pg_read_all_settings" && ok "user thường không đọc được duck.nodes" || bad "GUC duck.nodes" "bị từ chối" "$out"
out=$($PSQL -c "SET ROLE e_plain" -c "SHOW duck.conninfo" 2>&1 | tail -n 1)
echo "$out" | grep -qi "pg_read_all_settings" && ok "user thường không đọc được duck.conninfo" || bad "GUC duck.conninfo" "bị từ chối" "$out"
$PSQL -c "DROP ROLE e_plain" >/dev/null

$PSQL -c "ALTER SYSTEM RESET duck.config_file" -c "ALTER SYSTEM RESET duck.config_generation" -c "SELECT pg_reload_conf()" >/dev/null
waitfor "về chế độ GUC" "$PSQL -c \"SHOW duck.config_file\"" "" 50
sleep 4
$PSQL -c "SET client_min_messages=warning" -c "DROP PUBLICATION duck_pub" -c "CREATE PUBLICATION duck_pub FOR ALL TABLES" -c "DROP SCHEMA e_in CASCADE" -c "DROP SCHEMA e_out CASCADE" >/dev/null
$PSQL -c "DELETE FROM duck_ctl.scope" >/dev/null
waitfor "worker chạy ở chế độ GUC" "workers" 1 100
$PSQL -c "INSERT INTO e_users(id,name) VALUES (6002,'cuoi')" >/dev/null
waitnode "đồng bộ lại ở chế độ GUC" "SELECT name FROM e_users WHERE id=6002" "cuoi"

fi

if want 13; then
echo "== 13. Tunnel (duck.tunnel=on): DataRow Postgres thẳng từ node khớp kết quả Postgres"
$PSQL -c "ALTER SYSTEM SET duck.tunnel = on" -c "SELECT pg_reload_conf()" >/dev/null
waitfor "tunnel đã bật" "$PSQL -c \"SHOW duck.tunnel\"" "on" 50
tq() {
  local pg nd
  pg=$($PSQL -c "SET duck.route_reads=off" -c "$1" 2>&1)
  nd=$($PSQL -c "$1" 2>&1)
  expect "tunnel: $2" "$pg" "$nd"
}
tq "SELECT count(*) FROM e_read WHERE status='open'" "đếm"
tq "SELECT id, flag, qty, name, region FROM e_read WHERE id IN (1,2,11,13,20) ORDER BY id" "bool, NULL, unicode"
tq "SELECT id, tags, j FROM e_read WHERE id <= 3 ORDER BY id" "cột không đẩy tunnel (fallback)"
tq "SELECT max(id), min(id) FROM e_read" "tổng hợp"
tq "SELECT id, ts::date FROM e_read WHERE id IN (5,24) ORDER BY id" "date"
$PSQL -c "ALTER SYSTEM RESET duck.tunnel" -c "SELECT pg_reload_conf()" >/dev/null
waitfor "tunnel đã tắt" "$PSQL -c \"SHOW duck.tunnel\"" "off" 50
fi

echo; [ $fail = 0 ] && echo "TẤT CẢ ĐẠT ($N node)" || echo "CÓ LỖI ($N node)"; exit $fail
