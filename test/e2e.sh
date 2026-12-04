#!/bin/bash
# Kiểm thử end-to-end trên Postgres đang chạy extension `duck` (database postgres) + node Quack n1 (cổng 9494).
# Yêu cầu: ext/install.sh đã chạy, duck.nodes trỏ tới n1, Redis đang chạy.
PSQL="sudo -n -u postgres psql -d postgres -Atq"
NODE() { duckdb -no-agent :memory: -csv -noheader -c "ATTACH 'quack:localhost:9494' AS r (TYPE quack, TOKEN 'secret'); USE r.public; $1" 2>&1 | tail -n 1; }
# ghi trực tiếp lên node (UPDATE không chạy được qua ATTACH Quack, nên dùng quack_query)
NODEX() { duckdb -no-agent :memory: -csv -noheader -c "SELECT * FROM quack_query('quack:localhost:9494', '$1', token='secret')" 2>&1 | tail -n 1; }
# đọc thẳng từ Postgres (tắt định tuyến) để lấy "sự thật" làm mốc so sánh
PGD() { $PSQL -c "SET duck.route_reads=off" -c "$1" | tail -n 1; }
fail=0
ok()   { echo "  ok   $1"; }
bad()  { echo "  FAIL $1 (mong đợi '$2', nhận '$3')"; fail=1; }
expect() { [ "$3" = "$2" ] && ok "$1" || bad "$1" "$2" "$3"; }
# chờ node có kết quả mong đợi (tối đa 20s)
waitnode() { for i in $(seq 1 100); do v=$(NODE "$2"); [ "$v" = "$3" ] && { ok "$1"; return; }; sleep 0.2; done; bad "$1" "$3" "$v"; }

echo "== 1. DML đi tới node"
$PSQL -c "DROP TABLE IF EXISTS e_users CASCADE" -c "CREATE TABLE e_users(id int primary key, name text, tags text[])" -c "INSERT INTO e_users VALUES (1,'an','{a,b}'),(2,'binh',NULL)"
waitnode "insert" "SELECT count(*) FROM e_users" 2
$PSQL -c "UPDATE e_users SET name='an2' WHERE id=1" -c "DELETE FROM e_users WHERE id=2"
waitnode "update+delete" "SELECT string_agg(name,',') FROM e_users" "an2"

echo "== 2. DDL đi tới node"
$PSQL -c "ALTER TABLE e_users ADD COLUMN age int" -c "UPDATE e_users SET age=7 WHERE id=1"
waitnode "alter add column" "SELECT age FROM e_users WHERE id=1" 7
$PSQL -c "CREATE TABLE e_nopk(a int, b text)" -c "INSERT INTO e_nopk VALUES (1,'x'),(1,'x')" -c "UPDATE e_nopk SET b='y' WHERE a=1"
waitnode "bảng không khóa chính (REPLICA IDENTITY FULL)" "SELECT count(*) FROM e_nopk WHERE b='y'" 2
$PSQL -c "DROP TABLE e_nopk"
waitnode "drop table" "SELECT count(*) FROM duckdb_tables() WHERE table_name='e_nopk'" 0

echo "== 3. Đọc được định tuyến tới node"
# Làm node khác Postgres có chủ đích để phân biệt nguồn đọc
NODEX "UPDATE public.e_users SET name=''TU_NODE'' WHERE id=1" >/dev/null
expect "route_reads=on đọc từ node" "TU_NODE" "$($PSQL -c 'SELECT name FROM e_users WHERE id=1')"
expect "route_reads=off đọc từ Postgres" "an2" "$($PSQL -c "SET duck.route_reads=off" -c 'SELECT name FROM e_users WHERE id=1' | tail -n 1)"
NODEX "UPDATE public.e_users SET name=''an2'' WHERE id=1" >/dev/null

echo "== 4. Quy tắc không định tuyến"
NODEX "UPDATE public.e_users SET name=''TU_NODE'' WHERE id=1" >/dev/null
expect "trong transaction đã ghi: đọc Postgres" "an2" "$($PSQL -c 'BEGIN' -c "UPDATE e_users SET age=8 WHERE id=1" -c 'SELECT name FROM e_users WHERE id=1' -c 'ROLLBACK' | grep -v '^BEGIN\|^UPDATE\|^ROLLBACK')"
expect "FOR UPDATE: đọc Postgres" "an2" "$($PSQL -c 'BEGIN' -c 'SELECT name FROM e_users WHERE id=1 FOR UPDATE' -c 'ROLLBACK' | grep -v '^BEGIN\|^ROLLBACK')"
expect "bảng không replicate (pg_catalog): đọc Postgres" "1" "$($PSQL -c "SELECT count(*) FROM pg_class WHERE relname='e_users'")"
NODEX "UPDATE public.e_users SET name=''an2'' WHERE id=1" >/dev/null

echo "== 5. Read-after-write"
$PSQL -c "TRUNCATE e_users" >/dev/null
waitnode "truncate lan tới node" "SELECT count(*) FROM e_users" 0
# cùng một session: INSERT (autocommit) rồi SELECT ngay, đếm phải đúng từng bước dù đồng bộ bất đồng bộ
SQL=""; for i in $(seq 1 60); do SQL="$SQL INSERT INTO e_users(id,name) VALUES ($i,'r$i'); SELECT count(*) FROM e_users;"; done
res=$(echo "$SQL" | $PSQL | grep -v '^INSERT' | tr '\n' ' ')
want=$(seq 1 60 | tr '\n' ' ')
expect "60 lần ghi-rồi-đọc thấy ngay" "$want" "$res"

echo "== 5b. Commit không thuộc publication (sequence) không làm read-after-write treo"
$PSQL -c "CREATE SEQUENCE IF NOT EXISTS e_seq" >/dev/null
t0=$(date +%s%N)
out=$(printf "SELECT nextval('e_seq');\nSELECT count(*) FROM e_users;\n" | $PSQL 2>&1 | tail -n 1)
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
[[ "$out" =~ ^[0-9]+$ ]] && ok "đọc ngay sau commit sequence: $out dòng trong ${ms}ms" || bad "đọc sau commit sequence" "số dòng" "$out"
[ "$ms" -lt 3000 ] && ok "không phải chờ hết timeout (${ms}ms < 3000ms)" || bad "độ trễ" "<3000ms" "${ms}ms"

echo "== 6. Rơi về Postgres khi node không hiểu truy vấn"
expect "hàm chỉ có ở Postgres" "1" "$($PSQL -c "SELECT count(*) FROM e_users WHERE pg_catalog.pg_get_userbyid(10) = 'postgres' AND id=1")"
expect "cast kiểu Postgres" "1" "$($PSQL -c "SELECT count(*) FROM e_users WHERE id = '1'::oid::int")"

echo "== 7. duck_query / duck_wait_lsn"
expect "duck_query trả jsonb" "1" "$($PSQL -c "SELECT (duck_query('n1','SELECT 1 AS x')->>'x')")"
expect "duck_wait_lsn đạt" "t" "$($PSQL -c "INSERT INTO e_users(id,name) VALUES (999,'w')" -c "SELECT duck_wait_lsn('n1', duck_last_commit_lsn(), 5000)" | tail -n 1)"
expect "duck_wait_lsn hết hạn với LSN xa" "f" "$($PSQL -c "SELECT duck_wait_lsn('n1', (pg_current_wal_lsn() + 1000000000), 300)")"

echo "== 8. Slot tiến lên cùng node"
a=$($PSQL -c "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_slot'")
$PSQL -c "INSERT INTO e_users(id,name) VALUES (1000,'s')" >/dev/null; sleep 3
b=$($PSQL -c "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_slot'")
[ "$b" -gt "$a" ] && ok "confirmed_flush_lsn tăng ($a -> $b)" || bad "slot tiến" "tăng" "$a -> $b"

echo "== 9. Redis ngừng rồi chạy lại: ghi vẫn chạy, relay/dispatcher nối lại, không mất event"
base=$(PGD "SELECT count(*) FROM e_users")
sudo -n systemctl stop redis-server
for i in $(seq 1 20); do $PSQL -c "INSERT INTO e_users(id,name) VALUES ($((2000+i)),'redis_down')" >/dev/null; done
expect "ghi vẫn thành công khi Redis chết" "$((base+20))" "$(PGD 'SELECT count(*) FROM e_users')"
sudo -n systemctl start redis-server
waitnode "node bắt kịp sau khi Redis quay lại" "SELECT count(*) FROM e_users" "$((base+20))"
sleep 3
c1=$($PSQL -c "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_slot'")
$PSQL -c "INSERT INTO e_users(id,name) VALUES (3000,'sau_redis')" >/dev/null; sleep 3
c2=$($PSQL -c "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_slot'")
[ "$c2" -gt "$c1" ] && ok "slot tiếp tục tiến sau sự cố Redis" || bad "slot tiến" "tăng" "$c1 -> $c2"

echo "== 10. Node chết quá hạn bị loại, quay lại thì bootstrap từ snapshot Postgres"
pkill -f "[d]uckdb -no-agent /tmp/duck_node1" ; sleep 1
for i in $(seq 1 10); do $PSQL -c "INSERT INTO e_users(id,name) VALUES ($((4000+i)),'node_chet')" >/dev/null; done
$PSQL -c "DELETE FROM e_users WHERE id = 2001" >/dev/null
for i in $(seq 1 40); do [ "$(redis-cli SISMEMBER duck:removed n1)" = 1 ] && break; sleep 1; done
expect "node bị đánh dấu removed" "1" "$(redis-cli SISMEMBER duck:removed n1)"
nohup /tmp/duck_e2e/node.sh /tmp/duck_node1.duckdb 9494 secret >/dev/null 2>&1 &
want=$(PGD "SELECT count(*) FROM e_users")
for i in $(seq 1 90); do [ "$(redis-cli SISMEMBER duck:removed n1)" = 0 ] && break; sleep 1; done
waitnode "node bootstrap lại, dữ liệu khớp Postgres" "SELECT count(*) FROM e_users" "$want"
expect "bản ghi đã xóa lúc node chết không còn" "0" "$(NODE "SELECT count(*) FROM e_users WHERE id=2001")"
expect "cờ removed được xóa" "0" "$(redis-cli SISMEMBER duck:removed n1)"
$PSQL -c "INSERT INTO e_users(id,name) VALUES (5000,'sau_bootstrap')" >/dev/null
waitnode "tiếp tục nhận event sau bootstrap" "SELECT name FROM e_users WHERE id=5000" "sau_bootstrap"

echo "== 11. duckctl: file cấu hình YAML, phạm vi replicate, start/stop, reload"
ROOT=$(cd "$(dirname "$0")/.." && pwd)
(cd "$ROOT" && zig build 2>&1 | tail -3)
CTL="$ROOT/zig-out/bin/duckctl"
CFG=/tmp/duck_e2e/duck_e2e.yaml
printf 'secret\n' > /tmp/duck_e2e/n1.token; sudo -n chgrp postgres /tmp/duck_e2e/n1.token; chmod 640 /tmp/duck_e2e/n1.token
write_cfg() { printf 'redis: { host: 127.0.0.1, port: 6379, db: 0 }\nnodes:\n  - { name: n1, uri: "quack:localhost:9494", token_file: /tmp/duck_e2e/n1.token }\nextension_dir: /opt/duckdb/extensions\nnode_timeout_s: 10\nreplicate:\n  database: postgres\n  schemas:\n%b\n' "$1" > $CFG; }
workers() { $PSQL -c "SELECT count(*) FROM duck_workers()"; }
waitfor() { for i in $(seq 1 ${4:-100}); do v=$(eval "$2"); [ "$v" = "$3" ] && { ok "$1"; return; }; sleep 0.2; done; bad "$1" "$3" "$v"; }

printf 'replicate:\n  database: postgres\n' > /tmp/duck_e2e/bad.yaml
$CTL -c /tmp/duck_e2e/bad.yaml check >/tmp/duck_e2e/bad.out 2>&1; rc=$?
expect "check từ chối cấu hình thiếu schemas (mã thoát 1)" "1" "$rc"
grep -q "schemas" /tmp/duck_e2e/bad.out && ok "thông báo lỗi nêu rõ khóa thiếu" || bad "thông báo lỗi" "chứa 'schemas'" "$(cat /tmp/duck_e2e/bad.out)"
write_cfg "    - name: public\n      tables: [khong_ton_tai_xyz]"
$CTL -c $CFG load >/tmp/duck_e2e/bad.out 2>&1; rc=$?
expect "load từ chối bảng không tồn tại (mã thoát 1)" "1" "$rc"
expect "file cấu hình hỏng không được áp" "" "$($PSQL -c "SHOW duck.config_file")"

$PSQL -c "SET client_min_messages=warning" -c "DROP SCHEMA IF EXISTS e_in CASCADE" -c "DROP SCHEMA IF EXISTS e_out CASCADE" -c "CREATE SCHEMA e_in" -c "CREATE TABLE e_in.t(id int primary key, v text)" -c "INSERT INTO e_in.t VALUES (1,'a')" >/dev/null
write_cfg "    - public\n    - e_in"
$CTL -c $CFG check >/dev/null && ok "check chấp nhận cấu hình hợp lệ" || bad "check" "mã 0" "lỗi"
$CTL -c $CFG load && ok "load" || bad "load" "mã 0" "lỗi"
expect "server dùng đúng file cấu hình" "$CFG" "$($PSQL -c "SHOW duck.config_file")"
waitfor "publication theo phạm vi YAML (comment duck-scope)" "$PSQL -c \"SELECT left(obj_description(oid,'pg_publication'),11) FROM pg_publication WHERE pubname='duck_pub'\"" "duck-scope:" 150
waitfor "relay + dispatcher chạy lại sau khi nạp" "workers" 2 150
expect "bảng trong phạm vi: public.e_users, e_in.t" "1" "$($PSQL -c "SELECT count(*) FROM duck_replicated_tables() WHERE schemaname='e_in' AND tablename='t'")"

# trong phạm vi: schema e_in (kể cả bảng tạo sau); ngoài phạm vi: schema e_out
$PSQL -c "CREATE SCHEMA e_out" -c "CREATE TABLE e_out.t(id int primary key)" -c "INSERT INTO e_out.t VALUES (1),(2)" \
      -c "CREATE TABLE e_in.t2(id int primary key)" -c "INSERT INTO e_in.t2 VALUES (1)" -c "INSERT INTO e_in.t VALUES (2,'b')" >/dev/null
waitnode "bảng tạo sau trong schema được replicate" "SELECT count(*) FROM e_in.t2" 1
waitnode "dữ liệu bảng trong phạm vi" "SELECT count(*) FROM e_in.t" 2
expect "bảng ngoài phạm vi không được tạo trên node" "0" "$(NODE "SELECT count(*) FROM duckdb_tables() WHERE schema_name='e_out'")"
expect "bảng ngoài phạm vi vẫn đọc được (từ Postgres)" "2" "$($PSQL -c "SELECT count(*) FROM e_out.t")"
NODEX "UPDATE e_in.t SET v=''TU_NODE'' WHERE id=1" >/dev/null
expect "bảng trong phạm vi được định tuyến tới node" "TU_NODE" "$($PSQL -c "SELECT v FROM e_in.t WHERE id=1")"
NODEX "UPDATE e_in.t SET v=''a'' WHERE id=1" >/dev/null

# thu hẹp phạm vi: đổi băm phạm vi, node dựng lại từ snapshot, bảng ngoài phạm vi ngừng nhận event
h0=$(redis-cli GET duck:scope)
write_cfg "    - public\n    - name: e_in\n      tables: [t]"
$CTL -c $CFG reload && ok "reload" || bad "reload" "mã 0" "lỗi"
waitfor "băm phạm vi trong Redis đổi" "[ \"\$(redis-cli GET duck:scope)\" != \"$h0\" ] && echo doi" doi 150
waitfor "node dựng lại xong (cờ removed xóa)" "redis-cli SISMEMBER duck:removed n1" 0 400
want=$(PGD "SELECT count(*) FROM e_users")
waitnode "dữ liệu khớp Postgres sau khi dựng lại" "SELECT count(*) FROM e_users" "$want"
expect "phạm vi mới chỉ còn e_in.t" "t" "$($PSQL -c "SELECT string_agg(tablename, ',') FROM duck_replicated_tables() WHERE schemaname='e_in'")"
$PSQL -c "INSERT INTO e_in.t2 VALUES (99)" -c "INSERT INTO e_in.t VALUES (3,'c')" >/dev/null
waitnode "bảng còn trong phạm vi vẫn nhận event" "SELECT count(*) FROM e_in.t" 3
expect "bảng đã ra khỏi phạm vi ngừng nhận event" "1" "$(NODE "SELECT count(*) FROM e_in.t2")"

# stop/start
$CTL -c $CFG status | grep -q "worker duck relay" && ok "status liệt kê worker và node" || bad "status" "có 'worker duck relay'" "thiếu"
$CTL -c $CFG status | grep -q "^node n1" || bad "status" "có dòng node n1" "thiếu"
$CTL -c $CFG stop && ok "stop" || bad "stop" "mã 0" "lỗi"
expect "không còn worker nào" "0" "$(workers)"
$PSQL -c "INSERT INTO e_users(id,name) VALUES (6000,'khi_dung')" >/dev/null; sleep 2
expect "đang dừng: node không nhận event" "0" "$(NODE "SELECT count(*) FROM e_users WHERE id=6000")"
expect "đang dừng: đọc đi thẳng Postgres (tắt định tuyến)" "khi_dung" "$($PSQL -c "SELECT name FROM e_users WHERE id=6000")"
$CTL -c $CFG start && ok "start" || bad "start" "mã 0" "lỗi"
expect "relay + dispatcher chạy lại" "2" "$(workers)"
waitnode "node bắt kịp event ghi lúc dừng" "SELECT name FROM e_users WHERE id=6000" "khi_dung"
$CTL -c $CFG restart >/dev/null && ok "restart" || bad "restart" "mã 0" "lỗi"
expect "restart: worker chạy lại" "2" "$(workers)"
$PSQL -c "INSERT INTO e_users(id,name) VALUES (6001,'sau_restart')" >/dev/null
waitnode "restart: vẫn đồng bộ" "SELECT name FROM e_users WHERE id=6001" "sau_restart"

# bí mật: token từ file, kiểm tra quyền, GUC không lộ cho user thường
secret_cfg() { printf 'redis: { host: 127.0.0.1, port: 6379, db: 0 }\nnodes:\n  - { name: n1, uri: "quack:localhost:9494", %s }\nextension_dir: /opt/duckdb/extensions\nnode_timeout_s: 10\nreplicate:\n  database: postgres\n  schemas: [public]\n' "$1" > $CFG; }
secret_cfg "token_file: /tmp/duck_e2e/n1.token"
$CTL -c $CFG reload >/dev/null && ok "reload với token_file" || bad "reload token_file" "mã 0" "lỗi"
$PSQL -c "INSERT INTO e_users(id,name) VALUES (7000,'token_file')" >/dev/null
waitnode "node nhận event khi token đọc từ file" "SELECT name FROM e_users WHERE id=7000" "token_file"
chmod 644 /tmp/duck_e2e/n1.token
$CTL -c $CFG check >/tmp/duck_e2e/bad.out 2>&1; rc=$?
expect "check từ chối file token cho người khác đọc (mã thoát 1)" "1" "$rc"
grep -q "cho người khác truy cập" /tmp/duck_e2e/bad.out && ok "thông báo nêu rõ lý do và cách sửa" || bad "thông báo quyền" "chứa 'cho người khác truy cập'" "$(cat /tmp/duck_e2e/bad.out)"
chmod 640 /tmp/duck_e2e/n1.token
secret_cfg "token: secret"; chmod 644 $CFG
$CTL -c $CFG check >/tmp/duck_e2e/bad.out 2>&1; rc=$?
expect "check từ chối token viết thẳng khi file cấu hình ai cũng đọc được" "1" "$rc"
chmod 640 $CFG; $CTL -c $CFG check >/dev/null && ok "mode 640 thì chấp nhận" || bad "mode 640" "mã 0" "lỗi"
secret_cfg "token_file: /tmp/duck_e2e/n1.token"; chmod 644 $CFG
$CTL -c $CFG reload >/dev/null
$PSQL -c "DROP ROLE IF EXISTS e_plain" -c "CREATE ROLE e_plain" >/dev/null
out=$($PSQL -c "SET ROLE e_plain" -c "SHOW duck.nodes" 2>&1 | tail -n 1)
echo "$out" | grep -qi "pg_read_all_settings" && ok "user thường không đọc được duck.nodes" || bad "GUC duck.nodes" "bị từ chối" "$out"
out=$($PSQL -c "SET ROLE e_plain" -c "SHOW duck.conninfo" 2>&1 | tail -n 1)
echo "$out" | grep -qi "pg_read_all_settings" && ok "user thường không đọc được duck.conninfo" || bad "GUC duck.conninfo" "bị từ chối" "$out"
$PSQL -c "DROP ROLE e_plain" >/dev/null

# trả về chế độ GUC
$PSQL -c "ALTER SYSTEM RESET duck.config_file" -c "ALTER SYSTEM RESET duck.config_generation" -c "SELECT pg_reload_conf()" >/dev/null
waitfor "về chế độ GUC" "$PSQL -c \"SHOW duck.config_file\"" "" 50
sleep 4
$PSQL -c "SET client_min_messages=warning" -c "DROP PUBLICATION duck_pub" -c "CREATE PUBLICATION duck_pub FOR ALL TABLES" -c "DROP SCHEMA e_in CASCADE" -c "DROP SCHEMA e_out CASCADE" >/dev/null
redis-cli DEL duck:scope >/dev/null
waitfor "worker chạy ở chế độ GUC" "workers" 2 100
$PSQL -c "INSERT INTO e_users(id,name) VALUES (6002,'cuoi')" >/dev/null
waitnode "đồng bộ lại ở chế độ GUC" "SELECT name FROM e_users WHERE id=6002" "cuoi"

echo; [ $fail = 0 ] && echo "TẤT CẢ ĐẠT" || echo "CÓ LỖI"; exit $fail
