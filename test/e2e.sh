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

echo; [ $fail = 0 ] && echo "TẤT CẢ ĐẠT" || echo "CÓ LỖI"; exit $fail
