#!/usr/bin/env bash
# Kiểm tra cách ly: một node (n3) bootstrap lại trong lúc n1, n2 vẫn nhận dữ liệu mới.
# Không đổi phạm vi replicate trong lúc chạy (không DROP/CREATE bảng), nên chỉ n3 dựng lại.
# Yêu cầu: test/e2e.sh -n 3 đã chạy xong (relay và 3 duck-node đang chạy, cấu hình ở /tmp/duck_e2e).
# Dùng: test/isolation.sh [số_dòng=3000000] [cổng_node_đầu=9494]
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ROWS=${1:-3000000}
BASE=${2:-9494}
DNODE=$ROOT/zig-out/bin/duck-node
PSQL="sudo -n -u postgres psql -d postgres -Atq"
PASS=0; FAIL=0
expect() { if [ "$2" = "$3" ]; then echo "  ok   $1"; PASS=$((PASS+1)); else echo "  FAIL $1: mong '$2', được '$3'"; FAIL=$((FAIL+1)); fi; }
NODE() { local i=$1 sql=${2//\'\'/\'}; "$DNODE" query "$((BASE + i - 1))" "tok$i" "$sql" 2>/dev/null | tail -n 1; }
# Đọc Postgres trực tiếp, không để định tuyến đọc chuyển sang node.
PGQ() { $PSQL -c "SET duck.route_reads=off" -c "$1" | tail -n 1; }
REMOVED() { PGQ "SELECT coalesce((SELECT removed::int FROM duck_ctl.node_flag WHERE name='n$1'), 0)"; }
MARK_BASE=800000

echo "== 0. Kiểm tra môi trường"
for i in 1 2 3; do
  if [ -z "$(NODE $i 'SELECT 1')" ]; then echo "node n$i không trả lời: chạy test/e2e.sh -n 3 trước"; exit 2; fi
done

echo "== 1. Bảng iso_big $ROWS dòng (tạo một lần, không đổi phạm vi về sau) và chờ cả 3 node bắt kịp"
if [ "$(PGQ "SELECT count(*) FROM iso_big" 2>/dev/null)" != "$ROWS" ]; then
  $PSQL -c "DROP TABLE IF EXISTS iso_big" -c "CREATE TABLE iso_big(id bigint PRIMARY KEY, v text)" \
    -c "INSERT INTO iso_big SELECT g, 'row-' || g FROM generate_series(1, $ROWS) g" >/dev/null
fi
PGCNT=$(PGQ "SELECT count(*) FROM e_users")
for t in $(seq 1 1800); do
  ok=1
  for i in 1 2 3; do
    [ "$(NODE $i 'SELECT count(*) FROM iso_big')" = "$ROWS" ] || ok=0
    [ "$(NODE $i 'SELECT count(*) FROM e_users')" = "$PGCNT" ] || ok=0
  done
  [ "$ok" = 1 ] && break
  sleep 1
done
for i in 1 2 3; do
  expect "n$i có đủ $ROWS dòng và bắt kịp e_users trước khi thử" "$ROWS" "$(NODE $i 'SELECT count(*) FROM iso_big')"
done

echo "== 2. Làm n3 thiếu dữ liệu, đánh dấu n3 bootstrap lại; n1, n2 vẫn nhận marker mỗi giây"
NODE 3 "DELETE FROM iso_big WHERE id > 10" >/dev/null
expect "n3 đã thiếu dữ liệu trước khi bootstrap" "10" "$(NODE 3 'SELECT count(*) FROM iso_big')"
$PSQL -c "DELETE FROM e_users WHERE id > $MARK_BASE" >/dev/null
for t in $(seq 1 60); do [ "$(PGQ "SELECT count(*) FROM e_users WHERE id > $MARK_BASE")" = 0 ] && break; sleep 1; done
$PSQL -c "INSERT INTO duck_ctl.node_flag(name, removed) VALUES ('n3', true) ON CONFLICT (name) DO UPDATE SET removed = true" >/dev/null
sent=0
lag_max=0
removed_12=0
boot_done=0
saw_partial=0
start=$(date +%s)
for t in $(seq 1 400); do
  sent=$((sent + 1))
  $PSQL -c "INSERT INTO e_users(id, name) VALUES ($((MARK_BASE + sent)), 'iso')" >/dev/null
  sleep 1
  for i in 1 2; do
    seen=$(NODE $i "SELECT coalesce(max(id) - $MARK_BASE, 0) FROM e_users WHERE id > $MARK_BASE")
    lag=$((sent - ${seen:-0}))
    [ "$lag" -gt "$lag_max" ] && lag_max=$lag
  done
  [ "$(REMOVED 1)$(REMOVED 2)" != "00" ] && removed_12=1
  n3=$(NODE 3 'SELECT count(*) FROM iso_big' || true)
  [ "$n3" != "$ROWS" ] && saw_partial=1
  if [ "$boot_done" = 0 ] && [ "$saw_partial" = 1 ] && [ "$n3" = "$ROWS" ]; then
    boot_done=$(( $(date +%s) - start )); echo "  n3 đủ $ROWS dòng sau ${boot_done}s"
  fi
  if [ "$boot_done" != 0 ] && [ "$sent" -ge 5 ] && [ "$(NODE 3 "SELECT count(*) FROM e_users WHERE id > $MARK_BASE")" = "$sent" ]; then break; fi
done
expect "n1, n2 không bị đánh dấu removed trong lúc n3 bootstrap" "0" "$removed_12"
expect "n3 bootstrap lại và đủ $ROWS dòng" "1" "$([ "$boot_done" != 0 ] && echo 1 || echo 0)"
expect "độ trễ tối đa của marker trên n1, n2 không quá 5 marker" "1" "$([ "$lag_max" -le 5 ] && echo 1 || echo 0)"

echo "== 3. Cả 3 node khớp nhau sau khi n3 xong"
PGMARK=$(PGQ "SELECT count(*) FROM e_users WHERE id > $MARK_BASE")
for i in 1 2 3; do
  expect "n$i có đủ $PGMARK marker" "$PGMARK" "$(NODE $i "SELECT count(*) FROM e_users WHERE id > $MARK_BASE")"
done

echo
echo "KẾT QUẢ: $PASS đạt, $FAIL lỗi"
[ "$FAIL" = 0 ]
