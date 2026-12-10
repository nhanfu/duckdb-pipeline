#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
TIMEOUT_S=${TIMEOUT_S:-60}
DB_A=$DBNAME
DB_B=duck_other
PORT_A=${EPORT:-9602}
PORT_B=${EPORT_B:-9603}
qp() { python3 "$CLIENT" 127.0.0.1 "$1" "$TOKEN" "$2"; }

printf "db=%s tables=orders:appender only=on listen=127.0.0.1:%s\ndb=%s tables=items:appender only=off listen=127.0.0.1:%s\n" \
  "$DB_A" "$PORT_A" "$DB_B" "$PORT_B" > "$WORK/databases.conf"
cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'
max_worker_processes = 16"
cluster_start
PSQL postgres "CREATE DATABASE $DB_B" >/dev/null

PSQL $DB_A "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8, status text)" >/dev/null
PSQL $DB_A "CREATE PUBLICATION duck_duck_test_pub FOR TABLE orders" >/dev/null
PSQL $DB_A "INSERT INTO orders SELECT g, g * 1.0, 'new' FROM generate_series(1, 100) g" >/dev/null
PSQL $DB_B "CREATE TABLE items(id bigint PRIMARY KEY, name text)" >/dev/null
PSQL $DB_B "CREATE PUBLICATION duck_duck_other_pub FOR TABLE items" >/dev/null
PSQL $DB_B "INSERT INTO items SELECT g, 'i' || g FROM generate_series(1, 50) g" >/dev/null

OK_A=""
OK_B=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  OK_A=$(qp "$PORT_A" "SELECT count(*) FROM orders" 2>/dev/null | sed -n 2p || true)
  OK_B=$(qp "$PORT_B" "SELECT count(*) FROM items" 2>/dev/null | sed -n 2p || true)
  [ "$OK_A" = "100" ] && [ "$OK_B" = "50" ] && break
  sleep 1
done
[ "$OK_A" = "100" ] || cluster_fail "snapshot database A chưa đủ: $OK_A"
[ "$OK_B" = "50" ] || cluster_fail "snapshot database B chưa đủ: $OK_B"

ERR=$(qp "$PORT_A" "SELECT count(*) FROM items" 2>&1 | head -n 1 || true)
echo "$ERR" | grep -q "^E" || cluster_fail "file của database A có bảng của database B: $ERR"
ERR=$(qp "$PORT_B" "SELECT count(*) FROM orders" 2>&1 | head -n 1 || true)
echo "$ERR" | grep -q "^E" || cluster_fail "file của database B có bảng của database A: $ERR"

PG_A_BEFORE=$(PSQL $DB_A "SET duck.route_reads = off; SELECT count(*) FROM orders")
PSQL $DB_A "INSERT INTO orders VALUES (9000001, 1.5, 'api')" >/dev/null || cluster_fail "INSERT database A (only=on) bị lỗi"
PG_A_AFTER=$(PSQL $DB_A "SET duck.route_reads = off; SELECT count(*) FROM orders")
[ "$PG_A_AFTER" = "$PG_A_BEFORE" ] || cluster_fail "database A (only=on) vẫn ghi vào Postgres: $PG_A_BEFORE -> $PG_A_AFTER"
DK_A=$(qp "$PORT_A" "SELECT count(*) FROM orders" | sed -n 2p)
[ "$DK_A" = "101" ] || cluster_fail "DuckDB database A đếm $DK_A, mong đợi 101"

PSQL $DB_B "INSERT INTO items VALUES (9001, 'x')" >/dev/null || cluster_fail "INSERT database B (only=off) bị lỗi"
PG_B=$(PSQL $DB_B "SET duck.route_reads = off; SELECT count(*) FROM items")
[ "$PG_B" = "51" ] || cluster_fail "database B (only=off) không ghi được vào Postgres: $PG_B"
for ((t = 0; t < TIMEOUT_S; t++)); do
  DK_B=$(qp "$PORT_B" "SELECT count(*) FROM items" | sed -n 2p || true)
  [ "$DK_B" = "51" ] && break
  sleep 1
done
[ "$DK_B" = "51" ] || cluster_fail "DuckDB database B chưa replicate insert: $DK_B"

echo "PASS: nhiều database, mỗi database một file DuckDB và endpoint riêng, database only=on ghi qua DuckDB, database only=off ghi qua Postgres và replicate sang DuckDB"
