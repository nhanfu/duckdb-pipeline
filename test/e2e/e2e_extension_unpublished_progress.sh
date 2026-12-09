#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
BASE=${BASE:-100}
NOISE=${NOISE:-3000}
TIMEOUT_S=${TIMEOUT_S:-60}

cluster_init "duck.tables = 'readings:appender'"
cluster_start
PSQL $DBNAME "CREATE TABLE readings(id int4 PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "CREATE TABLE noise(id int4 PRIMARY KEY, v text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings" >/dev/null
PSQL $DBNAME "INSERT INTO readings SELECT g, 'base' FROM generate_series(1, $BASE) g" >/dev/null

COUNT=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  COUNT=$(q "SELECT count(*) FROM readings" 2>/dev/null | sed -n 2p || true)
  [ "$COUNT" = "$BASE" ] && break
  sleep 1
done
[ "$COUNT" = "$BASE" ] || cluster_fail "snapshot chưa đủ: $COUNT"

PSQL $DBNAME "INSERT INTO noise SELECT g, repeat('x', 200) FROM generate_series(1, $NOISE) g" >/dev/null

ADVANCED=""
for ((t = 0; t < TIMEOUT_S; t++)); do
  ADVANCED=$(PSQL $DBNAME "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) FROM pg_replication_slots WHERE slot_name = 'duck_ext_slot'" 2>/dev/null || true)
  [ "$ADVANCED" = "t" ] && break
  sleep 1
done
[ "$ADVANCED" = "t" ] || cluster_fail "vị trí xác nhận không đuổi kịp WAL sau khi ghi bảng không publish: $(PSQL $DBNAME "SELECT confirmed_flush_lsn, pg_current_wal_lsn() FROM pg_replication_slots" 2>/dev/null)"

cluster_stop
echo "PASS: WAL của bảng không publish vẫn được xác nhận, slot đuổi kịp WAL hiện tại"
