#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
N=${N:-200000}
P1=${P1:-9623}
DB1=${DBNAME}

printf '%s\n' \
  "db=$DB1 tables=readings:appender only=on listen=127.0.0.1:$P1" \
  "partition db=$DB1 name=tests1 key=test_id file=tests/test_{key}.duckdb max-open-files=2 writer=appender" \
  "table db=$DB1 name=readings write=partition:tests1>appender read=partition:tests1" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
sleep 3

CSV=$WORK/src.csv
awk -v n="$N" 'BEGIN {
  for (i = 1; i <= n; i++)
    printf "%d,1,%.1f,2026-12-07 00:00:00+00,%s\n", i, i * 0.5, (i % 7 == 0 ? "" : "n" i)
}' > "$CSV"

NATIVE=$WORK/native.duckdb
SUMMARY="SELECT count(*), sum(id), CAST(sum(value) * 2 AS BIGINT), count(note), count(ts) FROM readings"
duckdb -no-agent "$NATIVE" -c "CREATE TABLE readings(id BIGINT PRIMARY KEY, test_id INTEGER NOT NULL, value DOUBLE, ts TIMESTAMPTZ, note VARCHAR); COPY readings FROM '$CSV' (FORMAT CSV)" >/dev/null 2>&1 || cluster_fail "DuckDB COPY gốc lỗi"
WANT=$(duckdb -no-agent -csv -noheader "$NATIVE" "$SUMMARY" 2>/dev/null | tail -n 1)

PSQL $DBNAME "CREATE TABLE readings(id bigint PRIMARY KEY, test_id int4 NOT NULL, value float8, ts timestamptz, note text)" >/dev/null
PSQL $DBNAME "CREATE PUBLICATION duck_ext_pub FOR TABLE readings" >/dev/null
qp() { python3 "$CLIENT" 127.0.0.1 "$P1" "$TOKEN" "$1"; }
row() { qp "$1" | sed -n 2p | tr -s ' \t' ' ' | sed 's/ *$//'; }
lsn=""
for ((t = 0; t < 60; t++)); do
  lsn=$(row "SELECT lsn FROM _meta" 2>/dev/null || true)
  [ -n "$lsn" ] && [ "$lsn" != "0" ] && break
  sleep 1
done
[ -n "$lsn" ] && [ "$lsn" != "0" ] || cluster_fail "replicator chưa snapshot xong: $(tail -n 5 "$PG_LOG")"

PSQL postgres "ALTER SYSTEM SET duck.duckdb_only = on" >/dev/null
PSQL postgres "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(PSQL $DBNAME "SHOW duck.duckdb_only")" = "on" ] || cluster_fail "không bật được duck.duckdb_only"

TAG=$(psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d $DB1 -At -v ON_ERROR_STOP=1 -c "\\copy readings (id, test_id, value, ts, note) FROM '$CSV' WITH (FORMAT csv)" 2>&1) || cluster_fail "COPY CSV vào partition lỗi: $TAG"
[ "$TAG" = "COPY $N" ] || cluster_fail "tag sai: '$TAG', mong đợi 'COPY $N'"

GOT=$(PSQL $DBNAME "SET duck.route_reads = on; $SUMMARY WHERE test_id = 1" | tail -n 1 | tr '|' ',')
WANT=$(echo "$WANT" | tr '|' ',')
[ "$GOT" = "$WANT" ] || cluster_fail "partition khác DuckDB gốc: partition [$GOT], gốc [$WANT]"

echo "PASS: COPY CSV vào 1 file partition cho cùng kết quả với COPY gốc của DuckDB trên $N dòng (count, sum, NULL, timestamp)"
