#!/bin/bash
set -euo pipefail
source "$(dirname "$0")/../lib/cluster.sh"
trap cluster_cleanup EXIT
PORT=${EPORT:-9604}

printf '%s\n' \
  "db=$DBNAME tables=iv_basic_table:appender,aux_basic_table:appender,version_table:appender only=on listen=127.0.0.1:$PORT" \
  "partition db=$DBNAME name=tests key=test_id file=tests/test_{key}.duckdb" \
  "partition db=$DBNAME name=bad key=test_id file=no_placeholder.duckdb" \
  "partition db=$DBNAME name=zero key=test_id file=zero/{key}.duckdb max-open-files=0" \
  "partition db=$DBNAME name=capped key=test_id file=capped/{key}.duckdb max-open-files=8" \
  "partition db=$DBNAME name=wbad key=test_id file=wbad/{key}.duckdb writer=bulk" \
  "partition db=$DBNAME name=wins key=test_id file=wins/{key}.duckdb writer=insert" \
  "table db=$DBNAME name=iv_basic_table write=partition:tests>appender read=partition:tests" \
  "table db=$DBNAME name=aux_basic_table write=partition:tests>appender read=partition:tests" \
  "table db=$DBNAME name=version_table write=appender" \
  "table db=$DBNAME name=nope write=appender" \
  "table db=$DBNAME name=version_table write=appender" \
  "table db=$DBNAME name=aux_basic_table write=partition:tests>appender read=default" \
  > "$WORK/databases.conf"

cluster_init "duck.databases_file = '$WORK/databases.conf'
duck.data_dir = '$WORK'"
cluster_start
sleep 3

grep -q "duck: 3 partition, 3 cấu hình bảng" "$PG_LOG" || cluster_fail "không thấy dòng tổng kết partition trong log"
[ "$(grep -c "dòng 3 của duck.databases_file (partition) không hợp lệ" "$PG_LOG")" = "1" ] || cluster_fail "partition thiếu {key} phải bị từ chối"
[ "$(grep -c "dòng 4 của duck.databases_file (partition) không hợp lệ" "$PG_LOG")" = "1" ] || cluster_fail "max-open-files=0 phải bị từ chối"
[ "$(grep -c "dòng 6 của duck.databases_file (partition) không hợp lệ" "$PG_LOG")" = "1" ] || cluster_fail "writer=bulk phải bị từ chối"
[ "$(grep -c "dòng 7 của duck.databases_file" "$PG_LOG")" = "0" ] || cluster_fail "writer=insert phải được chấp nhận"
[ "$(grep -c "bảng nope của db" "$PG_LOG")" = "1" ] || cluster_fail "bảng không có trong tables= phải bị từ chối"
[ "$(grep -c "bảng version_table của db" "$PG_LOG")" = "1" ] || cluster_fail "bảng khai báo trùng phải bị từ chối"
[ "$(grep -c "bảng aux_basic_table của db" "$PG_LOG")" = "1" ] || cluster_fail "read lệch write phải bị từ chối"
echo "PASS: cấu hình partition/table được parse, dòng sai bị bỏ qua có cảnh báo"
