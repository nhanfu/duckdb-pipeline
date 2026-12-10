# Helper dùng chung: dựng một cluster Postgres riêng có nạp extension duck.
# Dùng: source test/lib/cluster.sh; cluster_init "<dòng cấu hình thêm>"; cluster_start
# Biến đầu vào (tùy chọn): PG_BIN, PGPORT, EPORT, DBNAME, EXTRA_CONF (file)
ROOT=${ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}
LIB=$ROOT/zig-out/lib/libduck.so
CLIENT=$ROOT/test/lib/sqlclient.py
PG_BIN=${PG_BIN:-/usr/lib/postgresql/18/bin}
PGPORT=${PGPORT:-5439}
EPORT=${EPORT:-9602}
DBNAME=${DBNAME:-duck_test}
TOKEN=ext-secret-token
WORK=$(mktemp -d)
D=$WORK/pgdata
SOCK=$WORK/sock
EXTLIB=$WORK/extlib
TOKFILE=$WORK/token
DBFILE=$WORK/replica.duckdb
PG_LOG=$WORK/pg.log

cluster_fail() { echo "FAIL: $*"; echo "log: $WORK"; CLUSTER_FAILED=1; cluster_stop; exit 1; }
cluster_stop() { "$PG_BIN/pg_ctl" -D "$D" -m fast stop >/dev/null 2>&1 || true; }
PSQL() { psql -h "$SOCK" -p "$PGPORT" -U "$(id -un)" -d "$1" -Atq -v ON_ERROR_STOP=1 -c "$2"; }
q() { python3 "$CLIENT" 127.0.0.1 "$EPORT" "$TOKEN" "$1"; }

cluster_init() {
  [ -f "$LIB" ] || cluster_fail "thiếu $LIB, chạy zig build ext trước"
  mkdir -p "$SOCK" "$EXTLIB"
  ln -s "$LIB" "$EXTLIB/duck.so"
  printf '%s\n' "$TOKEN" > "$TOKFILE"
  "$PG_BIN/initdb" -D "$D" -U "$(id -un)" -E UTF8 --auth=trust >"$WORK/initdb.log" 2>&1 || cluster_fail "initdb: $(tail -5 "$WORK/initdb.log")"
  cat >> "$D/postgresql.conf" <<CONF
port = $PGPORT
listen_addresses = ''
unix_socket_directories = '$SOCK'
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
shared_preload_libraries = 'duck'
dynamic_library_path = '$EXTLIB:\$libdir'
duck.conninfo = 'host=$SOCK port=$PGPORT dbname=$DBNAME'
duck.slot = 'duck_ext_slot'
duck.publication = 'duck_ext_pub'
duck.database_file = '$DBFILE'
duck.sql_listen = '127.0.0.1:$EPORT'
duck.token_file = '$TOKFILE'
duck.group_rows = 50000
duck.route_reads = off
CONF
  [ -n "${1:-}" ] && printf '%s\n' "$1" >> "$D/postgresql.conf"
  return 0
}

cluster_start() {
  "$PG_BIN/pg_ctl" -D "$D" -l "$PG_LOG" -w start >/dev/null || cluster_fail "không khởi động được Postgres: $(tail -5 "$PG_LOG")"
  PSQL postgres "CREATE DATABASE $DBNAME" >/dev/null
}

cluster_restart() { "$PG_BIN/pg_ctl" -D "$D" -l "$PG_LOG" -w start >/dev/null || cluster_fail "không khởi động lại được Postgres: $(tail -5 "$PG_LOG")"; }

cluster_cleanup() { cluster_stop; [ -n "${CLUSTER_FAILED:-}" ] || [ -n "${KEEP_WORK:-}" ] || rm -rf "$WORK"; }
