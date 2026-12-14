//! Row locks on compat tables (P6 of the plan): SELECT ... FOR UPDATE / NO KEY UPDATE / SHARE /
//! KEY SHARE, NOWAIT, SKIP LOCKED, waiting, lock_timeout, deadlocks, and the locks that UPDATE
//! and DELETE take. Under REPEATABLE READ (what Odoo uses), a row that another transaction
//! changed and committed after the snapshot gives "could not serialize access" (40001).
//!
//! Two or three psql sessions run side by side from a shell script; the same script runs in a
//! managed database and in a plain one, and must print the same things in both.
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");

const managed = "odoo_like";
const plain = "plain_pg";

/// The script takes the database name. `open X` starts session X (a psql reading a fifo),
/// `send X sql` gives it a statement and waits until it ran, `start X sql` gives it a statement
/// that will wait for a lock and waits until it waits, `show X` prints what it printed.
pub const script_head =
    \\#!/bin/bash
    \\set -u
    \\DB=$1
    \\DIR=$(mktemp -d)
    \\Q() { "$PSQL" -X -A -t -q -h "$SOCK" -p "$PORT" -U "$PGU" -d "$DB" "$@"; }
    \\open() { mkfifo "$DIR/$1.in"; Q -v VERBOSITY=terse < "$DIR/$1.in" >> "$DIR/$1.out" 2>&1 & eval "exec {fd_$1}>$DIR/$1.in"; n=0; }
    \\marker=0
    \\put() { local fd; eval "fd=\$fd_$1"; printf '%s\n' "$2" >&$fd; }
    \\sync() { marker=$((marker+1)); put "$1" "\echo @@$marker"; for i in $(seq 1 400); do grep -q "^@@$marker\$" "$DIR/$1.out" && return; sleep 0.025; done; echo "session $1 did not finish: $2"; }
    \\send() { put "$1" "$2"; sync "$1" "$2"; }
    \\waiting() { for i in $(seq 1 400); do w=$(Q -c "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"); [ "$w" -ge "$1" ] && return; sleep 0.025; done; echo "no session waits for a lock"; }
    \\start() { put "$1" "$2"; waiting "${3:-1}"; }
    \\finish() { sync "$1" "finish"; }
    \\show() { echo "--- $1"; grep -v '^@@' "$DIR/$1.out" | sed -E 's/^psql:<stdin>:[0-9]+: //'; : > "$DIR/$1.out"; }
    \\close() { local fd; eval "fd=\$fd_$1"; eval "exec $fd>&-"; }
    \\
;

const script_body =
    \\Q -c "DROP TABLE IF EXISTS ch; DROP TABLE IF EXISTS t; CREATE TABLE t(id int PRIMARY KEY, v int, k int UNIQUE)"
    \\Q -c "DROP TABLE IF EXISTS nopk; CREATE TABLE nopk(a int, b text)"
    \\Q -c "INSERT INTO t VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3), (4, 40, 4)"
    \\Q -c "INSERT INTO nopk VALUES (1, 'x'), (2, 'y')"
    \\open A; open B; open C
    \\
    \\echo "== NOWAIT and SKIP LOCKED"
    \\send A "BEGIN; SELECT id FROM t WHERE id = 1 FOR UPDATE;"
    \\send B "SELECT id FROM t WHERE id = 1 FOR UPDATE NOWAIT;"
    \\send B "SELECT id FROM t WHERE id IN (1, 2) FOR SHARE NOWAIT;"
    \\send B "SELECT id FROM t ORDER BY id FOR UPDATE SKIP LOCKED;"
    \\send B "SELECT id FROM t ORDER BY id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;"
    \\send B "SELECT id FROM t WHERE id = 1 FOR KEY SHARE NOWAIT;"
    \\send A "COMMIT;"
    \\show A; show B
    \\
    \\echo "== modes: KEY SHARE and NO KEY UPDATE do not conflict, SHARE and NO KEY UPDATE do"
    \\send A "BEGIN; SELECT id FROM t WHERE id = 2 FOR NO KEY UPDATE;"
    \\send B "SELECT id FROM t WHERE id = 2 FOR KEY SHARE NOWAIT;"
    \\send B "SELECT id FROM t WHERE id = 2 FOR SHARE NOWAIT;"
    \\send A "COMMIT; BEGIN; SELECT id FROM t WHERE id = 2 FOR SHARE;"
    \\send B "SELECT id FROM t WHERE id = 2 FOR SHARE NOWAIT;"
    \\send B "SELECT id FROM t WHERE id = 2 FOR UPDATE NOWAIT;"
    \\send A "COMMIT;"
    \\show A; show B
    \\
    \\echo "== UPDATE and DELETE lock their rows"
    \\send A "BEGIN; UPDATE t SET v = v + 1 WHERE id = 3;"
    \\send B "SELECT id FROM t WHERE id = 3 FOR UPDATE NOWAIT;"
    \\send B "SELECT id FROM t WHERE id = 3 FOR KEY SHARE NOWAIT;"
    \\send A "UPDATE t SET k = 33 WHERE id = 3;"
    \\send B "SELECT id FROM t WHERE id = 3 FOR SHARE NOWAIT;"
    \\send A "ROLLBACK; BEGIN; DELETE FROM t WHERE id = 4;"
    \\send B "SELECT id FROM t WHERE id = 4 FOR KEY SHARE NOWAIT;"
    \\send A "ROLLBACK;"
    \\send B "SELECT id, v, k FROM t ORDER BY id;"
    \\show A; show B
    \\
    \\echo "== waiting for a lock, then going on"
    \\send A "BEGIN; SELECT id FROM t WHERE id = 1 FOR UPDATE;"
    \\start B "SELECT id, v FROM t WHERE id = 1 FOR UPDATE;"
    \\send A "COMMIT;"
    \\finish B
    \\send A "BEGIN; UPDATE t SET v = 11 WHERE id = 1;"
    \\start B "UPDATE t SET v = v + 100 WHERE id = 1 RETURNING v;"
    \\send A "ROLLBACK;"
    \\finish B
    \\show A; show B
    \\
    \\echo "== REPEATABLE READ: a row changed by a transaction that committed after the snapshot"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "BEGIN; UPDATE t SET v = 12 WHERE id = 1;"
    \\start B "SELECT id, v FROM t WHERE id = 1 FOR UPDATE;"
    \\send A "COMMIT;"
    \\finish B
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "BEGIN; UPDATE t SET v = 13 WHERE id = 1;"
    \\start B "UPDATE t SET v = 0 WHERE id = 1;"
    \\send A "COMMIT;"
    \\finish B
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "DELETE FROM t WHERE id = 4;"
    \\send B "DELETE FROM t WHERE id = 4;"
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "UPDATE t SET v = 14 WHERE id = 1;"
    \\send B "UPDATE t SET v = 0 WHERE id = 1;"
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "BEGIN; SELECT id FROM t WHERE id = 2 FOR UPDATE;"
    \\start B "SELECT id, v FROM t WHERE id = 2 FOR UPDATE;"
    \\send A "COMMIT;"
    \\finish B
    \\send B "UPDATE t SET v = 21 WHERE id = 2 RETURNING v; COMMIT;"
    \\send B "SELECT id, v, k FROM t ORDER BY id;"
    \\show A; show B
    \\
    \\echo "== REPEATABLE READ: KEY SHARE (and the foreign key checks that take it) fails only when a key changed"
    \\Q -c "CREATE TABLE ch(id int, t_id int REFERENCES t)"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "UPDATE t SET v = 16 WHERE id = 1;"
    \\send B "SELECT id, v FROM t WHERE id = 1 FOR KEY SHARE;"
    \\send B "INSERT INTO ch VALUES (1, 1);"
    \\send B "SELECT id, v FROM t WHERE id = 1 FOR SHARE;"
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "UPDATE t SET v = 17 WHERE id = 1;"
    \\send B "SELECT id FROM t WHERE id = 1 FOR NO KEY UPDATE;"
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "UPDATE t SET k = 101 WHERE id = 1;"
    \\send B "SELECT id FROM t WHERE id = 1 FOR KEY SHARE;"
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "UPDATE t SET k = 1 WHERE id = 1;"
    \\send B "INSERT INTO ch VALUES (2, 1);"
    \\send B "ROLLBACK;"
    \\send B "SELECT id, t_id FROM ch ORDER BY id;"
    \\Q -c "DROP TABLE ch"
    \\show A; show B
    \\
    \\echo "== own changes are not someone else's"
    \\send A "BEGIN ISOLATION LEVEL REPEATABLE READ; UPDATE t SET v = 15 WHERE id = 1; SELECT id, v FROM t WHERE id = 1 FOR UPDATE;"
    \\send A "INSERT INTO t VALUES (5, 50, 5); SELECT id, v FROM t WHERE id = 5 FOR UPDATE; UPDATE t SET v = 51 WHERE id = 5;"
    \\send A "DELETE FROM t WHERE id = 5; COMMIT;"
    \\send A "SELECT id, v FROM t ORDER BY id;"
    \\show A
    \\
    \\echo "== a table without a primary key"
    \\send A "BEGIN; SELECT a FROM nopk WHERE a = 1 FOR UPDATE;"
    \\send B "SELECT a FROM nopk ORDER BY a FOR UPDATE SKIP LOCKED;"
    \\send B "UPDATE nopk SET b = 'z' WHERE a = 2;"
    \\send A "COMMIT;"
    \\show A; show B
    \\
    \\echo "== lock_timeout and deadlocks"
    \\send A "BEGIN; SELECT id FROM t WHERE id = 1 FOR UPDATE;"
    \\send B "SET lock_timeout = '200ms'; SELECT id FROM t WHERE id = 1 FOR UPDATE; RESET lock_timeout;"
    \\send A "SET deadlock_timeout = '10s'; COMMIT;"
    \\send B "SET deadlock_timeout = '100ms';"
    \\send A "BEGIN; SELECT id FROM t WHERE id = 1 FOR UPDATE;"
    \\send B "BEGIN; SELECT id FROM t WHERE id = 2 FOR UPDATE;"
    \\start A "SELECT id FROM t WHERE id = 2 FOR UPDATE;"
    \\send B "SELECT id FROM t WHERE id = 1 FOR UPDATE;"
    \\finish A
    \\send A "COMMIT;"
    \\send B "ROLLBACK;"
    \\show A; show B | grep -v -E '^(DETAIL|HINT|CONTEXT|Process )'
    \\
    \\echo "== three waiters on one row (REPEATABLE READ)"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send C "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;"
    \\send A "BEGIN; UPDATE t SET v = v + 1 WHERE id = 3;"
    \\start B "UPDATE t SET v = v + 1 WHERE id = 3;" 1
    \\start C "UPDATE t SET v = v + 1 WHERE id = 3;" 2
    \\send A "COMMIT;"
    \\finish B
    \\send B "ROLLBACK;"
    \\finish C
    \\send C "ROLLBACK;"
    \\send A "SELECT v FROM t WHERE id = 3;"
    \\show A; show B; show C
    \\
    \\echo "== what a transaction sees of other commits: each statement under READ COMMITTED, the first snapshot under REPEATABLE READ"
    \\send B "BEGIN; SELECT v FROM t WHERE id = 2;"
    \\send A "UPDATE t SET v = 22 WHERE id = 2;"
    \\send B "SELECT v FROM t WHERE id = 2; COMMIT;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT v FROM t WHERE id = 2;"
    \\send A "UPDATE t SET v = 23 WHERE id = 2;"
    \\send B "SELECT v FROM t WHERE id = 2; COMMIT;"
    \\send B "SELECT v FROM t WHERE id = 2;"
    \\send B "BEGIN; SELECT v FROM t WHERE id = 2; UPDATE t SET v = 24 WHERE id = 1;"
    \\send A "UPDATE t SET v = 25 WHERE id = 3;"
    \\send B "SELECT v FROM t WHERE id = 1; COMMIT;"
    \\show A; show B
    \\
    \\echo "== a lock taken in a savepoint that rolls back is let go"
    \\send A "BEGIN; SAVEPOINT s; SELECT id FROM t WHERE id = 1 FOR UPDATE; ROLLBACK TO s;"
    \\send B "SELECT id FROM t WHERE id = 1 FOR UPDATE NOWAIT;"
    \\send A "UPDATE t SET v = v WHERE id = 2; SAVEPOINT s2; UPDATE t SET v = v WHERE id = 3; ROLLBACK TO s2;"
    \\send B "SELECT id FROM t WHERE id IN (2, 3) ORDER BY id FOR UPDATE SKIP LOCKED;"
    \\send A "COMMIT;"
    \\show A; show B
    \\close A; close B; close C
    \\wait
    \\rm -rf "$DIR"
    \\
;

test "row locks on compat tables: FOR UPDATE, NOWAIT, SKIP LOCKED, waits, REPEATABLE READ conflicts" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_lock");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, managed));
    try c.start();
    for ([_][]const u8{ managed, plain }) |name|
        _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'", .{name}));

    const vars = try std.fmt.allocPrint(a, "PSQL='{s}/psql'\nSOCK='{s}'\nPORT={d}\nPGU='{s}'\n", .{ c.pg_bin, c.sock, c.pg_port, c.user });
    const file = try c.writeWork("locks.sh", try std.mem.concat(a, u8, &.{ script_head, vars, script_body }));
    const want = try c.runOut(&.{ "bash", file, plain });
    const got = try c.runOut(&.{ "bash", file, managed });
    try cl.expect(std.mem.eql(u8, want, got), "lock script output differs\n--- Postgres\n{s}\n--- compat\n{s}", .{ want, got });

    // The rows stayed in DuckDB.
    const size = try c.psql(managed, "SELECT sum(pg_relation_size(oid)) FROM pg_class WHERE relname IN ('t', 'nopk')");
    try cl.expect(std.mem.eql(u8, size, "0"), "compat tables have rows in Postgres: {s}", .{size});
    failed = false;
}

/// A transaction that locks many rows of one table locks the whole table instead
/// (duckpg.row_locks_per_table), so the shared lock table does not fill up. Postgres has no
/// such thing, so this runs in the managed database only.
const escalation_body =
    \\Q -c "DROP TABLE IF EXISTS t; CREATE TABLE t(id int PRIMARY KEY, v int)"
    \\Q -c "INSERT INTO t SELECT g, g FROM generate_series(1, 8) g"
    \\open A; open B; open C
    \\tuple_locks() { Q -c "SELECT count(*) FROM pg_locks WHERE locktype = 'tuple' AND relation = 't'::regclass AND page < 4 AND tuple = 0 AND mode = 'ShareLock'"; }
    \\echo "== past the limit, the whole table"
    \\send A "SET duckpg.row_locks_per_table = 3; BEGIN; SELECT id FROM t WHERE id <= 3 FOR UPDATE;"
    \\echo "whole-table locks: $(tuple_locks)"
    \\send B "SELECT id FROM t WHERE id = 7 FOR KEY SHARE NOWAIT;"
    \\send B "SELECT id FROM t ORDER BY id FOR UPDATE SKIP LOCKED;"
    \\send A "SELECT id FROM t WHERE id = 8 FOR UPDATE; UPDATE t SET v = 0 WHERE id = 8; COMMIT;"
    \\send B "SELECT id FROM t WHERE id = 7 FOR UPDATE NOWAIT;"
    \\show A; show B
    \\echo "== not while another transaction holds a row lock that conflicts"
    \\send C "BEGIN; SELECT id FROM t WHERE id = 8 FOR KEY SHARE;"
    \\send A "BEGIN; SELECT id FROM t WHERE id <= 4 FOR UPDATE;"
    \\echo "whole-table locks: $(tuple_locks)"
    \\send B "SELECT id FROM t WHERE id = 6 FOR UPDATE NOWAIT;"
    \\send C "COMMIT;"
    \\send A "SELECT id FROM t WHERE id IN (5, 6) FOR UPDATE;"
    \\echo "whole-table locks: $(tuple_locks)"
    \\send B "SELECT id FROM t WHERE id = 7 FOR UPDATE NOWAIT;"
    \\send A "ROLLBACK;"
    \\show A; show B; show C
    \\close A; close B; close C
    \\wait
    \\rm -rf "$DIR"
    \\
;

const escalation_want =
    \\== past the limit, the whole table
    \\whole-table locks: 4
    \\--- A
    \\1
    \\2
    \\3
    \\8
    \\--- B
    \\ERROR:  could not obtain lock on row in relation "t"
    \\7
    \\== not while another transaction holds a row lock that conflicts
    \\whole-table locks: 0
    \\whole-table locks: 4
    \\--- A
    \\1
    \\2
    \\3
    \\4
    \\5
    \\6
    \\--- B
    \\6
    \\ERROR:  could not obtain lock on row in relation "t"
    \\--- C
    \\8
;

test "row locks on compat tables: many rows of one table lock the whole table" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_lock_table");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, managed));
    try c.start();
    _ = try c.psql("postgres", "CREATE DATABASE " ++ managed ++ " TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'");

    const vars = try std.fmt.allocPrint(a, "PSQL='{s}/psql'\nSOCK='{s}'\nPORT={d}\nPGU='{s}'\n", .{ c.pg_bin, c.sock, c.pg_port, c.user });
    const file = try c.writeWork("locks_table.sh", try std.mem.concat(a, u8, &.{ script_head, vars, escalation_body }));
    const got = try c.runOut(&.{ "bash", file, managed });
    try cl.expect(std.mem.eql(u8, got, escalation_want), "whole-table lock script printed\n{s}\nwanted\n{s}", .{ got, escalation_want });
    failed = false;
}
