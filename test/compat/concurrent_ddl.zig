//! Writes of two transactions that meet on one key, one parent row or one table being altered.
//! The same two-session script runs in a managed database and in a plain one and must print the
//! same things in both; where Postgres's READ COMMITTED answer cannot be given (compat cannot
//! read rows committed after its snapshot in the middle of a statement), compat must answer
//! 40001 and leave no broken data, which the script checks separately.
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");
const lock = @import("lock.zig");

const managed = "odoo_like";
const plain = "plain_pg";

const same_body =
    \\Q -c "DROP TABLE IF EXISTS g; CREATE TABLE g(id int PRIMARY KEY, v int); INSERT INTO g VALUES (1, 1)"
    \\Q -c "DROP TABLE IF EXISTS hc; DROP TABLE IF EXISTS hp; CREATE TABLE hp(id int PRIMARY KEY); CREATE TABLE hc(id int, pid int REFERENCES hp ON DELETE CASCADE); INSERT INTO hp VALUES (7), (8)"
    \\Q -c "DROP TABLE IF EXISTS d; CREATE TABLE d(id int PRIMARY KEY, x int); INSERT INTO d VALUES (1, 1)"
    \\Q -c "DROP TABLE IF EXISTS tr; CREATE TABLE tr(id int); INSERT INTO tr VALUES (1)"
    \\open A; open B
    \\
    \\echo "== an UPDATE moves a primary key onto a key another transaction commits while it waits"
    \\send B "BEGIN; INSERT INTO g VALUES (5, 0);"
    \\start A "UPDATE g SET id = 5 WHERE id = 1;"
    \\send B "COMMIT;"
    \\finish A
    \\send A "SELECT id, v FROM g ORDER BY id;"
    \\show A; show B
    \\
    \\echo "== ON DELETE CASCADE under REPEATABLE READ while a child is added and committed"
    \\send B "BEGIN; INSERT INTO hc VALUES (1, 7);"
    \\send A "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM hc;"
    \\start A "DELETE FROM hp WHERE id = 7;"
    \\send B "COMMIT;"
    \\finish A
    \\send A "ROLLBACK;"
    \\send A "SELECT count(*) AS orphans FROM hc WHERE pid NOT IN (SELECT id FROM hp);"
    \\show A; show B
    \\
    \\echo "== ADD COLUMN ... DEFAULT in a transaction that wrote the table, after another one added a row"
    \\send A "BEGIN; UPDATE d SET x = 2 WHERE id = 1;"
    \\send B "INSERT INTO d VALUES (99, 0);"
    \\send A "ALTER TABLE d ADD COLUMN y int DEFAULT 5; COMMIT;"
    \\send A "SELECT * FROM d ORDER BY id;"
    \\show A; show B
    \\
    \\echo "== the same under REPEATABLE READ, then a type change"
    \\send A "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM d;"
    \\send B "INSERT INTO d VALUES (100, 0, 0);"
    \\send A "ALTER TABLE d ADD COLUMN z text DEFAULT 'z'; ALTER TABLE d ALTER x TYPE bigint; COMMIT;"
    \\send A "SELECT * FROM d ORDER BY id;"
    \\show A; show B
    \\
    \\echo "== TRUNCATE under REPEATABLE READ after another transaction added a row"
    \\send A "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM tr;"
    \\send B "INSERT INTO tr VALUES (2);"
    \\send A "TRUNCATE tr; COMMIT;"
    \\send A "SELECT count(*) FROM tr;"
    \\show A; show B
    \\
    \\echo "== ON DELETE CASCADE under READ COMMITTED: no child is left without its parent"
    \\send B "BEGIN; INSERT INTO hc VALUES (2, 8);"
    \\start A "DELETE FROM hp WHERE id = 8;"
    \\send B "COMMIT;"
    \\finish A
    \\Q -c "SELECT 'orphans: ' || count(*) FROM hc WHERE pid NOT IN (SELECT id FROM hp)"
    \\close A; close B
    \\wait
    \\rm -rf "$DIR"
    \\
;

test "concurrent writes: a moved primary key, ON DELETE CASCADE, ADD COLUMN and TRUNCATE see rows other transactions committed" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_conc_ddl");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, managed));
    try c.start();
    for ([_][]const u8{ managed, plain }) |name|
        _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'", .{name}));

    const vars = try std.fmt.allocPrint(a, "PSQL='{s}/psql'\nSOCK='{s}'\nPORT={d}\nPGU='{s}'\n", .{ c.pg_bin, c.sock, c.pg_port, c.user });
    const file = try c.writeWork("conc.sh", try std.mem.concat(a, u8, &.{ lock.script_head, vars, same_body }));
    const want = try c.runOut(&.{ "bash", file, plain });
    const got = try c.runOut(&.{ "bash", file, managed });
    // Postgres's READ COMMITTED cascade deletes the new child; compat cannot see it and refuses
    // the DELETE with 40001 instead. Both leave no orphan, which is the last line of each.
    try cl.expect(std.mem.endsWith(u8, std.mem.trimEnd(u8, want, "\n"), "orphans: 0"), "Postgres left an orphan:\n{s}", .{want});
    try cl.expect(std.mem.eql(u8, want, got), "script output differs\n--- Postgres\n{s}\n--- compat\n{s}", .{ want, got });
    failed = false;
}
