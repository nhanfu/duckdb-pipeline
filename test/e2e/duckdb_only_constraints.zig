const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "under duckdb_only the primary key is enforced, key-changing UPDATE moves the row, and keyless tables keep duplicates" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckdb_only_constraints");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'kv:appender,bagt:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(db, "CREATE TABLE bagt(a int, b text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv, bagt");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO kv SELECT g, 'base' FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) FROM kv", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    _ = try c.psql(db, "INSERT INTO kv VALUES (9001, 'a')");
    try c.waitEndpoint("SELECT count(*) FROM kv WHERE k = 9001", "1", 60);
    try cl.expect(c.psqlFails(db, "INSERT INTO kv VALUES (9001, 'dup')"), "duplicate primary key under duckdb_only was not rejected", .{});
    try c.waitEndpoint("SELECT v FROM kv WHERE k = 9001", "a", 60);

    _ = try c.psql(db, "UPDATE kv SET k = 9002 WHERE k = 9001");
    try c.waitEndpoint("SELECT count(*) FROM kv WHERE k = 9001", "0", 60);
    try c.waitEndpoint("SELECT v FROM kv WHERE k = 9002", "a", 60);

    _ = try c.psql(db, "INSERT INTO bagt VALUES (1, 'x'), (1, 'x')");
    try c.waitEndpoint("SELECT count(*) FROM bagt WHERE a = 1", "2", 60);
    failed = false;
}
