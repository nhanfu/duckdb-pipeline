const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "direct endpoint clients cannot read or write a table that is partitioned in Postgres, so its bounds always apply" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_direct", &.{ "readings", "plain" });
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;

    _ = try c.psql(db, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    _ = try c.psql(db, "CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    _ = try c.psql(db, "CREATE TABLE plain(id bigint NOT NULL, test_id int4, v float8)");
    try env.ready("readings, plain");
    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 1, 1)");

    const ins = try c.query("INSERT INTO readings VALUES (50, 5, 7)");
    try cl.expect(std.mem.startsWith(u8, ins, "E ") and std.mem.indexOf(u8, ins, "partitioned in Postgres") != null, "a direct INSERT into a declared table gave '{s}'", .{ins});
    try cl.expect(!c.fileExists(try c.path("parts/p_5.duckdb")), "a direct INSERT created a file for a value with no partition", .{});
    const sel = try c.query("SELECT count(*) FROM readings WHERE test_id = 1");
    try cl.expect(std.mem.startsWith(u8, sel, "E ") and std.mem.indexOf(u8, sel, "partitioned in Postgres") != null, "a direct SELECT of a declared table gave '{s}'", .{sel});
    const del = try c.query("DELETE FROM readings WHERE test_id = 1");
    try cl.expect(std.mem.startsWith(u8, del, "E ") and std.mem.indexOf(u8, del, "partitioned in Postgres") != null, "a direct DELETE of a declared table gave '{s}'", .{del});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT string_agg(id::text, ',') FROM readings"), "1"), "a refused statement changed rows", .{});

    const plain = try c.query("INSERT INTO plain VALUES (5, 5, 1)");
    try cl.expect(std.mem.indexOf(u8, plain, "C INSERT 0 1") != null, "a direct INSERT into an undeclared partition table gave '{s}'", .{plain});
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(try c.query("SELECT count(*) FROM plain WHERE test_id = 5"), 2), "1"), "a direct read of an undeclared partition table failed", .{});

    _ = try c.psql(db, "DROP TABLE readings");
    _ = try c.psql(db, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8)");
    const again = try c.query("INSERT INTO readings VALUES (6, 6, 1)");
    try cl.expect(std.mem.indexOf(u8, again, "C INSERT 0 1") != null, "a table created again without PARTITION BY stayed blocked: '{s}'", .{again});
    env.failed = false;
}
