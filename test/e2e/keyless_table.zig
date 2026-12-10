const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "keyless appender table with duplicate rows and NULLs stays equal to Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "keyless_table");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'bagt:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE bagt(a int, b text)");
    _ = try c.psql(db, "ALTER TABLE bagt REPLICA IDENTITY FULL");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE bagt");
    _ = try c.psql(db, "INSERT INTO bagt VALUES (1, 'x'), (1, 'x'), (2, NULL), (3, 'y'), (3, 'y'), (4, 'w')");

    try waitEqual(&c, try pgSum(&c), 60);

    _ = try c.psql(db, "DELETE FROM bagt WHERE a = 1 AND b = 'x' AND ctid = (SELECT min(ctid) FROM bagt WHERE a = 1)");
    _ = try c.psql(db, "UPDATE bagt SET b = 'z' WHERE a = 3 AND b = 'y' AND ctid = (SELECT min(ctid) FROM bagt WHERE a = 3)");
    _ = try c.psql(db, "INSERT INTO bagt VALUES (1, 'x')");
    _ = try c.psql(db, "DELETE FROM bagt WHERE a = 2");
    _ = try c.psql(db, "DELETE FROM bagt WHERE a = 4");
    _ = try c.psql(db, "INSERT INTO bagt VALUES (5, NULL), (5, NULL)");
    _ = try c.psql(db, "DELETE FROM bagt WHERE a = 5 AND b IS NULL AND ctid = (SELECT min(ctid) FROM bagt WHERE a = 5)");

    try waitEqual(&c, try pgSum(&c), 60);
    failed = false;
}

const dk_sum = "SELECT count(*) || '|' || md5(string_agg(a::VARCHAR || '|' || coalesce(b, 'NULL'), ',' ORDER BY a, coalesce(b, 'NULL'))) FROM bagt";

fn pgSum(c: *cl.Cluster) ![]const u8 {
    const out = try c.psql(c.db_name, "SET duck.route_reads = off; SELECT count(*) || '|' || md5(string_agg(a::text || '|' || coalesce(b, 'NULL'), ',' ORDER BY a, coalesce(b, 'NULL'))) FROM bagt");
    return cl.lastLine(out);
}

fn waitEqual(c: *cl.Cluster, want: []const u8, timeout_s: usize) !void {
    var got: []const u8 = "";
    for (0..timeout_s) |_| {
        got = cl.Cluster.line(c.query(dk_sum) catch "", 2);
        if (std.mem.eql(u8, got, want)) return;
        c.sleepSec(1);
    }
    return cl.fail("DuckDB ({s}) does not match Postgres ({s})", .{ got, want });
}
