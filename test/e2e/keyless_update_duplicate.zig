const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "UPDATE on a keyless table creates duplicate rows that DuckDB keeps, as Postgres does" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "keyless_update_duplicate");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'bagu:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE bagu(a int)");
    _ = try c.psql(db, "ALTER TABLE bagu REPLICA IDENTITY FULL");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE bagu");
    _ = try c.psql(db, "INSERT INTO bagu VALUES (1), (2)");

    try waitEqual(&c, try pgSum(&c), "snapshot", 60);

    _ = try c.psql(db, "UPDATE bagu SET a = 2 WHERE a = 1");
    const after_update = try pgSum(&c);
    try cl.expect(std.mem.eql(u8, after_update, "2|2,2"), "Postgres wrong after UPDATE: {s}", .{after_update});
    try waitEqual(&c, "2|2,2", "UPDATE creates duplicate", 60);

    _ = try c.psql(db, "INSERT INTO bagu VALUES (3)");
    _ = try c.psql(db, "UPDATE bagu SET a = a + 1");
    try waitEqual(&c, try pgSum(&c), "UPDATE of several duplicate rows", 60);

    _ = try c.psql(db, "BEGIN; UPDATE bagu SET a = 9 WHERE a = 3; UPDATE bagu SET a = 4 WHERE a = 9; COMMIT");
    try waitEqual(&c, try pgSum(&c), "chained UPDATE in one transaction", 60);
    failed = false;
}

const dk_sum = "SELECT count(*) || '|' || coalesce(string_agg(a::VARCHAR, ',' ORDER BY a), '') FROM bagu";

fn pgSum(c: *cl.Cluster) ![]const u8 {
    const out = try c.psql(c.db_name, "SET duck.route_reads = off; SELECT count(*) || '|' || coalesce(string_agg(a::text, ',' ORDER BY a), '') FROM bagu");
    return cl.lastLine(out);
}

fn waitEqual(c: *cl.Cluster, want: []const u8, label: []const u8, timeout_s: usize) !void {
    var got: []const u8 = "";
    for (0..timeout_s) |_| {
        got = cl.Cluster.line(c.query(dk_sum) catch "", 2);
        if (std.mem.eql(u8, got, want)) return;
        c.sleepSec(1);
    }
    return cl.fail("{s}: DuckDB ({s}) does not match Postgres ({s})", .{ label, got, want });
}
