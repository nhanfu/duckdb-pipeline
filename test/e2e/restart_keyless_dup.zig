const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "keyless table with duplicate rows and a NULL stays equal to Postgres, with and without restart" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "restart_keyless_dup");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'bagt:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE bagt(a int, b text)");
    _ = try c.psql(db, "ALTER TABLE bagt REPLICA IDENTITY FULL");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE bagt");
    _ = try c.psql(db, "INSERT INTO bagt VALUES (1, 'x'), (1, 'x'), (2, NULL), (3, 'y')");

    try waitEqual(&c, try pgCount(&c), 60);

    c.stop();
    try c.restart();

    _ = try c.psql(db, "DELETE FROM bagt WHERE ctid = (SELECT min(ctid) FROM bagt WHERE a = 1)");
    try waitEqual(&c, try pgCount(&c), 60);
    _ = try c.psql(db, "DELETE FROM bagt WHERE a = 2");
    try waitEqual(&c, try pgCount(&c), 60);
    failed = false;
}

fn pgCount(c: *cl.Cluster) ![]const u8 {
    const out = try c.psql(c.db_name, "SET duck.route_reads = off; SELECT count(*) FROM bagt");
    return cl.lastLine(out);
}

fn waitEqual(c: *cl.Cluster, want: []const u8, timeout_s: usize) !void {
    var got: []const u8 = "";
    for (0..timeout_s) |_| {
        got = cl.Cluster.line(c.query("SELECT count(*) FROM bagt") catch "", 2);
        if (std.mem.eql(u8, got, want)) return;
        c.sleepSec(1);
    }
    return cl.fail("DuckDB ({s}) does not match Postgres ({s})", .{ got, want });
}
