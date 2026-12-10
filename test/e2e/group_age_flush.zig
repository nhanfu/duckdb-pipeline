const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 100;
const trickle = 160;

test "a partly filled group commits by age while WAL keeps arriving, so DuckDB sees rows during the writes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "group_age_flush");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'readings:appender'\nduck.group_rows = 2000000000");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE readings(id int4 PRIMARY KEY, v text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, 'base' FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) FROM readings", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    var seen: usize = 0;
    for (1..trickle + 1) |i| {
        _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings VALUES ({d}, 'trickle')", .{base + i}));
        c.sleepSec(0);
        const got = cl.Cluster.line(c.query("SELECT count(*) FROM readings") catch "", 2);
        const n = std.fmt.parseInt(usize, got, 10) catch 0;
        if (n > seen) seen = n;
        std.Io.sleep(std.testing.io, .fromMilliseconds(50), .awake) catch {};
    }
    try cl.expect(seen > base, "DuckDB did not see new rows while the writes were running (last seen {d})", .{seen});

    try c.waitEndpoint("SELECT count(*) FROM readings", try std.fmt.allocPrint(a, "{d}", .{base + trickle}), 60);
    c.stop();
    failed = false;
}
