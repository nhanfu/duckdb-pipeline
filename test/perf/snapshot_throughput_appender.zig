const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: initial snapshot throughput into the appender" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "snapshot_throughput_appender");
    var failed = true;
    defer c.deinit(failed);

    const n = sup.envInt("N", 1_000_000);
    const wait_s = sup.envInt("WAIT_S", 600);
    const db = c.db_name;

    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE readings(id bigint PRIMARY KEY, device int, value double precision, ts timestamptz, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, g % 1000, g * 0.5, timestamptz '2026-12-07 00:00:00+00' + g * interval '1 second', 'base' FROM generate_series(1, {d}) g", .{n}));
    try sup.waitSnapshot(&c, wait_s);
    const line = sup.lastSnapshotLine(try c.readLog());
    const count = try c.scalar("SELECT count(*) AS n FROM readings");
    try cl.expect(std.mem.eql(u8, count, try std.fmt.allocPrint(a, "{d}", .{n})), "snapshot has {s} rows, want {d}", .{ count, n });
    std.debug.print("PERF {s}\n", .{line});
    failed = false;
}
