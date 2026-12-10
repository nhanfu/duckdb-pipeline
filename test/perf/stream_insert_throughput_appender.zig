const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: streamed INSERT batches through replication into the appender" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "stream_insert_throughput_appender");
    var failed = true;
    defer c.deinit(failed);

    const base = sup.envInt("BASE", 1_000_000);
    const stream = sup.envInt("STREAM", 1_000_000);
    const batch = sup.envInt("BATCH", 100_000);
    const wait_s = sup.envInt("WAIT_S", 600);
    const db = c.db_name;

    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE readings(id bigint PRIMARY KEY, device int, value double precision, ts timestamptz, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, g % 1000, g * 0.5, timestamptz '2026-12-07 00:00:00+00' + g * interval '1 second', 'base' FROM generate_series(1, {d}) g", .{base}));
    try sup.waitSnapshot(&c, wait_s);
    const count = try c.scalar("SELECT count(*) AS n FROM readings");
    try cl.expect(std.mem.eql(u8, count, try std.fmt.allocPrint(a, "{d}", .{base})), "snapshot has {s} rows, want {d}", .{ count, base });

    const start = sup.nowMs(c.io);
    var id: usize = base + 1;
    const end_id = base + stream;
    while (id <= end_id) {
        const hi = @min(id + batch - 1, end_id);
        _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, g % 1000, g * 0.5, timestamptz '2026-12-07 00:00:00+00' + g * interval '1 second', 'stream' FROM generate_series({d}, {d}) g", .{ id, hi }));
        id = hi + 1;
    }
    _ = try sup.pollScalar(&c, "SELECT count(*) AS n FROM readings", try std.fmt.allocPrint(a, "{d}", .{base + stream}), wait_s * 1000);
    const ms = sup.nowMs(c.io) - start;
    const rate = @as(f64, @floatFromInt(stream)) * 1000.0 / ms;
    sup.perfLine("stream INSERT into the appender: {d} rows in {d:.0} ms, about {d:.0} rows/s (end to end, including Postgres and the endpoint)", .{ stream, ms, rate });
    failed = false;
}
