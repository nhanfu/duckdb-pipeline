const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: endpoint query latency on a snapshotted table" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_count_latency");
    var failed = true;
    defer c.deinit(failed);

    const n = sup.envInt("N", 1_000_000);
    const runs = sup.envInt("RUNS", 20);
    const wait_s = sup.envInt("WAIT_S", 600);
    const db = c.db_name;

    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE readings(id bigint PRIMARY KEY, device int, value double precision, ts timestamptz, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, g % 1000, g * 0.5, timestamptz '2026-12-07 00:00:00+00' + g * interval '1 second', 'base' FROM generate_series(1, {d}) g", .{n}));
    try sup.waitSnapshot(&c, wait_s);
    const count = try c.scalar("SELECT count(*) AS n FROM readings");
    try cl.expect(std.mem.eql(u8, count, try std.fmt.allocPrint(a, "{d}", .{n})), "snapshot has {s} rows, want {d}", .{ count, n });

    const point_sql = try std.fmt.allocPrint(a, "SELECT value FROM readings WHERE id = {d}", .{n / 2});
    const queries = [_][]const u8{ "SELECT count(*) AS n FROM readings", point_sql, "SELECT device, count(*), sum(value) FROM readings GROUP BY device" };
    const labels = [_][]const u8{ "count(*)", "point lookup", "group by" };
    var medians: [3]u64 = undefined;
    for (queries, 0..) |q, qi| {
        const times = try a.alloc(u64, runs);
        for (times) |*t| {
            const s = sup.nowMs(c.io);
            _ = try c.query(q);
            t.* = @intFromFloat((sup.nowMs(c.io) - s) * 1000.0);
        }
        medians[qi] = sup.median(times);
    }
    sup.perfLine("endpoint on {d} rows, median of {d} runs: count(*) {d} us, {s} {d} us, {s} {d} us (includes the Python client spawn cost)", .{ n, runs, medians[0], labels[1], medians[1], labels[2], medians[2] });
    failed = false;
}
