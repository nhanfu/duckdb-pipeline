const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: COPY CSV through Postgres replication into the appender" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_csv_throughput");
    var failed = true;
    defer c.deinit(failed);

    const base = sup.envInt("BASE", 1_000_000);
    const stream = sup.envInt("STREAM", 1_000_000);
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

    const csv = try sup.genCsv(&c, a, "stream.csv", try std.fmt.allocPrint(a, "SELECT i AS id, i % 1000 AS device, i * 0.5 AS value, TIMESTAMPTZ '2026-12-07 00:00:00+00' AS ts, 'stream' AS note FROM range({d} + 1, {d} + {d} + 1) t(i)", .{ base, base, stream }));

    const start = sup.nowMs(c.io);
    _ = try c.psql(db, try std.fmt.allocPrint(a, "\\copy readings (id, device, value, ts, note) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    const want = base + stream;
    _ = try sup.pollScalar(&c, "SELECT count(*) AS n FROM readings", try std.fmt.allocPrint(a, "{d}", .{want}), wait_s * 1000);
    const ms = sup.nowMs(c.io) - start;

    const pg_sum = try c.psql(db, "SELECT sum(id) FROM readings");
    const dk_sum = try c.scalar("SELECT sum(id) FROM readings");
    try cl.expect(std.mem.eql(u8, dk_sum, pg_sum), "DuckDB id sum {s} differs from Postgres {s}", .{ dk_sum, pg_sum });

    const rate = @as(f64, @floatFromInt(stream)) * 1000.0 / ms;
    sup.perfLine("COPY CSV into the replicated appender: {d} rows in {d:.0} ms, about {d:.0} rows/s (end to end, including the Postgres COPY and waiting for the endpoint)", .{ stream, ms, rate });
    failed = false;
}
