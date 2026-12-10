const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: COPY CSV into DuckDB under duckdb_only" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_csv_duckdb_only_throughput");
    var failed = true;
    defer c.deinit(failed);

    const stream = sup.envInt("STREAM", 1_000_000);
    const wait_s = sup.envInt("WAIT_S", 600);
    const db = c.db_name;

    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE readings(id bigint PRIMARY KEY, device int, value double precision, ts timestamptz, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings");
    try c.waitEndpoint("SELECT count(*) FROM readings", "0", wait_s);

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    const csv = try sup.genCsv(&c, a, "stream.csv", try std.fmt.allocPrint(a, "SELECT i AS id, i % 1000 AS device, i * 0.5 AS value, TIMESTAMPTZ '2026-12-07 00:00:00+00' AS ts, 'stream' AS note FROM range(1, {d} + 1) t(i)", .{stream}));

    const start = sup.nowMs(c.io);
    const tag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (id, device, value, ts, note) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    const end = sup.nowMs(c.io);
    try cl.expect(std.mem.eql(u8, tag, try std.fmt.allocPrint(a, "COPY {d}", .{stream})), "command tag was '{s}'", .{tag});

    const got = try c.scalar("SELECT count(*) AS n FROM readings");
    try cl.expect(std.mem.eql(u8, got, try std.fmt.allocPrint(a, "{d}", .{stream})), "DuckDB counted {s}, want {d}", .{ got, stream });
    const sum = try c.scalar("SELECT sum(id) FROM readings");
    const want_sum = stream * (stream + 1) / 2;
    try cl.expect(std.mem.eql(u8, sum, try std.fmt.allocPrint(a, "{d}", .{want_sum})), "id sum {s}, want {d}", .{ sum, want_sum });
    const pg = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM readings"));
    try cl.expect(std.mem.eql(u8, pg, "0"), "Postgres received rows although duckdb_only is on: {s}", .{pg});

    const ms = end - start;
    const rate = @as(f64, @floatFromInt(stream)) * 1000.0 / ms;
    sup.perfLine("COPY CSV into DuckDB (duckdb_only): {d} rows in {d:.0} ms, about {d:.0} rows/s (end to end, through DuckDB commit)", .{ stream, ms, rate });
    failed = false;
}
