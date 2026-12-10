const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "real, timestamp and bit(1) columns replicate to DuckDB with the same values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "column_types_appender");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'sensors:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE sensors(id bigint, reading real, sampled timestamp, flag bit(1), label varchar(16))");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE sensors");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO sensors SELECT g, g * 0.25, timestamp '2026-12-07 00:00:00' + g * interval '1 second', (g % 2)::bit(1), 'base' FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) AS n FROM sensors", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql(db, "INSERT INTO sensors VALUES (9000001, 1.5, timestamp '2026-12-08 12:34:56.789012', B'1', 'stream')");
    _ = try c.psql(db, "INSERT INTO sensors VALUES (9000002, NULL, NULL, NULL, NULL)");

    const pg_sum = "SELECT count(*) || '|' || count(flag) || '|' || count(sampled) || '|' || (sum(extract(epoch from sampled)) * 1000)::bigint || '|' || (sum(reading) * 100)::bigint FROM sensors";
    const dk_sum = "SELECT count(*) || '|' || count(flag) || '|' || count(sampled) || '|' || CAST(round(sum(epoch_ms(sampled))) AS BIGINT) || '|' || CAST(round(sum(reading) * 100) AS BIGINT) FROM sensors";
    var pg_v: []const u8 = "";
    var dk_v: []const u8 = "";
    for (0..60) |_| {
        pg_v = try c.psql(db, pg_sum);
        dk_v = cl.Cluster.line(c.query(dk_sum) catch "", 2);
        if (std.mem.eql(u8, pg_v, dk_v)) break;
        c.sleepSec(1);
    }
    try cl.expect(std.mem.eql(u8, pg_v, dk_v), "real/timestamp/bit(1) do not match: postgres={s} duckdb={s}", .{ pg_v, dk_v });

    const flags = cl.Cluster.line(try c.query("SELECT count(*) FROM sensors WHERE flag"), 2);
    try cl.expect(std.mem.eql(u8, flags, try std.fmt.allocPrint(a, "{d}", .{base / 2 + 1})), "bit(1) is not mapped to BOOLEAN correctly: {s}", .{flags});
    c.stop();
    failed = false;
}
