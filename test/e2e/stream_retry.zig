const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "stream fails when DuckDB rejects a DDL, retries afterwards, and the endpoint keeps working" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "stream_retry");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    const before = std.mem.count(u8, try c.readLog(), "duck: stream stopped with error");
    _ = try c.psql(db, "ALTER TABLE orders ADD COLUMN loc point");

    var now: usize = before;
    for (0..90) |_| {
        now = std.mem.count(u8, try c.readLog(), "duck: stream stopped with error");
        if (now > before) break;
        c.sleepSec(1);
    }
    try cl.expect(now > before, "stream did not report an error when DuckDB rejected the DDL", .{});

    const count = cl.Cluster.line(try c.query("SELECT count(*) AS n FROM orders"), 2);
    try cl.expect(std.mem.eql(u8, count, try std.fmt.allocPrint(a, "{d}", .{base})), "endpoint did not read after the stream error: '{s}'", .{count});
    const ins = try c.query("INSERT INTO orders VALUES (9000001, 'api', 1, 'new', now(), false)");
    try cl.expect(std.mem.startsWith(u8, ins, "C INSERT 0 1"), "endpoint did not write after the stream error: '{s}'", .{ins});

    var after: usize = now;
    for (0..90) |_| {
        after = std.mem.count(u8, try c.readLog(), "duck: stream stopped with error");
        if (after > now) break;
        c.sleepSec(1);
    }
    try cl.expect(after > now, "worker did not retry after the error", .{});
    failed = false;
}
