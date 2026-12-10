const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "partition by a plain column works on a table with no primary key" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_keyless");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const port: u16 = 9632;
    c.ep_port = port;

    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=channel_t:appender listen=127.0.0.1:{d}
        \\partition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb
        \\table db={s} name=channel_t write=partition:tests>appender read=partition:tests
        \\
    , .{ db, port, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE channel_t(test_id int4 NOT NULL, ch int4 NOT NULL, v float8, note text)");
    _ = try c.psql(db, "ALTER TABLE channel_t REPLICA IDENTITY FULL");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE channel_t");
    _ = try c.psql(db, "INSERT INTO channel_t SELECT 7, g, g * 0.5, 'a' FROM generate_series(1, 100) g");
    _ = try c.psql(db, "INSERT INTO channel_t SELECT 42, g, g * 0.5, 'b' FROM generate_series(1, 50) g");
    try c.waitFlush();

    _ = try c.psql(db, "UPDATE channel_t SET note = 'z' WHERE test_id = 7 AND ch <= 10");
    _ = try c.psql(db, "DELETE FROM channel_t WHERE test_id = 42 AND ch > 40");
    try c.waitFlush();

    for ([_]struct { id: i32, rows: []const u8, z: []const u8 }{
        .{ .id = 7, .rows = "100", .z = "10" },
        .{ .id = 42, .rows = "40", .z = "0" },
    }) |t| {
        const ep = try c.scalar(try std.fmt.allocPrint(a, "SELECT count(*) FROM channel_t WHERE test_id = {d}", .{t.id}));
        try cl.expect(std.mem.eql(u8, ep, t.rows), "endpoint counts {s} rows of test {d}, want {s}", .{ ep, t.id, t.rows });
        const ez = try c.scalar(try std.fmt.allocPrint(a, "SELECT count(*) FROM channel_t WHERE test_id = {d} AND note = 'z'", .{t.id}));
        try cl.expect(std.mem.eql(u8, ez, t.z), "endpoint has {s} updated rows of test {d}, want {s}", .{ ez, t.id, t.z });
        const pg = cl.lastLine(try c.psql(db, try std.fmt.allocPrint(a, "SET duck.route_reads = on; SELECT count(*) FROM channel_t WHERE test_id = {d}", .{t.id})));
        try cl.expect(std.mem.eql(u8, pg, ep), "Postgres routed read {s} differs from endpoint {s} for test {d}", .{ pg, ep, t.id });
    }

    c.stop();
    for ([_]i32{ 7, 42 }) |id| {
        const file = try c.path(try std.fmt.allocPrint(a, "tests/test_{d}.duckdb", .{id}));
        try cl.expect(c.fileExists(file), "missing file for test {d}", .{id});
    }
    const main = try c.path(try std.fmt.allocPrint(a, "{s}.duckdb", .{db}));
    const main_rows = try c.duckdbCli(main, "SELECT count(*) FROM channel_t");
    try cl.expect(std.mem.eql(u8, main_rows, "0"), "main DuckDB holds {s} partition rows", .{main_rows});
    failed = false;
}
