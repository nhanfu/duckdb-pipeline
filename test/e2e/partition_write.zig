const std = @import("std");
const cl = @import("../framework/cluster.zig");

fn countOf(c: *cl.Cluster, n: usize, sql: []const u8) ![]const u8 {
    const file = try c.path(try std.fmt.allocPrint(c.gpa, "tests/test_{d}.duckdb", .{n}));
    return c.duckdbCli(file, sql);
}

fn expectCount(c: *cl.Cluster, n: usize, sql: []const u8, want: []const u8) !void {
    const got = try countOf(c, n, sql);
    try cl.expect(std.mem.eql(u8, got, want), "test {d}: '{s}' gave {s}, want {s}", .{ n, sql, got, want });
}

test "partition writes go to the file for each test_id, LRU closes files, restart does not duplicate rows, and DDL reaches open files" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_write");
    const port = try c.dbSock(c.db_name);
    c.ep = port;
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=readings:appender\npartition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb max-open-files=2\ntable db={s} name=readings write=partition:tests>appender read=partition:tests\n", .{ db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE readings");
    _ = try c.psql(db, "INSERT INTO readings SELECT t, s FROM generate_series(1, 5) t, generate_series(1, 10) s");
    try c.waitFlush();
    c.stop();
    for (1..6) |t| try expectCount(&c, t, "SELECT count(*) FROM readings", "10");
    try c.restart();
    c.sleepSec(3);

    _ = try c.psql(db, "INSERT INTO readings SELECT t, s FROM generate_series(1, 5) t, generate_series(11, 20) s");
    try c.waitFlush();
    c.stop();
    for (1..6) |t| try expectCount(&c, t, "SELECT count(*) FROM readings", "20");
    try c.restart();
    c.sleepSec(3);

    _ = try c.psql(db, "ALTER TABLE readings ADD COLUMN note text");
    _ = try c.psql(db, "INSERT INTO readings SELECT 1, s, 'new' FROM generate_series(21, 25) s");
    try c.waitFlush();
    c.stop();
    try expectCount(&c, 1, "SELECT count(*) FROM readings", "25");
    try expectCount(&c, 1, "SELECT count(*) FROM readings WHERE note = 'new'", "5");
    try expectCount(&c, 3, "SELECT count(*) FROM readings", "20");
    failed = false;
}
