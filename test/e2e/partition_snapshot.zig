const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "snapshot removes stale partition files, rebuilds from the snapshot and keeps foreign files" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_snapshot");
    const port = try c.dbSock(c.db_name);
    c.ep = port;
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=readings:appender\npartition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb\ntable db={s} name=readings write=partition:tests>appender read=partition:tests\n", .{ db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE readings WITH (publish = 'insert')");
    _ = try c.psql(db, "INSERT INTO readings SELECT t, s FROM generate_series(1, 3) t, generate_series(1, 10) s");
    try c.waitFlush();
    _ = try c.psql(db, "DELETE FROM readings WHERE test_id = 3");
    _ = try c.psql(db, "INSERT INTO readings SELECT t, s FROM generate_series(1, 2) t, generate_series(11, 15) s");
    c.stop();

    try cl.expect(c.fileExists(try c.path("tests/test_3.duckdb")), "test 3 file missing before the snapshot", .{});
    const foreign = try c.path("tests/test_9.duckdb");
    _ = try c.duckdbCli(foreign, "CREATE TABLE readings(test_id INTEGER, seq INTEGER); INSERT INTO readings VALUES (9, 1)");
    try c.removeFile(try c.path("duck_test.duckdb"));
    try c.removeFile(try c.path("duck_test.duckdb.wal"));

    try c.restart();
    c.sleepSec(3);
    try c.waitFlush();
    c.stop();

    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, "snapshot: removed 3 old partition files tests, kept 1 files without the partition mark") != null, "no log line for removing old partition files", .{});
    try cl.expect(!c.fileExists(try c.path("tests/test_3.duckdb")), "old test 3 file must be removed by the snapshot", .{});
    try expectCount(&c, 1, "15");
    try expectCount(&c, 2, "15");
    try cl.expect(c.fileExists(foreign), "file without the partition mark must be kept", .{});
    failed = false;
}

fn expectCount(c: *cl.Cluster, test_id: usize, want: []const u8) !void {
    const file = try c.path(try std.fmt.allocPrint(c.gpa, "tests/test_{d}.duckdb", .{test_id}));
    const got = try c.duckdbCli(file, "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, got, want), "test {d} has {s} rows after the snapshot, want {s}", .{ test_id, got, want });
}
