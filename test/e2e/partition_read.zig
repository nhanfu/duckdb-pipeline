const std = @import("std");
const cl = @import("../framework/cluster.zig");

fn expectScalar(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    const got = try c.scalar(sql);
    try cl.expect(std.mem.eql(u8, got, want), "{s} returned '{s}', want '{s}'", .{ sql, got, want });
}

fn expectRejected(c: *cl.Cluster, sql: []const u8) !void {
    const got = try c.query(sql);
    const last = cl.lastLine(got);
    try cl.expect(std.mem.startsWith(u8, last, "E partition: "), "{s} must be rejected, got '{s}'", .{ sql, last });
}

test "endpoint reads a partition table by test_id across open and closed files, rejects queries without test_id, and returns NULL for old schema" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_read");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const port: u16 = 9606;
    c.ep_port = port;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=readings:appender listen=127.0.0.1:{d}\npartition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb max-open-files=2\ntable db={s} name=readings write=partition:tests>appender read=partition:tests\n", .{ db, port, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE readings");
    for (0..60) |_| {
        const n = try c.psql(db, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'duck_duck_test'");
        if (std.mem.eql(u8, n, "1")) break;
        c.sleepSec(1);
    }
    for (1..6) |t| {
        _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT {d}, s FROM generate_series(1, 10) s", .{t}));
    }
    try c.waitFlush();

    const log = try c.readLog();
    try cl.expect(!hasSnapshotRows(log), "data must arrive through the stream, not the snapshot", .{});

    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id = 5", "10");
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id = 1", "10");
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE seq <= 3 AND test_id IN (1, 5, 99)", "6");
    try expectScalar(&c, "SELECT count(*) FROM readings r WHERE r.test_id = '3'", "10");
    try expectScalar(&c, "SELECT (SELECT count(*) FROM readings WHERE test_id = 2) + (SELECT count(*) FROM readings WHERE test_id = 4)", "20");
    const empty = try c.query("SELECT * FROM readings WHERE test_id = 99");
    try cl.expect(std.mem.eql(u8, empty, "test_id\tseq\nC SELECT 0"), "a key with no file must return an empty result with the right columns, got '{s}'", .{empty});

    try expectRejected(&c, "SELECT count(*) FROM readings");
    try expectRejected(&c, "SELECT count(*) FROM readings WHERE seq = 1 OR test_id = 1");
    try expectRejected(&c, "SELECT count(*) FROM readings a JOIN readings b USING (seq) WHERE test_id = 1");
    try expectRejected(&c, "SELECT count(*) FROM readings WHERE test_id = 1 AND seq IN (SELECT seq FROM readings)");
    try expectRejected(&c, "INSERT INTO readings VALUES (1, 1)");

    _ = try c.psql(db, "INSERT INTO readings SELECT 5, s FROM generate_series(11, 15) s");
    try c.waitFlush();
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id = 5", "15");
    _ = try c.psql(db, "INSERT INTO readings SELECT 5, s FROM generate_series(16, 17) s");
    try c.waitFlush();
    try expectScalar(&c, "SELECT max(seq) FROM readings WHERE test_id = 5", "17");

    _ = try c.psql(db, "ALTER TABLE readings ADD COLUMN note text");
    _ = try c.psql(db, "INSERT INTO readings SELECT 5, s, 'new' FROM generate_series(18, 20) s");
    try c.waitFlush();
    try expectScalar(&c, "SELECT count(*)::VARCHAR || '/' || count(note)::VARCHAR FROM readings WHERE test_id IN (1, 5)", "30/3");
    const header = cl.Cluster.line(try c.query("SELECT * FROM readings WHERE test_id = 1 LIMIT 1"), 1);
    try cl.expect(std.mem.eql(u8, header, "test_id\tseq\tnote"), "old file without column note must return NULL, header '{s}'", .{header});
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id = 5 AND note = 'new'", "3");

    c.stop();
    for ([_]usize{ 1, 2, 3, 4 }) |t| {
        const file = try c.path(try std.fmt.allocPrint(a, "tests/test_{d}.duckdb", .{t}));
        const n = try c.duckdbCli(file, "SELECT count(*) FROM readings");
        try cl.expect(std.mem.eql(u8, n, "10"), "test {d} has {s} rows after reading, want 10", .{ t, n });
    }
    const file5 = try c.path("tests/test_5.duckdb");
    const n5 = try c.duckdbCli(file5, "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, n5, "20"), "test 5 has {s} rows, want 20", .{n5});
    failed = false;
}

/// True when the log has a "snapshot: <n> rows" line with n >= 1.
fn hasSnapshotRows(log: []const u8) bool {
    var it = std.mem.splitScalar(u8, log, '\n');
    while (it.next()) |ln| {
        if (!std.mem.startsWith(u8, ln, "snapshot: ")) continue;
        const rest = ln["snapshot: ".len..];
        if (rest.len > 0 and rest[0] >= '1' and rest[0] <= '9') return true;
    }
    return false;
}
