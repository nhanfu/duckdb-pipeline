const std = @import("std");
const cl = @import("../framework/cluster.zig");

fn expectScalar(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    const got = try c.scalar(sql);
    try cl.expect(std.mem.eql(u8, got, want), "{s} returned '{s}', want '{s}'", .{ sql, got, want });
}

fn expectSameAsPg(c: *cl.Cluster, sql: []const u8) !void {
    const got = try c.scalar(sql);
    const want = try c.psql(c.db_name, sql);
    try cl.expect(std.mem.eql(u8, got, want), "{s} returned '{s}' on the endpoint, '{s}' on Postgres", .{ sql, got, want });
}

fn expectRejected(c: *cl.Cluster, sql: []const u8) !void {
    const got = try c.query(sql);
    const last = cl.lastLine(got);
    try cl.expect(std.mem.startsWith(u8, last, "E partition: "), "{s} must be rejected by the partition rule, got '{s}'", .{ sql, last });
}

test "queries that need several partitions of one table return the same rows as Postgres and reject the shapes they cannot route" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_multi_key_read");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender
        \\partition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb max-open-files=2
        \\table db={s} name=readings write=partition:tests>appender read=partition:tests
        \\
    , .{ db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v int4 NOT NULL)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE readings");
    for (0..60) |_| {
        const n = try c.psql(db, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'duck_duck_test'");
        if (std.mem.eql(u8, n, "1")) break;
        c.sleepSec(1);
    }

    for (1..7) |t| {
        _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT {d}, s, {d} * 100 + s FROM generate_series(1, 10) s", .{ t, t }));
    }
    try c.waitFlush();

    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3)", "30");
    try expectScalar(&c, "SELECT sum(v) FROM readings WHERE test_id IN (1, 2, 3)", "6165");
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id IN (1, 99)", "10");
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id IN (98, 99)", "0");
    try expectSameAsPg(&c, "SELECT count(*) FROM readings WHERE test_id IN (2, 4, 6, 1, 5)");
    try expectSameAsPg(&c, "SELECT sum(v) FROM readings WHERE test_id IN (6, 1) AND seq > 5");

    try expectSameAsPg(&c, "SELECT string_agg(test_id::VARCHAR || ':' || n::VARCHAR, ',' ORDER BY test_id) FROM (SELECT test_id, count(*) AS n FROM readings WHERE test_id IN (4, 1, 6) GROUP BY test_id) t");
    try expectScalar(&c, "SELECT string_agg(test_id::VARCHAR || '-' || seq::VARCHAR, ',' ORDER BY test_id, seq) FROM (SELECT test_id, seq FROM readings WHERE test_id IN (2, 5) ORDER BY test_id DESC, seq LIMIT 3) t", "5-1,5-2,5-3");

    try expectScalar(&c, "SELECT count(*) FROM (SELECT seq FROM readings WHERE test_id = 1 UNION ALL SELECT seq FROM readings WHERE test_id = 4) t", "20");

    try expectScalar(&c, "SELECT count(*) FROM readings a JOIN readings b ON a.seq = b.seq WHERE a.test_id IN (1, 2) AND b.test_id IN (2, 3)", "40");
    try expectSameAsPg(&c, "SELECT count(*) FROM readings a JOIN readings b ON a.seq = b.seq AND a.test_id < b.test_id WHERE a.test_id IN (1, 6) AND b.test_id IN (3, 6)");

    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3) AND seq IN (SELECT seq FROM readings WHERE test_id = 5)", "30");

    _ = try c.psql(db, "INSERT INTO readings SELECT 3, s, 300 + s FROM generate_series(11, 15) s");
    try c.waitFlush();
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3)", "35");
    try expectSameAsPg(&c, "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3)");

    try expectRejected(&c, "SELECT count(*) FROM readings WHERE test_id = 1 OR test_id = 2");
    try expectRejected(&c, "SELECT count(*) FROM readings a JOIN readings b ON a.seq = b.seq WHERE a.test_id = 1");
    try expectRejected(&c, "SELECT count(*) FROM readings WHERE test_id IN (1, 2) OR seq = 3");

    var many: std.ArrayList(u8) = .empty;
    for (1..66) |k| {
        if (k > 1) try many.appendSlice(a, ", ");
        try many.print(a, "{d}", .{k});
    }
    const too_many = try c.query(try std.fmt.allocPrint(a, "SELECT count(*) FROM readings WHERE test_id IN ({s})", .{many.items}));
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(too_many), "E ") and std.mem.indexOf(u8, too_many, "at most 64") != null, "65 keys must be rejected with the limit, got '{s}'", .{too_many});

    failed = false;
}
