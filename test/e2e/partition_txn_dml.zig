const std = @import("std");
const cl = @import("../framework/cluster.zig");

const port: u16 = 9651;

test "partition tables inside BEGIN/COMMIT write to their partition files, ROLLBACK undoes them, and UPDATE/DELETE pinned to the key work on keyed and keyless tables" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_txn_dml");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    c.ep_port = port;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender,samples:appender only=on listen=127.0.0.1:{d}
        \\partition db={s} name=shards key=test_id file=shards/test_{{key}}.duckdb max-open-files=2
        \\table db={s} name=readings write=partition:shards>appender read=partition:shards
        \\table db={s} name=samples write=partition:shards>appender read=partition:shards
        \\
    , .{ db, port, db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(id bigint PRIMARY KEY, test_id int4 NOT NULL, v float8)");
    _ = try c.psql(db, "CREATE TABLE samples(test_id int4 NOT NULL, seq int4, v float8)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings, samples WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    _ = try c.psql(db, "BEGIN; INSERT INTO readings VALUES (1, 10, 0.5), (2, 20, 1.5); INSERT INTO readings VALUES (3, 10, 2.5); INSERT INTO samples VALUES (10, 1, 1), (20, 1, 2), (20, 1, 2), (20, 2, 3); COMMIT;");
    try expectEp(&c, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM readings WHERE test_id = 10", "1:0.5,3:2.5");
    try expectEp(&c, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM readings WHERE test_id = 20", "2:1.5");
    try expectEp(&c, "SELECT count(*) FROM samples WHERE test_id IN (10, 20)", "4");

    _ = try c.psql(db, "BEGIN; INSERT INTO readings VALUES (4, 10, 9); INSERT INTO readings VALUES (5, 30, 9); INSERT INTO samples VALUES (30, 1, 1); ROLLBACK;");
    try expectEp(&c, "SELECT count(*) FROM readings WHERE test_id IN (10, 30)", "2");
    try expectEp(&c, "SELECT count(*) FROM samples WHERE test_id = 30", "0");

    try cl.expect(c.psqlFails(db, "BEGIN; INSERT INTO readings VALUES (6, 20, 1); INSERT INTO readings VALUES (1, 10, 1); COMMIT;"), "a duplicate key inside a transaction did not fail", .{});
    try expectEp(&c, "SELECT count(*) FROM readings WHERE test_id IN (10, 20)", "3");

    const ret = try c.psqlRaw(db, "BEGIN; INSERT INTO readings VALUES (7, 20, 7.5) RETURNING id, v; COMMIT;");
    try cl.expect(std.mem.indexOf(u8, ret, " 7 | 7.5") != null and std.mem.indexOf(u8, ret, "INSERT 0 1") != null, "INSERT ... RETURNING on a partition table returned: {s}", .{ret});

    _ = try c.psql(db, "UPDATE readings SET v = v + 100 WHERE test_id = 10 AND id = 1");
    try expectEp(&c, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM readings WHERE test_id = 10", "1:100.5,3:2.5");
    const upd = try c.psqlRaw(db, "UPDATE readings SET v = 0 WHERE test_id IN (10, 20) AND id > 2 RETURNING id");
    try cl.expect(std.mem.indexOf(u8, upd, "UPDATE 2") != null, "UPDATE with IN over two files returned: {s}", .{upd});
    try expectEp(&c, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM readings WHERE test_id IN (10, 20)", "1:100.5,2:1.5,3:0.0,7:0.0");

    _ = try c.psql(db, "UPDATE readings SET test_id = 20, v = 5 WHERE test_id = 10 AND id = 3");
    try expectEp(&c, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM readings WHERE test_id = 10", "1:100.5");
    try expectEp(&c, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM readings WHERE test_id = 20", "2:1.5,3:5.0,7:0.0");

    _ = try c.psql(db, "BEGIN; UPDATE readings SET v = -1 WHERE test_id = 20; DELETE FROM readings WHERE test_id = 10; ROLLBACK;");
    try expectEp(&c, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM readings WHERE test_id IN (10, 20)", "1:100.5,2:1.5,3:5.0,7:0.0");

    const del = try c.psqlRaw(db, "DELETE FROM readings WHERE test_id = 20 AND id = 2");
    try cl.expect(std.mem.indexOf(u8, del, "DELETE 1") != null, "DELETE on the keyed partition table returned: {s}", .{del});
    try expectEp(&c, "SELECT string_agg(id::VARCHAR, ',' ORDER BY id) FROM readings WHERE test_id = 20", "3,7");

    _ = try c.psql(db, "BEGIN; DELETE FROM samples WHERE test_id = 20 AND seq = 1; UPDATE samples SET v = 50 WHERE test_id = 10; COMMIT;");
    try expectEp(&c, "SELECT string_agg(test_id || ':' || seq || ':' || v, ',' ORDER BY test_id, seq) FROM samples WHERE test_id IN (10, 20)", "10:1:50.0,20:2:3.0");
    _ = try c.psql(db, "UPDATE samples SET seq = 9 WHERE test_id = 20");
    try expectEp(&c, "SELECT string_agg(test_id || ':' || seq || ':' || v, ',' ORDER BY test_id, seq) FROM samples WHERE test_id IN (10, 20)", "10:1:50.0,20:9:3.0");

    try rejectedPg(&c, "UPDATE readings SET v = 0 WHERE id = 1", "needs WHERE test_id = constant");
    try rejectedPg(&c, "DELETE FROM samples WHERE seq = 1 OR test_id = 10", "needs WHERE test_id = constant");
    try rejectedPg(&c, "DELETE FROM readings", "needs WHERE test_id = constant");
    try expectEp(&c, "SELECT count(*) FROM readings WHERE test_id IN (10, 20)", "3");

    c.stop();
    const main = try c.path(try std.fmt.allocPrint(a, "{s}.duckdb", .{db}));
    try expectFile(&c, main, "SELECT (SELECT count(*) FROM readings) + (SELECT count(*) FROM samples)", "0");
    try expectFile(&c, try c.path("shards/test_10.duckdb"), "SELECT string_agg(id::VARCHAR, ',' ORDER BY id) FROM readings", "1");
    try expectFile(&c, try c.path("shards/test_20.duckdb"), "SELECT string_agg(id::VARCHAR, '-' ORDER BY id) FROM readings", "3-7");
    try expectFile(&c, try c.path("shards/test_20.duckdb"), "SELECT count(*) FROM readings WHERE test_id <> 20", "0");
    try expectFile(&c, try c.path("shards/test_10.duckdb"), "SELECT count(*) FROM samples", "1");
    try expectFile(&c, try c.path("shards/test_20.duckdb"), "SELECT count(*) FROM samples", "1");
    failed = false;
}

fn expectEp(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    const got = cl.Cluster.line(try c.query(sql), 2);
    try cl.expect(std.mem.eql(u8, got, want), "'{s}' gave '{s}', want '{s}'", .{ sql, got, want });
}

fn rejectedPg(c: *cl.Cluster, sql: []const u8, needle: []const u8) !void {
    const err = try c.psqlRejected(c.db_name, sql);
    try cl.expect(std.mem.indexOf(u8, err, needle) != null, "'{s}' rejected without '{s}': {s}", .{ sql, needle, err });
}

fn expectFile(c: *cl.Cluster, file: []const u8, sql: []const u8, want: []const u8) !void {
    const got = try c.duckdbCli(file, sql);
    try cl.expect(std.mem.eql(u8, got, want), "{s}: '{s}' gave '{s}', want '{s}'", .{ file, sql, got, want });
}
