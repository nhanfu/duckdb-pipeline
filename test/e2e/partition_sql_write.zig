const std = @import("std");
const cl = @import("../framework/cluster.zig");

const p1: u16 = 9611;
const p2: u16 = 9612;

test "INSERT into a partition table through the endpoint routes by test_id for both writer modes, and unsupported statements are rejected" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_sql_write");
    var failed = true;
    defer c.deinit(failed);

    const db1 = c.db_name;
    const db2 = try std.fmt.allocPrint(a, "{s}_app", .{db1});
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender only=on listen=127.0.0.1:{d}
        \\db={s} tables=readings:appender only=on listen=127.0.0.1:{d}
        \\partition db={s} name=tests1 key=test_id file=tests_ins/test_{{key}}.duckdb max-open-files=2 writer=insert
        \\partition db={s} name=tests2 key=test_id file=tests_app/test_{{key}}.duckdb max-open-files=2 writer=appender
        \\table db={s} name=readings write=partition:tests1>appender read=partition:tests1
        \\table db={s} name=readings write=partition:tests2>appender read=partition:tests2
        \\
    , .{ db1, p1, db2, p2, db1, db2, db1, db2 }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s}", .{db2}));
    c.sleepSec(3);

    try checkCase(&c, db1, p1, "writer=insert");
    try checkCase(&c, db2, p2, "writer=appender");
    c.stop();
    try checkFiles(&c, db1, "tests_ins", "writer=insert");
    try checkFiles(&c, db2, "tests_app", "writer=appender");
    failed = false;
}

fn checkCase(c: *cl.Cluster, db: []const u8, port: u16, mode: []const u8) !void {
    const a = c.gpa;
    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v float8)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = cl.Cluster.line(c.queryAt(port, cl.token, "SELECT lsn FROM _meta") catch "", 2);
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "{s}: replicator did not finish the snapshot", .{mode});

    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 1, 0.5), (1, 2, 1.5), (2, 1, 2.5)");
    _ = try c.psql(db, "INSERT INTO readings SELECT t, s, s * 0.5 FROM generate_series(1, 3) AS a(t), generate_series(10, 109) AS b(s)");
    const ins = try c.queryAt(port, cl.token, "INSERT INTO readings (seq, test_id) VALUES (500, 3)");
    try cl.expect(std.mem.startsWith(u8, ins, "C INSERT 0 1"), "{s}: INSERT through the endpoint failed: {s}", .{ mode, ins });

    try expectRow(c, port, "SELECT count(*), sum(seq) FROM readings WHERE test_id = 1", "102\t5953", mode);
    try expectRow(c, port, "SELECT count(*), sum(seq) FROM readings WHERE test_id = 2", "101\t5951", mode);
    try expectRow(c, port, "SELECT count(*), sum(seq), count(v) FROM readings WHERE test_id = 3", "101\t6450\t100", mode);
    try expectRow(c, port, "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3)", "304", mode);

    try rejectedPg(c, db, "UPDATE readings SET v = 0 WHERE test_id = 1", "partition: ", mode);
    try rejectedPg(c, db, "DELETE FROM readings WHERE test_id = 1", "partition: ", mode);
    try rejectedPg(c, db, "INSERT INTO readings VALUES (1, 900, 0) RETURNING seq", "RETURNING", mode);
    const begin_err = try c.psqlRejected(db, "BEGIN; INSERT INTO readings VALUES (1, 901, 0); COMMIT;");
    try cl.expect(std.mem.indexOf(u8, begin_err, "partition: ") != null and std.mem.indexOf(u8, begin_err, "BEGIN") != null, "{s}: INSERT inside BEGIN rejected for the wrong reason: {s}", .{ mode, begin_err });

    try rejectedEp(c, port, "INSERT INTO readings VALUES (1, 902, 0) RETURNING seq", mode);
    try rejectedEp(c, port, "INSERT INTO readings VALUES (NULL, 903, 0)", mode);
    try rejectedEp(c, port, "INSERT INTO readings VALUES (1, 904, 0) ON CONFLICT DO NOTHING", mode);
    try rejectedEp(c, port, "INSERT INTO readings DEFAULT VALUES", mode);
    try rejectedEp(c, port, "UPDATE readings SET v = 1 WHERE test_id = 1", mode);
    try rejectedEp(c, port, "DELETE FROM readings WHERE test_id = 1", mode);
    try rejectedEp(c, port, "INSERT INTO readings VALUES (1, 905)", mode);
    try expectRow(c, port, "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3)", "304", mode);

    _ = try c.psql(db, "ALTER TABLE readings ADD COLUMN note text");
    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 1000, 1, 'new'), (4, 1, 1, 'four')");
    try expectRow(c, port, "SELECT count(*), count(note) FROM readings WHERE test_id = 1", "103\t1", mode);
    try expectRow(c, port, "SELECT count(*), max(note) FROM readings WHERE test_id = 4", "1\tfour", mode);
    try expectRow(c, port, "SELECT count(*) FROM readings WHERE test_id = 2 AND note IS NULL", "101", mode);

    _ = try c.psql(db, "ALTER TABLE readings ADD COLUMN ts timestamptz");
    _ = try c.psql(db, "INSERT INTO readings VALUES (5, 1, 0.125, 'it''s', timestamptz '2026-12-09 01:02:03.456+00')");
    try expectRow(c, port, "SELECT epoch_us(ts), v, note FROM readings WHERE test_id = 5", "1796778123456000\t0.125\tit's", mode);
    try expectRow(c, port, "SELECT sum(v) FROM readings WHERE test_id = 1", "2978.0", mode);
}

fn expectRow(c: *cl.Cluster, port: u16, sql: []const u8, want: []const u8, mode: []const u8) !void {
    const got = cl.Cluster.line(try c.queryAt(port, cl.token, sql), 2);
    try cl.expect(std.mem.eql(u8, got, want), "{s}: '{s}' gave '{s}', want '{s}'", .{ mode, sql, got, want });
}

fn rejectedPg(c: *cl.Cluster, db: []const u8, sql: []const u8, needle: []const u8, mode: []const u8) !void {
    const err = try c.psqlRejected(db, sql);
    try cl.expect(std.mem.indexOf(u8, err, needle) != null, "{s}: '{s}' rejected without '{s}': {s}", .{ mode, sql, needle, err });
}

fn rejectedEp(c: *cl.Cluster, port: u16, sql: []const u8, mode: []const u8) !void {
    const got = try c.queryAt(port, cl.token, sql);
    try cl.expect(std.mem.startsWith(u8, got, "E partition: "), "{s}: '{s}' must be rejected, got '{s}'", .{ mode, sql, got });
}

fn checkFiles(c: *cl.Cluster, db: []const u8, dir: []const u8, mode: []const u8) !void {
    const a = c.gpa;
    for ([_]usize{ 1, 2, 3, 4 }) |t| {
        const f = try c.path(try std.fmt.allocPrint(a, "{s}/test_{d}.duckdb", .{ dir, t }));
        try cl.expect(c.fileExists(f), "{s}: test {d} file missing", .{ mode, t });
    }
    try fileExpect(c, dir, 1, "SELECT count(*) FROM readings", "103", mode);
    try fileExpect(c, dir, 2, "SELECT count(*) FROM readings", "101", mode);
    try fileExpect(c, dir, 3, "SELECT count(*) FROM readings", "101", mode);
    try fileExpect(c, dir, 3, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'readings' AND column_name = 'note'", "1", mode);
    try fileExpect(c, dir, 2, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'readings' AND column_name = 'note'", "1", mode);
    try fileExpect(c, dir, 2, "SELECT lsn FROM _meta", "0", mode);
    try fileExpect(c, dir, 2, "SELECT count(*) FROM readings WHERE test_id <> 2", "0", mode);
    const main = try c.path(try std.fmt.allocPrint(a, "{s}.duckdb", .{db}));
    const main_rows = try c.duckdbCli(main, "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, main_rows, "0"), "{s}: main DuckDB holds partition rows: {s}", .{ mode, main_rows });
}

fn fileExpect(c: *cl.Cluster, dir: []const u8, t: usize, sql: []const u8, want: []const u8, mode: []const u8) !void {
    const f = try c.path(try std.fmt.allocPrint(c.gpa, "{s}/test_{d}.duckdb", .{ dir, t }));
    const got = try c.duckdbCli(f, sql);
    try cl.expect(std.mem.eql(u8, got, want), "{s}: test {d}: '{s}' gave {s}, want {s}", .{ mode, t, sql, got, want });
}
