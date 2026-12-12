const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "binary COPY of 25000 rows into a partition table spans several batches and every file holds exactly its own rows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_partition_batches");
    const p1 = try c.dbSock(c.db_name);
    c.ep = p1;
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=readings:appender only=on\npartition db={s} name=tests2 key=test_id file=tests/test_{{key}}.duckdb max-open-files=2 writer=appender\ntable db={s} name=readings write=partition:tests2>appender read=partition:tests2\n", .{ db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v float8, note text)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    const bin = try c.path("batches.bin");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT (1 + g % 2)::int4 AS test_id, g::int4 AS seq, (g * 0.5)::float8 AS v, 'n' || g AS note FROM generate_series(1, 25000) g) TO '{s}' (FORMAT binary)", .{bin}));
    const tag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT binary)", .{bin}));
    try cl.expect(std.mem.eql(u8, tag, "COPY 25000"), "25000-row binary COPY tag was '{s}'", .{tag});

    const ep1 = try c.query("SELECT count(*), sum(seq) FROM readings WHERE test_id = 1");
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(ep1, 2), "12500\t156262500"), "test 1 gave '{s}'", .{cl.Cluster.line(ep1, 2)});
    const ep2 = try c.query("SELECT count(*), sum(seq) FROM readings WHERE test_id = 2");
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(ep2, 2), "12500\t156250000"), "test 2 gave '{s}'", .{cl.Cluster.line(ep2, 2)});
    const leftover = try std.fmt.allocPrint(a, "SELECT count(*) FROM glob('{s}/duck_copy_*')", .{c.work});
    const left = try c.duckdbCli(":memory:", leftover);
    try cl.expect(std.mem.eql(u8, left, "0"), "COPY left {s} temporary files in the data directory", .{left});

    const bad = try c.path("bad.bin");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT CASE WHEN g = 15000 THEN NULL ELSE 1 END::int4 AS test_id, g::int4 AS seq, 0.5::float8 AS v, 'x' AS note FROM generate_series(1, 20000) g) TO '{s}' (FORMAT binary)", .{bad}));
    const script = try c.writeWork("bad_copy.sql", try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT binary)\n", .{bad}));
    const r = try c.psqlFileOutcome(db, script);
    try cl.expect(!r.ok and std.mem.indexOf(u8, r.err, "no partition of relation \"readings\" found for row") != null, "COPY with a NULL key was not rejected: {s}", .{r.err});
    const after = try c.query("SELECT count(*), sum(seq) FROM readings WHERE test_id = 1");
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(after, 2), "12500\t156262500"), "rejected COPY changed test 1: '{s}'", .{cl.Cluster.line(after, 2)});
    const left_bad = try c.duckdbCli(":memory:", leftover);
    try cl.expect(std.mem.eql(u8, left_bad, "0"), "rejected COPY left {s} temporary files in the data directory", .{left_bad});

    c.stop();
    const f1 = try c.duckdbCli(try c.path("tests/test_1.duckdb"), "SELECT count(*) FROM readings");
    const f2 = try c.duckdbCli(try c.path("tests/test_2.duckdb"), "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, f1, "12500"), "file test 1 has {s} rows, want 12500", .{f1});
    try cl.expect(std.mem.eql(u8, f2, "12500"), "file test 2 has {s} rows, want 12500", .{f2});
    const other = try c.duckdbCli(try c.path("tests/test_2.duckdb"), "SELECT count(*) FROM readings WHERE test_id <> 2");
    try cl.expect(std.mem.eql(u8, other, "0"), "file test 2 holds rows of other tests: {s}", .{other});
    failed = false;
}
