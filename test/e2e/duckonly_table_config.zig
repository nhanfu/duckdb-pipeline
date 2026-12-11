const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "invalid per-table only= options are skipped with a clear warning, and only=on also works on a partition table" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckonly_table_config");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=orders:appender,events:appender,logs:appender,readings:appender only=off
        \\partition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb
        \\table db={s} name=events only=maybe
        \\table db={s} name=ghost only=on
        \\table db={s} name=logs
        \\table db={s} name=logs only=on mode=fast
        \\table db={s} name=readings write=partition:tests>appender read=partition:tests only=on
        \\
    , .{ db, db, db, db, db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    try c.waitListening(c.ep, 100);

    const log = try c.readLog();
    try expectLog(log, "line 3 of duck.databases_file (table) is invalid: only= must be on or off; skipping");
    try expectLog(log, "table ghost of db duck_test has an invalid configuration (the table is not in tables= of its db); skipping");
    try expectLog(log, "line 5 of duck.databases_file (table) is invalid: write= or only= is required; skipping");
    try expectLog(log, "line 6 of duck.databases_file (table) is invalid: unknown option; skipping");
    try expectLog(log, "table readings of db duck_test is DuckDB-only (only=on)");
    try cl.expect(std.mem.indexOf(u8, log, "table events of db duck_test is DuckDB-only") == null, "events became DuckDB-only from an invalid line", .{});

    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8)");
    _ = try c.psql(db, "CREATE TABLE events(id bigint PRIMARY KEY, kind text)");
    _ = try c.psql(db, "CREATE TABLE logs(id bigint PRIMARY KEY, msg text)");
    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v float8)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE orders, events, logs", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    _ = try c.psql(db, "INSERT INTO events VALUES (1, 'pg'), (2, 'pg')");
    _ = try c.psql(db, "INSERT INTO logs VALUES (1, 'pg')");
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM events"), "2"), "events with an invalid only= did not write to Postgres", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM logs"), "1"), "logs with an invalid table line did not write to Postgres", .{});
    try c.waitEndpoint("SELECT count(*) FROM events", "2", 60);
    try c.waitEndpoint("SELECT count(*) FROM logs", "1", 60);

    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 1, 0.5), (1, 2, 1.5), (2, 1, 2.5)");
    _ = try c.psql(db, "ALTER TABLE readings ADD COLUMN note text");
    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 3, 3.5, 'n')");
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM readings"), "0"), "the DuckDB-only partition table wrote to Postgres", .{});
    const r1 = try c.query("SELECT count(*), count(note) FROM readings WHERE test_id = 1");
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(r1, 2), "3\t1"), "partition test_id = 1 returned {s}", .{r1});
    const r2 = try c.query("SELECT count(*), sum(v) FROM readings WHERE test_id = 2");
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(r2, 2), "1\t2.5"), "partition test_id = 2 returned {s}", .{r2});
    const upd = try c.psqlOutcome(db, "UPDATE readings SET v = 0 WHERE seq = 1");
    try cl.expect(!upd.ok and std.mem.indexOf(u8, upd.err, "needs WHERE test_id = constant") != null, "UPDATE on the DuckDB-only partition table without the key was not rejected: {s}", .{upd.err});

    c.stop();
    try cl.expect(c.fileExists(try std.fmt.allocPrint(a, "{s}/tests/test_1.duckdb", .{c.work})), "partition file test_1 is missing", .{});
    try cl.expect(c.fileExists(try std.fmt.allocPrint(a, "{s}/tests/test_2.duckdb", .{c.work})), "partition file test_2 is missing", .{});
    const notes = try c.duckdbCli(try std.fmt.allocPrint(a, "{s}/tests/test_1.duckdb", .{c.work}), "SELECT count(*), count(note) FROM readings");
    try cl.expect(std.mem.eql(u8, notes, "3,1"), "partition file test_1 has '{s}'", .{notes});
    failed = false;
}

fn expectLog(log: []const u8, needle: []const u8) !void {
    try cl.expect(std.mem.indexOf(u8, log, needle) != null, "log does not contain '{s}'", .{needle});
}
