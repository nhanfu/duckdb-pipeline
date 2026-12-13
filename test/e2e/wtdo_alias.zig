const std = @import("std");
const cl = @import("../framework/cluster.zig");

const deprecated = "duck.duckdb_only is deprecated; use duck.wtdo";

test "duck.duckdb_only still turns on wtdo, warns once at startup and once per reload, and stays hidden from SHOW ALL" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "wtdo_alias");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'kv:sql'\nduck.duckdb_only = on\nduck.database = 'duck_test'");
    try c.start();
    try c.waitListening(try c.mainSock(), 100);
    const db = c.db_name;

    try cl.expect(count(try c.readLog(), deprecated) == 1, "want exactly one deprecation warning after startup, got {d}", .{count(try c.readLog(), deprecated)});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.wtdo"), "on"), "SHOW duck.wtdo does not report the value in use", .{});
    const all = try c.psql(db, "SHOW ALL");
    try cl.expect(std.mem.indexOf(u8, all, "duck.duckdb_only") == null, "SHOW ALL lists the deprecated duck.duckdb_only", .{});
    try cl.expect(std.mem.indexOf(u8, all, "duck.wtdo") != null, "SHOW ALL does not list duck.wtdo", .{});

    _ = try c.psql(db, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try c.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    try cl.expect(std.mem.indexOf(u8, try c.readLog(), "treated as appender") == null, "the replicator did not see wtdo turned on by duck.duckdb_only", .{});
    _ = try c.psql(db, "INSERT INTO kv VALUES (1, 'a')");
    try cl.expect(std.mem.eql(u8, cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM kv")), "0"), "Postgres accepted a write although duck.duckdb_only = on", .{});
    try c.waitEndpoint("SELECT count(*) FROM kv", "1", 60);

    // duck.wtdo = off does not turn wtdo off while the old name is still on.
    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.wtdo = off");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(count(try c.readLog(), deprecated) == 2, "want one more deprecation warning after the reload, got {d} in total", .{count(try c.readLog(), deprecated)});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.wtdo"), "on"), "wtdo turned off although duck.duckdb_only is still on", .{});

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = off");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(count(try c.readLog(), deprecated) == 2, "a reload with duck.duckdb_only = off still warned, {d} warnings in total", .{count(try c.readLog(), deprecated)});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.wtdo"), "off"), "wtdo did not turn off with both names off", .{});
    c.stop();
    failed = false;
}

test "only= in duck.databases_file works like wtdo=, and a line that gives both with different values is refused" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "wtdo_alias_file");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=orders:appender,events:appender,notes:appender,logs:appender only=off
        \\db=duck_ghost tables=items:appender wtdo=on only=off
        \\table db={s} name=events only=on
        \\table db={s} name=notes wtdo=on only=on
        \\table db={s} name=logs wtdo=on only=off
        \\
    , .{ db, db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    try c.waitListening(c.ep, 100);

    const log = try c.readLog();
    try expectLog(log, "line 2 of duck.databases_file is invalid; skipping");
    try expectLog(log, "line 5 of duck.databases_file (table) is invalid: wtdo= and its older name only= disagree; skipping");
    try expectLog(log, "table events of db duck_test is wtdo (wtdo=on)");
    try expectLog(log, "table notes of db duck_test is wtdo (wtdo=on)");
    try cl.expect(std.mem.indexOf(u8, log, "table logs of db duck_test is wtdo") == null, "logs became wtdo from a line whose wtdo= and only= disagree", .{});
    try cl.expect(std.mem.indexOf(u8, log, deprecated) == null, "a deprecation warning for the GUC appeared although duck.duckdb_only is not set", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.wtdo"), "off"), "duck.wtdo must stay off", .{});

    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8)");
    _ = try c.psql(db, "CREATE TABLE events(id bigint PRIMARY KEY, kind text)");
    _ = try c.psql(db, "CREATE TABLE notes(id bigint PRIMARY KEY, body text)");
    _ = try c.psql(db, "CREATE TABLE logs(id bigint PRIMARY KEY, line text)");
    try c.waitEndpoint("SELECT count(*) FROM events", "0", 30);
    try c.waitEndpoint("SELECT count(*) FROM notes", "0", 30);
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE orders, events, notes, logs", .{db}));
    try waitSnapshot(&c);

    _ = try c.psql(db, "INSERT INTO events VALUES (1, 'a'), (2, 'b')");
    _ = try c.psql(db, "INSERT INTO notes VALUES (1, 'x')");
    _ = try c.psql(db, "INSERT INTO logs VALUES (1, 'pg')");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events"), "2"), "INSERT into the table with only=on did not reach DuckDB", .{});
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM notes"), "1"), "INSERT into the table with wtdo=on did not reach DuckDB", .{});
    try expectPg(&c, "SELECT count(*) FROM events", "0", "Postgres got rows of the table with only=on");
    try expectPg(&c, "SELECT count(*) FROM notes", "0", "Postgres got rows of the table with wtdo=on");
    try expectPg(&c, "SELECT count(*) FROM logs", "1", "the table from the refused line did not write to Postgres");
    c.stop();
    failed = false;
}

fn count(haystack: []const u8, needle: []const u8) usize {
    return std.mem.count(u8, haystack, needle);
}

fn expectLog(log: []const u8, needle: []const u8) !void {
    try cl.expect(std.mem.indexOf(u8, log, needle) != null, "log line missing: {s}", .{needle});
}

fn waitSnapshot(c: *cl.Cluster) !void {
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) return;
        c.sleepSec(1);
    }
    return cl.fail("replicator did not finish the snapshot (lsn '{s}')", .{lsn});
}

fn expectPg(c: *cl.Cluster, sql: []const u8, want: []const u8, what: []const u8) !void {
    const got = cl.lastLine(try c.psql(c.db_name, try std.fmt.allocPrint(c.gpa, "SET duck.route_reads = off; {s}", .{sql})));
    try cl.expect(std.mem.eql(u8, got, want), "{s}: got {s}, want {s}", .{ what, got, want });
}
