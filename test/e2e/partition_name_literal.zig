const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "the endpoint rejects only statements that touch a partition table, not names or literals that look like one" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_name_literal");
    var failed = true;
    defer c.deinit(failed);

    const db1 = c.db_name;
    const db2 = try std.fmt.allocPrint(a, "{s}_off", .{db1});
    const p1: u16 = 9613;
    const p2: u16 = 9614;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=notes:sql,results:appender only=on listen=127.0.0.1:{d}
        \\db={s} tables=notes:appender,results:appender only=off listen=127.0.0.1:{d}
        \\partition db={s} name=res1 key=test_id file=res1/test_{{key}}.duckdb max-open-files=2 writer=insert
        \\partition db={s} name=res2 key=test_id file=res2/test_{{key}}.duckdb max-open-files=2
        \\table db={s} name=results write=partition:res1>appender read=partition:res1
        \\table db={s} name=results write=partition:res2>appender read=partition:res2
        \\
    , .{ db1, p1, db2, p2, db1, db2, db1, db2 }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s}", .{db2}));
    c.sleepSec(3);

    try setupDb(&c, a, db1, p1);
    try setupDb(&c, a, db2, p2);
    try checkDb(&c, db1, p1);
    try checkDb(&c, db2, p2);
    try rejected(&c, p2, "INSERT INTO results VALUES (1, 1)", db2);
    c.stop();
    failed = false;
}

fn setupDb(c: *cl.Cluster, a: std.mem.Allocator, db: []const u8, port: u16) !void {
    _ = try c.psql(db, "CREATE TABLE notes(id int PRIMARY KEY, body text, results int)");
    _ = try c.psql(db, "CREATE TABLE results(test_id int4 NOT NULL, seq int4 NOT NULL)");
    _ = try c.psql(db, try std.fmt.allocPrint(c.gpa, "CREATE PUBLICATION duck_{s}_pub FOR TABLE notes, results WITH (publish = 'insert')", .{db}));
    var ready = false;
    for (0..60) |_| {
        const lsn = cl.Cluster.line(c.queryAt(port, cl.token, "SELECT lsn FROM _meta") catch "", 2);
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) {
            ready = true;
            break;
        }
        c.sleepSec(1);
    }
    try cl.expect(ready, "{s}: replicator did not finish the snapshot", .{db});
    try ok(c, port, "INSERT INTO notes VALUES (1, 'a', 0)", a, db);
}

fn checkDb(c: *cl.Cluster, db: []const u8, port: u16) !void {
    const a = c.gpa;
    try ok(c, port, "UPDATE notes SET body = 'results' WHERE id = 1", a, db);
    const body = cl.Cluster.line(try c.queryAt(port, cl.token, "SELECT body FROM notes WHERE id = 1"), 2);
    try cl.expect(std.mem.eql(u8, body, "results"), "{s}: UPDATE did not write", .{db});
    try ok(c, port, "INSERT INTO notes VALUES (2, 'from results', 0)", a, db);
    try ok(c, port, "UPDATE notes SET results = 5 WHERE id = 1", a, db);
    try ok(c, port, "INSERT INTO notes (id, body, results) VALUES (3, 'x', 1)", a, db);
    try ok(c, port, "DELETE FROM notes WHERE body = 'results' AND results = 5", a, db);
    const count = cl.Cluster.line(try c.queryAt(port, cl.token, "SELECT count(*) FROM notes"), 2);
    try cl.expect(std.mem.eql(u8, count, "2"), "{s}: notes row count {s}", .{ db, count });
    const max = cl.Cluster.line(try c.queryAt(port, cl.token, "SELECT max(results) FROM notes"), 2);
    try cl.expect(std.mem.eql(u8, max, "1"), "{s}: reading column results gave {s}", .{ db, max });
    try rejected(c, port, "UPDATE results SET seq = 1 WHERE test_id = 1", db);
    try rejected(c, port, "DELETE FROM results WHERE test_id = 1", db);
    try rejected(c, port, "INSERT INTO notes SELECT seq, 'x', 0 FROM results WHERE test_id = 1", db);
    try rejected(c, port, "UPDATE notes SET body = 'y' FROM results WHERE notes.id = results.seq", db);
}

fn ok(c: *cl.Cluster, port: u16, sql: []const u8, a: std.mem.Allocator, db: []const u8) !void {
    _ = a;
    const got = try c.queryAt(port, cl.token, sql);
    const first = cl.Cluster.line(got, 1);
    if (!(std.mem.startsWith(u8, first, "C ") or std.mem.startsWith(u8, first, "T")))
        return cl.fail("{s}: '{s}' was rejected: '{s}'", .{ db, sql, got });
}

fn rejected(c: *cl.Cluster, port: u16, sql: []const u8, db: []const u8) !void {
    const got = try c.queryAt(port, cl.token, sql);
    const last = cl.lastLine(got);
    if (!std.mem.startsWith(u8, last, "E partition: "))
        return cl.fail("{s}: '{s}' must be rejected, got '{s}'", .{ db, sql, last });
}
