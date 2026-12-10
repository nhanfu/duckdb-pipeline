const std = @import("std");
const cl = @import("../framework/cluster.zig");

const port: u16 = 9606;
const tests = 6;
const points = 3000;
const batch = 250;

const Writer = struct {
    c: cl.Cluster,
    tid: i32,
    err: ?anyerror = null,

    fn main(self: *Writer) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        self.run() catch |e| {
            self.err = e;
        };
    }

    fn run(self: *Writer) !void {
        const a = self.c.gpa;
        const db = self.c.db_name;
        var b: usize = 0;
        while (b < points) : (b += batch) {
            const sql = try std.fmt.allocPrint(a, "INSERT INTO iv_basic_table SELECT {d}, (g % 8) + 1, g, g * 0.01, g * 0.001, timestamptz '2026-12-09 00:00:00+00' + g * interval '1 second' FROM generate_series({d}, {d}) g", .{ self.tid, b + 1, b + batch });
            _ = try self.c.psql(db, sql);
        }
        _ = try self.c.psql(db, try std.fmt.allocPrint(a, "UPDATE testlist_table SET status = 'done' WHERE test_id = {d}", .{self.tid}));
    }
};

test "DAS-style flow: parallel writers into partition files, endpoint reads match Postgres per test and in IN lists" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "das_flow");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    c.ep_port = port;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=testlist_table:appender,iv_basic_table:appender listen=127.0.0.1:{d}
        \\partition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb max-open-files=4
        \\table db={s} name=iv_basic_table write=partition:tests>appender read=partition:tests
        \\
    , .{ db, port, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE testlist_table(test_id int4 PRIMARY KEY, status text NOT NULL)");
    _ = try c.psql(db, "CREATE TABLE iv_basic_table(test_id int4 NOT NULL, channel int2 NOT NULL, point int4 NOT NULL, voltage float8, current float8, ts timestamptz)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE testlist_table, iv_basic_table", .{db}));
    for (1..tests + 1) |t| {
        _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO testlist_table VALUES ({d}, 'running')", .{100 + t}));
    }

    var writers: [tests]Writer = undefined;
    var threads: [tests]std.Thread = undefined;
    for (0..tests) |i| {
        writers[i] = .{ .c = c, .tid = @intCast(101 + i) };
        threads[i] = try std.Thread.spawn(.{}, Writer.main, .{&writers[i]});
    }
    for (threads) |t| t.join();
    for (writers) |w| {
        if (w.err) |e| return cl.fail("writer for test {d} failed: {s}", .{ w.tid, @errorName(e) });
    }

    try c.waitFlush();

    for (0..tests) |i| {
        const id = 101 + i;
        const want = try c.psql(db, try std.fmt.allocPrint(a, "SELECT count(*) || ' ' || sum(point) || ' ' || round(sum(voltage)) FROM iv_basic_table WHERE test_id = {d}", .{id}));
        const got_raw = try c.query(try std.fmt.allocPrint(a, "SELECT count(*), sum(point), CAST(round(sum(voltage)) AS BIGINT) FROM iv_basic_table WHERE test_id = {d}", .{id}));
        const got = try std.mem.replaceOwned(u8, a, cl.Cluster.line(got_raw, 2), "\t", " ");
        try cl.expect(std.mem.eql(u8, got, want), "test {d}: endpoint [{s}] differs from Postgres [{s}]", .{ id, got, want });
    }

    const in_want = try c.psql(db, "SELECT count(*) FROM iv_basic_table WHERE test_id IN (101, 102, 103, 104, 105, 106)");
    const in_got = cl.Cluster.line(try c.query("SELECT count(*) FROM iv_basic_table WHERE test_id IN (101, 102, 103, 104, 105, 106)"), 2);
    try cl.expect(std.mem.eql(u8, in_got, in_want), "IN over all tests: endpoint {s}, Postgres {s}", .{ in_got, in_want });

    const done = try c.scalar("SELECT count(*) FROM testlist_table WHERE status = 'done'");
    try cl.expect(std.mem.eql(u8, done, "6"), "testlist_table has {s} done tests, want 6", .{done});
    c.stop();
    failed = false;
}
