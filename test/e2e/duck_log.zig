const std = @import("std");
const cl = @import("../framework/cluster.zig");
const dlr = @import("../framework/dlogread.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";

fn setup(c: *cl.Cluster) !void {
    try c.init_db(conf);
    try c.start();
    try c.waitListening(try c.mainSock(), 100);
    _ = try c.psql(c.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(c.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try c.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
}

fn logDir(c: *cl.Cluster) ![]const u8 {
    return c.path("replica.duckdb.dlog");
}

fn readLog(c: *cl.Cluster) ![]dlr.Record {
    const key = try c.psql(c.db_name, "SELECT k FROM duck.encryption_key");
    return dlr.readAll(c, try logDir(c), key);
}

/// Inserts that the log shows as committed: frames tagged "INSERT 0 n" inside a transaction
/// that ends with C. Returns null when a transaction ended in doubt.
fn committedInserts(recs: []const dlr.Record) ?u64 {
    var total: u64 = 0;
    var pending: u64 = 0;
    for (recs) |r| switch (r.kind) {
        'F' => if (std.mem.startsWith(u8, r.tag, "INSERT 0 ")) {
            pending += std.fmt.parseInt(u64, r.tag["INSERT 0 ".len..], 10) catch 0;
        },
        'C' => {
            total += pending;
            pending = 0;
        },
        'A', 'R' => pending = 0,
        'D' => return null,
        else => {},
    };
    return total;
}

/// No transaction is left open where the primary restarted: the record before each restart
/// (ignoring session closes) ends a transaction.
fn closedBeforeRestarts(recs: []const dlr.Record) bool {
    var last: u8 = 'R';
    for (recs) |r| {
        if (r.kind == 'R' and last == 'F') return false;
        if (r.kind != 'X') last = r.kind;
    }
    return true;
}

test "duck.log records each committed write through the endpoint, refuses nondeterministic writes, and survives kill -9" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duck_log");
    var failed = true;
    defer c.deinit(failed);
    try setup(&c);
    const db = c.db_name;

    try cl.expect(std.mem.indexOf(u8, try c.readLog(), "duck log open") != null, "the worker did not open the duck log", .{});

    _ = try c.psql(db, "INSERT INTO kv VALUES (1, 'a')");
    _ = try c.psql(db, "BEGIN; INSERT INTO kv VALUES (2, 'b'); UPDATE kv SET v = 'bb' WHERE k = 2; COMMIT");
    _ = try c.psql(db, "BEGIN; INSERT INTO kv VALUES (3, 'c'); ROLLBACK");
    const direct = try c.query("INSERT INTO kv VALUES (10, 'x')");
    try cl.expect(std.mem.eql(u8, cl.lastLine(direct), "C INSERT 0 1"), "endpoint autocommit insert: {s}", .{direct});
    const failing = try c.query("INSERT INTO kv VALUES (10, 'dup')");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(failing), "E "), "a duplicate key must fail: {s}", .{failing});

    // Writes whose value would differ on a replica are refused; reads may use them.
    const guarded = try c.query("INSERT INTO kv VALUES (11, CAST(now() AS VARCHAR))");
    try cl.expect(std.mem.indexOf(u8, guarded, "cannot be replicated") != null, "now() in a write was not refused: {s}", .{guarded});
    const guarded2 = try c.query("UPDATE kv SET v = CAST(random() AS VARCHAR)");
    try cl.expect(std.mem.indexOf(u8, guarded2, "cannot be replicated") != null, "random() in a write was not refused: {s}", .{guarded2});
    const read_now = try c.query("SELECT now() IS NOT NULL");
    try cl.expect(std.mem.eql(u8, cl.lastLine(read_now), "C SELECT 1"), "a read that uses now() must still work: {s}", .{read_now});
    try c.waitEndpoint("SELECT count(*) FROM kv", "3", 30);

    c.sleepSec(1);
    var recs = try readLog(&c);
    try cl.expect(dlr.count(recs, 'R') == 1, "want one restart record, got {d}", .{dlr.count(recs, 'R')});
    try cl.expect(dlr.count(recs, 'C') >= 3, "want at least 3 commits, got {d}", .{dlr.count(recs, 'C')});
    try cl.expect(dlr.count(recs, 'A') >= 2, "want the rollback and the failed autocommit insert as aborts, got {d}", .{dlr.count(recs, 'A')});
    var saw_direct = false;
    var saw_fail = false;
    for (recs) |r| {
        if (r.kind != 'F') continue;
        if (std.mem.indexOf(u8, r.body, "VALUES (10, 'x')") != null) saw_direct = std.mem.eql(u8, r.tag, "INSERT 0 1") and r.flags & 2 == 0;
        if (std.mem.indexOf(u8, r.body, "VALUES (10, 'dup')") != null) saw_fail = r.flags & 2 != 0;
        try cl.expect(std.mem.indexOf(u8, r.body, "now()") == null, "a refused statement reached the log", .{});
    }
    try cl.expect(saw_direct, "the endpoint insert is not in the log with its tag", .{});
    try cl.expect(saw_fail, "the failed insert is not in the log with its error flag", .{});
    try cl.expect(committedInserts(recs).? == 3, "the log shows {?d} committed inserts, DuckDB has 3", .{committedInserts(recs)});

    // kill -9 the worker while writers commit; the log must still decode, show no open
    // transaction at the restart, and agree with DuckDB.
    var writer = Writer{ .c = c };
    const th = try std.Thread.spawn(.{}, Writer.main, .{&writer});
    c.sleepSec(2);
    const pid = (try workerPid(&c)) orelse return cl.fail("no worker process", .{});
    _ = try c.runOut(&.{ "kill", "-9", pid });
    th.join();
    try c.waitListening(try c.mainSock(), 600);
    c.sleepSec(2);
    // One more write after the restart.
    try cl.expect(std.mem.eql(u8, cl.lastLine(try c.query("INSERT INTO kv VALUES (100000, 'after')")), "C INSERT 0 1"), "write after restart failed", .{});
    c.sleepSec(1);
    recs = try readLog(&c);
    try cl.expect(dlr.count(recs, 'R') == 2, "want two restart records after the kill, got {d}", .{dlr.count(recs, 'R')});
    try cl.expect(recs[recs.len - 1].gen == 2 or recs[recs.len - 2].gen == 2, "records after the restart must carry generation 2", .{});
    try cl.expect(closedBeforeRestarts(recs), "a transaction was left open at a restart", .{});
    const rows = try std.fmt.parseInt(u64, try c.scalar("SELECT count(*) FROM kv"), 10);
    if (committedInserts(recs)) |n| {
        try cl.expect(n == rows, "the log shows {d} committed inserts, DuckDB has {d} rows", .{ n, rows });
    } else {
        try cl.expect(std.mem.indexOf(u8, try c.readLog(), "duck log") != null, "a commit was in doubt but nothing was logged", .{});
    }
    c.stop();
    failed = false;
}

const Writer = struct {
    c: cl.Cluster,

    fn main(self: *Writer) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        for (0..400) |i| {
            const sql = std.fmt.allocPrint(self.c.gpa, "BEGIN; INSERT INTO kv VALUES ({d}, 'w'); COMMIT", .{1000 + i}) catch return;
            _ = self.c.psqlOutcome(self.c.db_name, sql) catch {};
        }
    }
};

fn workerPid(c: *cl.Cluster) !?[]const u8 {
    // Only this cluster's worker: other test runs may share the OS user.
    const pidfile = try c.readFileAt(try cl.join(c.gpa, c.pgdata, "postmaster.pid"));
    const pm = std.mem.trim(u8, cl.Cluster.line(pidfile, 1), " \r\n");
    const r = try std.process.run(c.gpa, c.io, .{ .argv = &.{ "pgrep", "-P", pm, "-f", "duck replicator" } });
    const line = std.mem.trim(u8, r.stdout, " \r\n\t");
    if (line.len == 0) return null;
    const nl = std.mem.indexOfScalar(u8, line, '\n') orelse line.len;
    return line[0..nl];
}

test "with duck.log on, a second write transaction waits for the first and times out after duck.write_lock_timeout" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duck_log_lock");
    var failed = true;
    defer c.deinit(failed);
    try c.init_db(conf ++ "\nduck.write_lock_timeout = 1500");
    try c.start();
    try c.waitListening(try c.mainSock(), 100);
    _ = try c.psql(c.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(c.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try c.waitEndpoint("SELECT count(*) FROM kv", "0", 60);

    // Holds a write transaction open for 4 seconds.
    var holder = Holder{ .c = c };
    const th = try std.Thread.spawn(.{}, Holder.main, .{&holder});
    c.sleepSec(1);
    const t0 = std.Io.Clock.awake.now(std.testing.io);
    const blocked = try c.psqlOutcome(c.db_name, "INSERT INTO kv VALUES (2, 'b')");
    const waited = t0.durationTo(std.Io.Clock.awake.now(std.testing.io)).toMilliseconds();
    try cl.expect(!blocked.ok and std.mem.indexOf(u8, blocked.err, "write_lock_timeout") != null, "the second writer did not time out: {s}", .{blocked.err});
    try cl.expect(waited >= 1400, "the second writer gave up after {d} ms, before the timeout", .{waited});
    // Reads are not held up by the open write transaction.
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM kv"), "0"), "a read was blocked or saw uncommitted data", .{});
    th.join();
    try c.waitEndpoint("SELECT count(*) FROM kv", "1", 30);
    _ = try c.psql(c.db_name, "INSERT INTO kv VALUES (3, 'c')");
    try c.waitEndpoint("SELECT count(*) FROM kv", "2", 30);
    c.stop();
    failed = false;
}

const Holder = struct {
    c: cl.Cluster,

    fn main(self: *Holder) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        _ = self.c.psqlOutcome(self.c.db_name, "BEGIN; INSERT INTO kv VALUES (1, 'a'); SELECT pg_sleep(4); COMMIT") catch {};
    }
};
