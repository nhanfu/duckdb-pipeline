const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";
const checksum = "SELECT count(*) || ':' || coalesce(md5(string_agg(k::VARCHAR || '=' || v, ',' ORDER BY k)), '') FROM kv";

fn endpointValue(c: *cl.Cluster, sql: []const u8) []const u8 {
    return cl.Cluster.line(c.query(sql) catch "", 2);
}

/// Waits until the standby's DuckDB file holds what the primary's holds.
fn waitConverged(p: *cl.Cluster, s: *cl.Cluster, timeout_s: usize) !void {
    var want: []const u8 = "";
    var got: []const u8 = "";
    for (0..timeout_s * 10) |_| {
        want = endpointValue(p, checksum);
        got = endpointValue(s, checksum);
        if (want.len > 0 and std.mem.eql(u8, want, got)) return;
        p.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("the standby did not catch up: primary {s}, standby {s}", .{ want, got });
}

fn countOf(hay: []const u8, needle: []const u8) usize {
    return std.mem.count(u8, hay, needle);
}

fn workerPid(c: *cl.Cluster) !?[]const u8 {
    const pidfile = try c.readFileAt(try cl.join(c.gpa, c.pgdata, "postmaster.pid"));
    const pm = std.mem.trim(u8, cl.Cluster.line(pidfile, 1), " \r\n");
    const r = try std.process.run(c.gpa, c.io, .{ .argv = &.{ "pgrep", "-P", pm, "-f", "duck replicator" } });
    const line = std.mem.trim(u8, r.stdout, " \r\n\t");
    if (line.len == 0) return null;
    const nl = std.mem.indexOfScalar(u8, line, '\n') orelse line.len;
    return line[0..nl];
}

test "a hot standby copies a snapshot, replays the duck log, refuses writes, and survives restarts" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_s");
    var failed = true;
    defer {
        s.deinit(failed);
        p.deinit(failed);
    }
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    _ = try p.psql(p.db_name, "INSERT INTO kv SELECT i, 'seed' || i FROM generate_series(1, 500) AS t(i)");
    try p.waitEndpoint("SELECT count(*) FROM kv", "500", 30);

    // The standby copies a snapshot and then follows the log.
    try s.startStandby(&p, "duck.route_reads = on");
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 60);
    try cl.expect(countOf(try s.readLog(), "copied a snapshot") == 1, "want one snapshot copy", .{});

    // Every kind of logged change arrives.
    _ = try p.psql(p.db_name, "INSERT INTO kv VALUES (1001, 'a')");
    _ = try p.psql(p.db_name, "BEGIN; INSERT INTO kv VALUES (1002, 'b'); UPDATE kv SET v = 'bb' WHERE k = 1002; DELETE FROM kv WHERE k = 1; COMMIT");
    _ = try p.psql(p.db_name, "BEGIN; INSERT INTO kv VALUES (1003, 'rolled back'); ROLLBACK");
    _ = try p.query("INSERT INTO kv VALUES (1004, 'endpoint')");
    const dup = try p.query("INSERT INTO kv VALUES (1004, 'dup')");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(dup), "E "), "a duplicate key must fail: {s}", .{dup});
    _ = try p.psql(p.db_name, "UPDATE kv SET v = v || '!' WHERE k BETWEEN 100 AND 199");
    try waitConverged(&p, &s, 30);
    try cl.expect(std.mem.eql(u8, endpointValue(&s, "SELECT v FROM kv WHERE k = 1002"), "bb"), "the standby lost the update", .{});
    try cl.expect(std.mem.eql(u8, endpointValue(&s, "SELECT count(*) FROM kv WHERE k = 1003"), "0"), "the standby kept a rolled back row", .{});

    // The standby answers reads and refuses writes, on its endpoint and through Postgres.
    const w = try s.query("INSERT INTO kv VALUES (5000, 'x')");
    try cl.expect(std.mem.indexOf(u8, w, "read-only replica") != null, "the standby endpoint took a write: {s}", .{w});
    const set = try s.query("SET threads = 2");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(set), "C "), "the standby refused a session setting: {s}", .{set});
    const pgw = try s.psqlOutcome(s.db_name, "INSERT INTO kv VALUES (5001, 'x')");
    try cl.expect(!pgw.ok, "the standby took a write through Postgres", .{});
    try cl.expect(std.mem.eql(u8, try s.psql(s.db_name, "SELECT count(*) FROM kv WHERE k > 1000"), "3"), "a read through the standby's Postgres did not see DuckDB", .{});

    // Status on both sides.
    const pst = try p.psql(p.db_name, "SELECT duck.replication_status()");
    try cl.expect(std.mem.indexOf(u8, pst, "\"role\":\"primary\"") != null and std.mem.indexOf(u8, pst, "\"replicas\":[{") != null, "primary status: {s}", .{pst});
    const sst = try s.psql(s.db_name, "SELECT duck.replication_status()");
    try cl.expect(std.mem.indexOf(u8, sst, "\"role\":\"replica\"") != null, "standby status: {s}", .{sst});

    // A clean restart of the standby resumes from its own log, with no new snapshot.
    s.stop();
    _ = try p.psql(p.db_name, "INSERT INTO kv SELECT i, 'while down' FROM generate_series(2000, 2099) AS t(i)");
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 60);
    try cl.expect(countOf(try s.readLog(), "copied a snapshot") == 1, "a clean restart copied a new snapshot", .{});

    // kill -9 the standby's worker while the primary writes; it comes back and catches up.
    var writer = Writer{ .c = p };
    const th = try std.Thread.spawn(.{}, Writer.main, .{&writer});
    p.sleepSec(1);
    const pid = (try workerPid(&s)) orelse return cl.fail("no standby worker", .{});
    _ = try s.runOut(&.{ "kill", "-9", pid });
    th.join();
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 120);

    // The primary restarts (a restart record): the standby closes its replay sessions and goes on.
    p.stop();
    try p.restart();
    try p.waitListening(try p.mainSock(), 600);
    _ = try p.psql(p.db_name, "INSERT INTO kv VALUES (9999, 'after primary restart')");
    try waitConverged(&p, &s, 60);

    s.stop();
    p.stop();
    failed = false;
}

test "a standby that fell behind the kept log copies a new snapshot" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_gone_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_gone_s");
    var failed = true;
    defer {
        s.deinit(failed);
        p.deinit(failed);
    }
    // Tiny segments, and a log kept at two of them, so the log the standby needs is gone
    // while it is down.
    try p.init_db(conf);
    try p.startWithEnv("DUCK_TEST_LOG_SEGMENT=65536");
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    try s.startStandby(&p, "duck.route_reads = on");
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 60);
    s.stop();
    // The log holds statements, so make them big: 80 statements of 20 kB each.
    const big = try a.alloc(u8, 20_000);
    @memset(big, 'x');
    for (0..80) |i| {
        _ = try p.psql(p.db_name, try std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, '{s}')", .{ i, big }));
    }
    _ = try p.psql(p.db_name, "SELECT pg_sleep(12)");
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 120);
    try cl.expect(countOf(try s.readLog(), "copied a snapshot") == 2, "the standby should have copied a second snapshot", .{});
    s.stop();
    p.stop();
    failed = false;
}

const Writer = struct {
    c: cl.Cluster,

    fn main(self: *Writer) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        for (0..300) |i| {
            const sql = std.fmt.allocPrint(self.c.gpa, "BEGIN; INSERT INTO kv VALUES ({d}, 'w'); UPDATE kv SET v = 'w2' WHERE k = {d}; COMMIT", .{ 3000 + i, 3000 + i }) catch return;
            _ = self.c.psqlOutcome(self.c.db_name, sql) catch {};
        }
    }
};

fn jsonInt(js: []const u8, name: []const u8) u64 {
    var buf: [64]u8 = undefined;
    const key = std.fmt.bufPrint(&buf, "\"{s}\":", .{name}) catch return 0;
    const i = std.mem.indexOf(u8, js, key) orelse return 0;
    var j = i + key.len;
    while (j < js.len and std.ascii.isDigit(js[j])) j += 1;
    return std.fmt.parseInt(u64, js[i + key.len .. j], 10) catch 0;
}

fn nowMs(io: std.Io) i64 {
    return @intCast(@divTrunc(std.Io.Clock.awake.now(io).nanoseconds, std.time.ns_per_ms));
}

test "synchronous commit: a commit answers once a replica has it, read-your-writes with wait_seq, and a stopped replica only delays commits" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_sync_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_sync_s");
    var failed = true;
    defer {
        s.deinit(failed);
        p.deinit(failed);
    }
    try p.init_db(conf ++ "\nduck.sync_replicas = 1\nduck.sync_timeout = 2000");
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    try s.startStandby(&p, "duck.route_reads = on");
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 60);

    // Every answered commit is already in the standby's log, and wait_seq makes it readable there.
    for (0..30) |i| {
        _ = try p.psql(p.db_name, try std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, 'sync')", .{i}));
        const seq = try std.fmt.parseInt(u64, try p.psql(p.db_name, "SELECT duck.last_commit_seq()"), 10);
        const received = jsonInt(try s.psql(s.db_name, "SELECT duck.replication_status()"), "received");
        try cl.expect(received >= seq, "commit {d} answered before the standby had it: received {d} < {d}", .{ i, received, seq });
        const ok = try s.psql(s.db_name, try std.fmt.allocPrint(a, "SELECT duck.wait_seq({d}, 5000)", .{seq}));
        try cl.expect(std.mem.eql(u8, ok, "t"), "wait_seq({d}) on the standby: {s}", .{ seq, ok });
        const got = endpointValue(&s, try std.fmt.allocPrint(a, "SELECT v FROM kv WHERE k = {d}", .{i}));
        try cl.expect(std.mem.eql(u8, got, "sync"), "row {d} not readable on the standby after wait_seq: {s}", .{ i, got });
    }
    const pst = try p.psql(p.db_name, "SELECT duck.replication_status()");
    try cl.expect(jsonInt(pst, "sync_timeouts") == 0, "no commit should have timed out: {s}", .{pst});
    try cl.expect(std.mem.indexOf(u8, pst, "\"live\":true") != null, "the standby should count as live: {s}", .{pst});

    // A position the standby will not reach soon: false after the timeout, not an error.
    const far = try std.fmt.parseInt(u64, try p.psql(p.db_name, "SELECT duck.last_commit_seq()"), 10) + 1_000_000_000;
    const t0 = nowMs(s.io);
    const nope = try s.psql(s.db_name, try std.fmt.allocPrint(a, "SELECT duck.wait_seq({d}, 300)", .{far}));
    const waited = nowMs(s.io) - t0;
    try cl.expect(std.mem.eql(u8, nope, "f") and waited >= 250, "wait_seq past the end: {s} after {d} ms", .{ nope, waited });
    try cl.expect(!(try s.psqlOutcome(s.db_name, "SELECT duck.last_commit_seq()")).ok, "last_commit_seq belongs to the primary", .{});

    // The primary crashes right after a run of commits: the standby holds every one of them.
    for (100..150) |i| _ = try p.query(try std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, 'before crash')", .{i}));
    p.stopImmediate();
    var got: []const u8 = "";
    for (0..100) |_| {
        got = endpointValue(&s, "SELECT count(*) FROM kv WHERE v = 'before crash'");
        if (std.mem.eql(u8, got, "50")) break;
        s.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    try cl.expect(std.mem.eql(u8, got, "50"), "the standby lost answered commits when the primary crashed: {s} of 50", .{got});
    try p.restart();
    try p.waitListening(try p.mainSock(), 600);
    try waitConverged(&p, &s, 60);
    // A restarted primary knows its replicas again once they ask for the log.
    var live = false;
    for (0..100) |_| {
        if (std.mem.indexOf(u8, try p.psql(p.db_name, "SELECT duck.replication_status()"), "\"live\":true") != null) {
            live = true;
            break;
        }
        p.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    try cl.expect(live, "the standby did not come back to the restarted primary", .{});

    // The standby stops: a commit waits duck.sync_timeout, warns, and goes through. Once the
    // standby has been gone for 5 s it no longer counts and commits stop waiting.
    s.stop();
    const c0 = nowMs(p.io);
    _ = try p.psql(p.db_name, "INSERT INTO kv VALUES (500, 'standby down')");
    const slow = nowMs(p.io) - c0;
    try cl.expect(slow >= 1500 and slow < 8000, "a commit with the standby down took {d} ms, want about 2000", .{slow});
    try cl.expect(jsonInt(try p.psql(p.db_name, "SELECT duck.replication_status()"), "sync_timeouts") >= 1, "the timeout was not counted", .{});
    try cl.expect(std.mem.indexOf(u8, try p.readLog(), "after duck.sync_timeout") != null, "no warning in the server log", .{});
    p.sleepSec(6);
    const c1 = nowMs(p.io);
    _ = try p.psql(p.db_name, "INSERT INTO kv VALUES (501, 'standby gone')");
    const fast = nowMs(p.io) - c1;
    try cl.expect(fast < 1000, "a commit still waited for a replica gone for 6 s: {d} ms", .{fast});

    // The standby comes back and catches up.
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 60);

    s.stop();
    p.stop();
    failed = false;
}
