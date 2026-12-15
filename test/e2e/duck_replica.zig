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

/// One commit through the primary's endpoint on its own thread, so a test can see it wait.
const BgCommit = struct {
    c: cl.Cluster,
    sock: []const u8,
    sql: []const u8,
    done: std.atomic.Value(bool) = .init(false),
    ok: std.atomic.Value(bool) = .init(false),

    fn main(self: *BgCommit) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        defer self.done.store(true, .release);
        const out = self.c.queryAt(self.sock, self.sql) catch return;
        self.ok.store(std.mem.startsWith(u8, cl.lastLine(out), "C "), .release);
    }

    fn waitDone(self: *BgCommit, io: std.Io, timeout_s: usize) bool {
        for (0..timeout_s * 10) |_| {
            if (self.done.load(.acquire)) return true;
            io.sleep(.fromMilliseconds(100), .awake) catch {};
        }
        return self.done.load(.acquire);
    }
};

/// Sets duck.sync_replicas with ALTER SYSTEM and a reload, and waits until the primary uses it.
fn setSyncReplicas(p: *cl.Cluster, n: u32) !void {
    _ = try p.psql("postgres", try std.fmt.allocPrint(p.gpa, "ALTER SYSTEM SET duck.sync_replicas = {d}", .{n}));
    _ = try p.psql("postgres", "SELECT pg_reload_conf()");
    _ = try waitStatus(p, try std.fmt.allocPrint(p.gpa, "\"sync_replicas\":{d},", .{n}), 10);
}

test "synchronous commit: a commit answers once a replica has it, read-your-writes with wait_seq, and like Postgres a commit waits for a stopped replica until it is back or duck.sync_replicas is lowered" {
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
    // Like synchronous_standby_names, duck.sync_replicas is raised once the standby exists:
    // with it set and no standby, every commit would wait.
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    try s.startStandby(&p, "duck.route_reads = on");
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 60);
    try setSyncReplicas(&p, 1);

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

    // The standby stops: like Postgres with synchronous_standby_names, a commit waits for it
    // however long it is gone, and answers once it is back.
    s.stop();
    var w1 = BgCommit{ .c = p, .sock = try p.mainSock(), .sql = "INSERT INTO kv VALUES (500, 'standby down')" };
    const t1 = try std.Thread.spawn(.{}, BgCommit.main, .{&w1});
    p.sleepSec(12);
    try cl.expect(!w1.done.load(.acquire), "a commit answered while its standby was down", .{});
    try cl.expect(std.mem.eql(u8, endpointValue(&p, "SELECT count(*) FROM kv WHERE k = 500"), "1"), "the waiting commit should be visible on the primary", .{});
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    const back = w1.waitDone(p.io, 60);
    t1.join();
    try cl.expect(back and w1.ok.load(.acquire), "the commit did not answer once the standby was back", .{});
    try waitConverged(&p, &s, 60);

    // Down again: lowering duck.sync_replicas with a reload lets the waiting commit answer.
    s.stop();
    var w2 = BgCommit{ .c = p, .sock = try p.mainSock(), .sql = "INSERT INTO kv VALUES (501, 'standby gone')" };
    const t2 = try std.Thread.spawn(.{}, BgCommit.main, .{&w2});
    p.sleepSec(3);
    try cl.expect(!w2.done.load(.acquire), "a commit answered while its standby was down", .{});
    try setSyncReplicas(&p, 0);
    const freed = w2.waitDone(p.io, 15);
    t2.join();
    try cl.expect(freed and w2.ok.load(.acquire), "lowering duck.sync_replicas did not let the waiting commit answer", .{});
    _ = try p.psql(p.db_name, "INSERT INTO kv VALUES (502, 'async')");
    try cl.expect(jsonInt(try p.psql(p.db_name, "SELECT duck.replication_status()"), "sync_timeouts") == 0, "no commit should have timed out", .{});

    // The standby comes back and catches up.
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 60);

    s.stop();
    p.stop();
    failed = false;
}

/// Autocommit inserts through one endpoint until stopped or the server goes away; remembers
/// the highest key whose commit was answered.
const AckWriter = struct {
    c: cl.Cluster,
    sock: []const u8,
    first: usize,
    acked: std.atomic.Value(usize) = .init(0),
    stop: std.atomic.Value(bool) = .init(false),

    fn main(self: *AckWriter) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        var k = self.first;
        while (!self.stop.load(.acquire)) : (k += 1) {
            const sql = std.fmt.allocPrint(self.c.gpa, "INSERT INTO kv VALUES ({d}, 'acked')", .{k}) catch return;
            const out = self.c.queryAt(self.sock, sql) catch return;
            if (!std.mem.startsWith(u8, cl.lastLine(out), "C ")) return;
            self.acked.store(k, .release);
        }
    }
};

fn waitStatus(c: *cl.Cluster, needle: []const u8, timeout_s: usize) ![]const u8 {
    var st: []const u8 = "";
    for (0..timeout_s * 10) |_| {
        st = c.psqlQuiet(c.db_name, "SELECT duck.replication_status()") orelse "";
        if (std.mem.indexOf(u8, st, needle) != null) return st;
        c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("status never showed {s}: {s}", .{ needle, st });
}

test "failover: a standby is promoted after the primary crashes, keeps every answered commit, and the other standby follows it" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_failover_p");
    var s1 = try cl.Cluster.init(a, std.testing.io, "duck_failover_s1");
    var s2 = try cl.Cluster.init(a, std.testing.io, "duck_failover_s2");
    var failed = true;
    defer {
        s2.deinit(failed);
        s1.deinit(failed);
        p.deinit(failed);
    }
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    _ = try p.psql(p.db_name, "INSERT INTO kv SELECT i, 'seed' FROM generate_series(1, 200) AS t(i)");
    try s1.startStandbyOnPort(&p, p.pg_port + 1, "duck.route_reads = on");
    try s2.startStandbyOnPort(&p, p.pg_port + 2, "duck.route_reads = on");
    try s1.waitListening(try s1.mainSock(), 600);
    try s2.waitListening(try s2.mainSock(), 600);
    try waitConverged(&p, &s1, 60);
    try waitConverged(&p, &s2, 60);
    _ = try waitStatus(&p, "\"live\":true},{", 30);
    // Both standbys confirm each commit, so either one can take over without losing it. Set
    // after the standbys were copied, so they start without it, as after a promotion.
    try setSyncReplicas(&p, 2);

    // The primary crashes in the middle of a stream of commits.
    var w = AckWriter{ .c = p, .sock = try p.mainSock(), .first = 10_000 };
    const th = try std.Thread.spawn(.{}, AckWriter.main, .{&w});
    p.sleepSec(2);
    p.stopImmediate();
    w.stop.store(true, .release);
    th.join();
    const acked = w.acked.load(.acquire);
    try cl.expect(acked > 10_000, "the writer got no commit through before the crash", .{});

    // s1 is promoted; its worker restarts as the primary of a new epoch.
    try s1.promote();
    const st1 = try waitStatus(&s1, "\"role\":\"primary\"", 60);
    try cl.expect(jsonInt(st1, "epoch") == 1, "the promoted server should be in epoch 1: {s}", .{st1});
    try s1.waitEndpoint("SELECT count(*) FROM kv WHERE k = 1", "1", 30);
    const lost = endpointValue(&s1, try std.fmt.allocPrint(a, "SELECT count(*) FROM generate_series(10000, {d}) AS t(i) WHERE i NOT IN (SELECT k FROM kv)", .{acked}));
    try cl.expect(std.mem.eql(u8, lost, "0"), "{s} answered commits up to {d} are missing on the promoted standby", .{ lost, acked });
    const log1 = try s1.readLog();
    try cl.expect(std.mem.indexOf(u8, log1, "promoted: epoch 1 starts at log position") != null, "no promotion record in the log", .{});
    try cl.expect(std.mem.indexOf(u8, log1, "generation 1048576") != null, "the new epoch must take its own generation range", .{});

    // The new primary takes writes (duck.sync_replicas is 0 there, so they do not wait).
    const ins = try s1.query("INSERT INTO kv VALUES (50000, 'after failover')");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(ins), "C "), "the promoted server refused a write: {s}", .{ins});

    // s2 is pointed at s1 and follows it into epoch 1.
    s2.stop();
    try s2.followPrimary(&s1);
    try s2.restart();
    try s2.waitListening(try s2.mainSock(), 600);
    _ = try s1.psql(s1.db_name, "INSERT INTO kv VALUES (50001, 'to the new standby')");
    try waitConverged(&s1, &s2, 120);
    const st2 = try waitStatus(&s2, "\"epoch\":1", 30);
    try cl.expect(std.mem.indexOf(u8, st2, "\"role\":\"replica\"") != null, "s2 status: {s}", .{st2});
    try cl.expect(std.mem.eql(u8, endpointValue(&s2, "SELECT v FROM kv WHERE k = 50001"), "to the new standby"), "s2 lost a write of the new primary", .{});

    // A restart of the new primary is an ordinary restart, not a second promotion.
    s1.stop();
    try s1.restart();
    try s1.waitListening(try s1.mainSock(), 600);
    const st1b = try waitStatus(&s1, "\"role\":\"primary\"", 60);
    try cl.expect(jsonInt(st1b, "epoch") == 1, "a restart started another epoch: {s}", .{st1b});
    _ = try s1.psql(s1.db_name, "INSERT INTO kv VALUES (50002, 'after restart')");
    try waitConverged(&s1, &s2, 60);

    s2.stop();
    s1.stop();
    failed = false;
}

test "the primary keeps the log a recently seen standby still needs, past duck.log_keep_size" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_keep_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_keep_s");
    var failed = true;
    defer {
        s.deinit(failed);
        p.deinit(failed);
    }
    // Segments of 64 kB and a log kept at two of them (128 kB). A standby seen in the last
    // 10 minutes holds up to four times that (512 kB).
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
    // About 300 kB of log while the standby is down: more than the 128 kB kept for nobody,
    // less than the 512 kB a standby can hold.
    const big = try a.alloc(u8, 20_000);
    @memset(big, 'y');
    for (0..15) |i| {
        _ = try p.psql(p.db_name, try std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, '{s}')", .{ i, big }));
    }
    // Let the primary's trim run (every 10 s).
    _ = try p.psql(p.db_name, "SELECT pg_sleep(12)");
    const pst = try p.psql(p.db_name, "SELECT duck.replication_status()");
    try cl.expect(jsonInt(pst, "log_bytes") > 2 * 65536, "the primary trimmed the log the standby needs: {s}", .{pst});
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitConverged(&p, &s, 120);
    try cl.expect(countOf(try s.readLog(), "copied a snapshot") == 1, "the standby copied a new snapshot although the primary kept its log", .{});
    s.stop();
    p.stop();
    failed = false;
}
