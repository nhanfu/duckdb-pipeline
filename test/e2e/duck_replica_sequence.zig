const std = @import("std");
const cl = @import("../framework/cluster.zig");

// A sequence value used by a failed write is not in DuckDB's WAL, so without care
// a replica or a primary that restarts without a clean stop comes back with an older
// sequence counter, and later inserts that use nextval() store other keys, with no error.
// The endpoint keeps such moves in the log; these tests check primary and standby agree.
const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";

fn endpointValue(c: *cl.Cluster, sql: []const u8) []const u8 {
    return cl.Cluster.line(c.query(sql) catch "", 2);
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

fn waitSame(p: *cl.Cluster, s: *cl.Cluster, sql: []const u8, timeout_s: usize) bool {
    for (0..timeout_s * 10) |_| {
        const want = endpointValue(p, sql);
        if (want.len > 0 and std.mem.eql(u8, want, endpointValue(s, sql))) return true;
        p.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return false;
}

test "a sequence on a replica keeps the primary's value after the replica worker is killed" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_seq_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_seq_s");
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
    _ = try p.psql(p.db_name, "INSERT INTO kv VALUES (1, 'seed')");
    try p.waitEndpoint("SELECT count(*) FROM kv", "1", 30);
    _ = try p.query("CREATE SEQUENCE s");

    try s.startStandby(&p, "");
    try s.waitListening(try s.mainSock(), 600);
    try cl.expect(waitSame(&p, &s, "SELECT count(*) FROM kv", 60), "the standby did not catch up", .{});

    // A write that takes a sequence value and then fails: the value is used up in memory only.
    const bad = try p.query("INSERT INTO kv SELECT nextval('s')::int + 100000, 'x' UNION ALL SELECT 1, 'dup'");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(bad), "E "), "the duplicate must fail: {s}", .{bad});
    // A later commit that does not touch the sequence.
    _ = try p.query("INSERT INTO kv VALUES (2, 'after')");
    try cl.expect(waitSame(&p, &s, "SELECT count(*) FROM kv", 60), "the standby did not catch up", .{});

    // The replica's worker dies without a clean stop and comes back on its own.
    const pid = (try workerPid(&s)) orelse return cl.fail("no standby worker", .{});
    _ = try s.runOut(&.{ "kill", "-9", pid });
    s.sleepSec(2);
    try s.waitListening(try s.mainSock(), 600);

    _ = try p.query("INSERT INTO kv SELECT nextval('s')::int + 100000, 'seq'");
    const same = waitSame(&p, &s, "SELECT string_agg(k::VARCHAR, ',' ORDER BY k) FROM kv", 30);
    const pk = endpointValue(&p, "SELECT string_agg(k::VARCHAR, ',' ORDER BY k) FROM kv");
    const sk = endpointValue(&s, "SELECT string_agg(k::VARCHAR, ',' ORDER BY k) FROM kv");
    try cl.expect(same, "the standby holds other keys than the primary: primary {s}, standby {s}", .{ pk, sk });
    s.stop();
    p.stop();
    failed = false;
}

test "a sequence keeps the same value on primary and standby after the primary crashes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_seq2_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_seq2_s");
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
    _ = try p.psql(p.db_name, "INSERT INTO kv VALUES (1, 'seed')");
    try p.waitEndpoint("SELECT count(*) FROM kv", "1", 30);
    _ = try p.query("CREATE SEQUENCE s");

    try s.startStandby(&p, "");
    try s.waitListening(try s.mainSock(), 600);
    try cl.expect(waitSame(&p, &s, "SELECT count(*) FROM kv", 60), "the standby did not catch up", .{});

    // A failed write and a read that take sequence values: both are in memory only in DuckDB.
    const bad = try p.query("INSERT INTO kv SELECT nextval('s')::int + 100000, 'x' UNION ALL SELECT 1, 'dup'");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(bad), "E "), "the duplicate must fail: {s}", .{bad});
    _ = try p.query("SELECT nextval('s')");
    _ = try p.query("INSERT INTO kv VALUES (2, 'after')");
    try cl.expect(waitSame(&p, &s, "SELECT count(*) FROM kv", 60), "the standby did not catch up", .{});

    // The primary crashes and comes back.
    p.stopImmediate();
    try p.restart();
    try p.waitListening(try p.mainSock(), 600);

    _ = try p.query("INSERT INTO kv SELECT nextval('s')::int + 100000, 'seq'");
    const keys = "SELECT string_agg(k::VARCHAR, ',' ORDER BY k) FROM kv";
    const same = waitSame(&p, &s, keys, 120);
    const pk = endpointValue(&p, keys);
    const sk = endpointValue(&s, keys);
    try cl.expect(same, "the standby holds other keys than the primary: primary {s}, standby {s}", .{ pk, sk });
    // The values taken before the crash are not given again.
    const got = endpointValue(&p, "SELECT max(k) FROM kv");
    try cl.expect(std.mem.eql(u8, got, "100004") or std.mem.eql(u8, got, "100005"), "the primary gave a sequence value again after the crash: {s}", .{got});
    s.stop();
    p.stop();
    failed = false;
}

test "snapshot copies nobody finishes do not pile up on the primary" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_snapleak_p");
    var failed = true;
    defer p.deinit(failed);
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    // Replicas that start a snapshot and never end it (they failed or stopped).
    for (0..20) |_| _ = try p.psql(p.db_name, "SELECT length(duck.snapshot_begin()) > 0");
    const snaps = try cl.join(a, p.work, "replica.duckdb.snap");
    const out = try p.runOut(&.{ "find", snaps, "-mindepth", "1", "-maxdepth", "1", "-type", "d" });
    const left = if (out.len == 0) 0 else std.mem.count(u8, out, "\n") + 1;
    try cl.expect(left > 0, "no snapshot copy found under {s}", .{snaps});
    try cl.expect(left <= 16, "the primary keeps {d} unfinished snapshot copies", .{left});
    p.stop();
    failed = false;
}
