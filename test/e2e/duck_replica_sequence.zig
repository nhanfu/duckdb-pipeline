const std = @import("std");
const cl = @import("../framework/cluster.zig");

// Review repro (local only): a sequence value used by a failed write is not in DuckDB's WAL,
// so a replica that restarts without a clean stop comes back with an older sequence counter
// and later inserts that use nextval() store other keys than the primary, with no error.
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

test "review repro: a sequence on a replica falls behind after the replica worker is killed" {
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
    std.debug.print("review repro: primary keys {s}, standby keys {s}, log diverged={}\n", .{ pk, sk, std.mem.indexOf(u8, s.readLog() catch "", "diverged") != null });
    try cl.expect(same, "BUG: the standby holds other keys than the primary: primary {s}, standby {s}", .{ pk, sk });
    s.stop();
    p.stop();
    failed = false;
}
