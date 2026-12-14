const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'";
const ev_checksum = "SELECT count(*) || ':' || coalesce(md5(string_agg(k::VARCHAR || '=' || ts::VARCHAR, ',' ORDER BY k)), '') FROM ev";

fn waitSame(p: *cl.Cluster, s: *cl.Cluster, timeout_s: usize) !void {
    var want: []const u8 = "";
    var got: []const u8 = "";
    for (0..timeout_s * 10) |_| {
        want = cl.Cluster.line(p.query(ev_checksum) catch "", 2);
        got = cl.Cluster.line(s.query(ev_checksum) catch "", 2);
        if (want.len > 0 and std.mem.eql(u8, want, got)) {
            std.debug.print("ev checksum primary={s} standby={s}\n", .{ want, got });
            return;
        }
        p.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("the standby holds other values for a DEFAULT now(): primary {s}, standby {s}", .{ want, got });
}

test "a DEFAULT that calls now() gives the standby the primary's value, not its own" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_default_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_default_s");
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
    const made = try p.query("CREATE TABLE ev(k INTEGER, ts TIMESTAMP DEFAULT now())");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(made), "C "), "CREATE TABLE ev failed: {s}", .{made});
    _ = try p.query("INSERT INTO ev(k) VALUES (0)");

    p.stop();
    try p.appendConf("duck.log = on");
    try p.restart();
    try p.waitListening(try p.mainSock(), 100);
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    try s.startStandby(&p, "duck.route_reads = on");
    try s.waitListening(try s.mainSock(), 600);

    const ins = try p.query("INSERT INTO ev(k) VALUES (1)");
    if (std.mem.startsWith(u8, cl.lastLine(ins), "E ")) {
        try cl.expect(std.mem.indexOf(u8, ins, "cannot be replicated") != null and std.mem.indexOf(u8, ins, "ev") != null, "the refusal does not name the table: {s}", .{ins});
    } else {
        try cl.expect(std.mem.eql(u8, cl.lastLine(ins), "C INSERT 0 1"), "insert with default failed: {s}", .{ins});
        try waitSame(&p, &s, 60);
        return cl.fail("the insert with DEFAULT now() was accepted and replicated", .{});
    }

    const drop = try p.query("ALTER TABLE ev ALTER COLUMN ts DROP DEFAULT");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(drop), "C "), "dropping the default failed: {s}", .{drop});
    const lit = try p.query("INSERT INTO ev(k) VALUES (2)");
    try cl.expect(std.mem.eql(u8, cl.lastLine(lit), "C INSERT 0 1"), "insert after the drop failed: {s}", .{lit});
    try waitSame(&p, &s, 60);

    s.stop();
    p.stop();
    failed = false;
}

test "a standby matches the primary with 100000 rows, some made by a DEFAULT now() before the log was on" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_bulk_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_bulk_s");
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
    const made = try p.query("CREATE TABLE ev(k INTEGER, ts TIMESTAMP DEFAULT now())");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(made), "C "), "CREATE TABLE ev failed: {s}", .{made});
    const bulk = try p.query("INSERT INTO ev(k) SELECT i FROM range(1, 50001) t(i)");
    try cl.expect(std.mem.eql(u8, cl.lastLine(bulk), "C INSERT 0 50000"), "the bulk insert before the log failed: {s}", .{bulk});

    p.stop();
    try p.appendConf("duck.log = on");
    try p.restart();
    try p.waitListening(try p.mainSock(), 100);
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    try s.startStandby(&p, "duck.route_reads = on");
    try s.waitListening(try s.mainSock(), 600);

    const ins = try p.query("INSERT INTO ev(k) VALUES (50001)");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(ins), "E ") and std.mem.indexOf(u8, ins, "cannot be replicated") != null, "a write that leaves the default to now() was not refused: {s}", .{ins});

    const drop = try p.query("ALTER TABLE ev ALTER COLUMN ts DROP DEFAULT");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(drop), "C "), "dropping the default failed: {s}", .{drop});
    const more = try p.query("INSERT INTO ev(k, ts) SELECT i, TIMESTAMP '2026-01-01 00:00:00' + (i * INTERVAL 1 SECOND) FROM range(50001, 100001) t(i)");
    try cl.expect(std.mem.eql(u8, cl.lastLine(more), "C INSERT 0 50000"), "the bulk insert after the drop failed: {s}", .{more});
    const upd = try p.query("UPDATE ev SET ts = ts + INTERVAL 1 DAY WHERE k % 10 = 0");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(upd), "C UPDATE "), "update failed: {s}", .{upd});
    const del = try p.query("DELETE FROM ev WHERE k % 7 = 0");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(del), "C DELETE "), "delete failed: {s}", .{del});

    try waitSame(&p, &s, 300);
    const cnt = cl.Cluster.line(try p.query("SELECT count(*) FROM ev"), 2);
    std.debug.print("ev rows on the primary: {s}\n", .{cnt});

    s.stop();
    p.stop();
    failed = false;
}
