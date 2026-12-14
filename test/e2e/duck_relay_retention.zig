const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";
const kv_checksum = "SELECT count(*) || ':' || md5(string_agg(k::text || v, ',' ORDER BY k)) FROM kv";
const pad = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

fn waitSameKv(want_c: *cl.Cluster, got_c: *cl.Cluster, timeout_s: usize) !void {
    var want: []const u8 = "";
    var got: []const u8 = "";
    for (0..timeout_s * 10) |_| {
        want = cl.Cluster.line(want_c.query(kv_checksum) catch "", 2);
        got = cl.Cluster.line(got_c.query(kv_checksum) catch "", 2);
        if (want.len > 0 and std.mem.eql(u8, want, got)) return;
        got_c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("kv differs: source {s}, reader {s}", .{ want, got });
}

fn relayConf(a: std.mem.Allocator, r: *cl.Cluster) ![]const u8 {
    return std.fmt.allocPrint(a, "duck.log_source_conninfo = 'host={s} port={d} user={s} dbname={s}'\n", .{ r.sock, r.pg_port, r.user, r.db_name });
}

test "relay retention: the relay keeps the log a stopped reader still needs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_rret_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_rret_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_rret_s");
    var failed = true;
    defer {
        s.deinit(failed);
        r.deinit(failed);
        p.deinit(failed);
    }
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    _ = try p.query("INSERT INTO kv SELECT range, 'a' || range FROM range(0, 1000)");

    try r.startStandbyOnPortEnv(&p, p.pg_port + 1, "", "DUCK_TEST_LOG_SEGMENT=65536");
    try r.waitListening(try r.mainSock(), 600);
    try s.startStandbyOnPort(&p, p.pg_port + 2, try relayConf(a, &r));
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&p, &s, 120);

    // The reader stops here. The primary then writes about 300 KB of statements: more than the
    // 128 KB the relay keeps for itself, but less than the 512 KB a recently seen reader can
    // hold it to. The relay must keep the log the stopped reader still needs.
    s.stop();
    for (0..2) |i| {
        var sql: []const u8 = "INSERT INTO kv VALUES ";
        for (0..300) |j| {
            const k = 10_000 + i * 300 + j;
            const row = try std.fmt.allocPrint(a, "({d}, '{s}')", .{ k, pad });
            sql = try std.fmt.allocPrint(a, "{s}{s}{s}", .{ sql, if (j > 0) "," else "", row });
        }
        _ = try p.query(sql);
    }
    try waitSameKv(&p, &r, 180);

    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&p, &s, 180);

    const s_log = try s.readLog();
    if (std.mem.indexOf(u8, s_log, "copying a new snapshot") != null) {
        return cl.fail("the reader copied a new snapshot; the relay had trimmed the log the reader still needed", .{});
    }

    s.stop();
    r.stop();
    failed = false;
}
