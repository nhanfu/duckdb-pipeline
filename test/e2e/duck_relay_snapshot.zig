const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";
const kv_checksum = "SELECT count(*) || ':' || md5(string_agg(k::text || v, ',' ORDER BY k)) FROM kv";
const pad = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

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

test "relay snapshot: a reader that fell off its relay copies a snapshot from the relay when the primary is down" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_rsnap_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_rsnap_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_rsnap_s");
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

    s.stop();
    for (0..4) |i| {
        var sql: []const u8 = "INSERT INTO kv VALUES ";
        for (0..300) |j| {
            const k = 10_000 + i * 300 + j;
            const row = try std.fmt.allocPrint(a, "({d}, '{s}')", .{ k, pad[0..512] });
            sql = try std.fmt.allocPrint(a, "{s}{s}{s}", .{ sql, if (j > 0) "," else "", row });
        }
        _ = try p.query(sql);
    }
    try waitSameKv(&p, &r, 180);

    // The primary goes away for good. The reader can only get a snapshot from its relay.
    p.stopImmediate();
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&r, &s, 180);

    // The bootstrap copy is the first one; the second copy is the one from the relay.
    const s_log = try s.readLog();
    const copies = std.mem.count(u8, s_log, "replica copied a snapshot");
    try cl.expect(copies >= 2, "the reader did not copy a second snapshot: {s}", .{s_log});
    const r_log = try r.readLog();
    try cl.expect(std.mem.indexOf(u8, r_log, "taken at log position") != null, "the relay did not take the snapshot: {s}", .{r_log});

    s.stop();
    r.stop();
    failed = false;
}

test "relay tree: a reader two relays down copies a snapshot from its own relay" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_rtree_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_rtree_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_rtree_s");
    var t = try cl.Cluster.init(a, std.testing.io, "duck_rtree_t");
    var failed = true;
    defer {
        t.deinit(failed);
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
    try s.startStandbyOnPortEnv(&p, p.pg_port + 2, try relayConf(a, &r), "DUCK_TEST_LOG_SEGMENT=65536");
    try s.waitListening(try s.mainSock(), 600);
    try t.startStandbyOnPort(&p, p.pg_port + 3, try relayConf(a, &s));
    try t.waitListening(try t.mainSock(), 600);
    try waitSameKv(&p, &t, 120);

    t.stop();
    for (0..4) |i| {
        var sql: []const u8 = "INSERT INTO kv VALUES ";
        for (0..300) |j| {
            const k = 10_000 + i * 300 + j;
            const row = try std.fmt.allocPrint(a, "({d}, '{s}')", .{ k, pad[0..512] });
            sql = try std.fmt.allocPrint(a, "{s}{s}{s}", .{ sql, if (j > 0) "," else "", row });
        }
        _ = try p.query(sql);
    }
    try waitSameKv(&p, &s, 180);

    // The primary goes away. T can only catch up from S, which must send it a snapshot.
    p.stopImmediate();
    try t.restart();
    try t.waitListening(try t.mainSock(), 600);
    try waitSameKv(&s, &t, 180);

    const t_log = try t.readLog();
    try cl.expect(std.mem.count(u8, t_log, "replica copied a snapshot") >= 2, "T did not copy a second snapshot: {s}", .{t_log});
    const s_log = try s.readLog();
    try cl.expect(std.mem.indexOf(u8, s_log, "taken at log position") != null, "S did not take the snapshot for T: {s}", .{s_log});

    t.stop();
    s.stop();
    r.stop();
    failed = false;
}
