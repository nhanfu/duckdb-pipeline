const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";
const kv_checksum = "SELECT count(*) || ':' || md5(string_agg(k::text || v, ',' ORDER BY k)) FROM kv";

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

fn waitStatus(c: *cl.Cluster, needle: []const u8, timeout_s: usize) ![]const u8 {
    var st: []const u8 = "";
    for (0..timeout_s * 10) |_| {
        st = c.psqlQuiet(c.db_name, "SELECT duck.replication_status()") orelse "";
        if (std.mem.indexOf(u8, st, needle) != null) return st;
        c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("status never showed {s}: {s}", .{ needle, st });
}

fn statusNumber(js: []const u8, name: []const u8) u64 {
    var buf: [64]u8 = undefined;
    const key = std.fmt.bufPrint(&buf, "\"{s}\":", .{name}) catch return 0;
    const i = std.mem.indexOf(u8, js, key) orelse return 0;
    var j = i + key.len;
    while (j < js.len and std.ascii.isDigit(js[j])) j += 1;
    return std.fmt.parseInt(u64, js[i + key.len .. j], 10) catch 0;
}

fn primaryWithKv(p: *cl.Cluster) !void {
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
}

test "promotion keeps the log position of a standby that has no records after its snapshot" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_rpromo_p");
    var q = try cl.Cluster.init(a, std.testing.io, "duck_rpromo_q");
    var failed = true;
    defer {
        q.deinit(failed);
        p.deinit(failed);
    }
    try primaryWithKv(&p);
    _ = try p.query("INSERT INTO kv SELECT range, 'a' || range FROM range(0, 1000)");
    try q.startStandbyOnPort(&p, p.pg_port + 2, "");
    try q.waitListening(try q.mainSock(), 600);
    try waitSameKv(&p, &q, 120);

    const pst = try p.psql(p.db_name, "SELECT duck.replication_status()");
    const want = statusNumber(pst, "flushed");
    p.stopImmediate();
    try q.promote();
    _ = try waitStatus(&q, "\"role\":\"primary\"", 60);

    const want_line = try std.fmt.allocPrint(a, "promoted: epoch 1 starts at log position {d}", .{want});
    const q_log = try q.readLog();
    try cl.expect(std.mem.indexOf(u8, q_log, want_line) != null, "the promoted standby did not keep the primary's log position {d}: {s}", .{ want, q_log });

    q.stop();
    failed = false;
}

test "relay failover: a relay that has not applied a new epoch still serves its readers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_rfail_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_rfail_r");
    var q = try cl.Cluster.init(a, std.testing.io, "duck_rfail_q");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_rfail_s");
    var failed = true;
    defer {
        s.deinit(failed);
        q.deinit(failed);
        r.deinit(failed);
        p.deinit(failed);
    }
    try primaryWithKv(&p);
    _ = try p.query("INSERT INTO kv SELECT range, 'a' || range FROM range(0, 1000)");

    try r.startStandby(&p, "");
    try q.startStandbyOnPort(&p, p.pg_port + 2, "");
    try s.startStandbyOnPort(&p, p.pg_port + 3, try relayConf(a, &r));
    try r.waitListening(try r.mainSock(), 600);
    try q.waitListening(try q.mainSock(), 600);
    try s.waitListening(try s.mainSock(), 600);
    _ = try p.query("INSERT INTO kv SELECT range, 'b' || range FROM range(1000, 2000)");
    try waitSameKv(&p, &r, 120);
    try waitSameKv(&p, &q, 120);
    try waitSameKv(&p, &s, 120);

    _ = try r.writeWork("replica.duckdb.pause_apply", "");
    p.sleepSec(1);
    p.stopImmediate();
    try q.promote();
    _ = try waitStatus(&q, "\"role\":\"primary\"", 60);

    try r.appendConf(try std.fmt.allocPrint(a, "duck.primary_conninfo = 'host={s} port={d} dbname={s}'\n", .{ q.sock, q.pg_port, q.db_name }));
    r.stop();
    try r.restart();
    try r.waitListening(try r.mainSock(), 600);

    const ins = try q.query("INSERT INTO kv SELECT range, 'c' || range FROM range(2000, 3000)");
    try cl.expect(std.mem.eql(u8, cl.lastLine(ins), "C INSERT 0 1000"), "the new primary refused the write: {s}", .{ins});
    const qst = try waitStatus(&q, "\"role\":\"primary\"", 10);
    const want_flushed = statusNumber(qst, "flushed");
    for (0..600) |_| {
        const rst = try r.psql(r.db_name, "SELECT duck.replication_status()");
        if (statusNumber(rst, "received") >= want_flushed) break;
        r.sleepSec(1);
    }

    try waitSameKv(&q, &s, 60);
    const s_log = try s.readLog();
    if (std.mem.indexOf(u8, s_log, "copying a new snapshot") != null) {
        return cl.fail("the reader copied a new snapshot because the relay had not applied the new epoch yet", .{});
    }

    try r.removeFile(try r.path("replica.duckdb.pause_apply"));
    try waitSameKv(&q, &r, 120);

    s.stop();
    r.stop();
    q.stop();
    failed = false;
}
