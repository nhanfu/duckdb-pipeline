const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";
const kv_checksum = "SELECT count(*) || ':' || md5(string_agg(k::text || v, ',' ORDER BY k)) FROM kv";

fn statusField(js: []const u8, name: []const u8) u64 {
    var buf: [64]u8 = undefined;
    const key = std.fmt.bufPrint(&buf, "\"{s}\":", .{name}) catch return 0;
    const i = std.mem.indexOf(u8, js, key) orelse return 0;
    var j = i + key.len;
    while (j < js.len and std.ascii.isDigit(js[j])) j += 1;
    return std.fmt.parseInt(u64, js[i + key.len .. j], 10) catch 0;
}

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

test "a standby reads the log from a relay, and keeps up when the primary is down" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_relay_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_relay_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_relay_s");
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

    try r.startStandby(&p, "");
    try r.waitListening(try r.mainSock(), 600);

    const relay_conn = try std.fmt.allocPrint(a, "duck.log_source_conninfo = 'host={s} port={d} user={s} dbname={s}'\n", .{ r.sock, r.pg_port, r.user, r.db_name });
    try s.startStandbyOnPort(&p, p.pg_port + 2, relay_conn);
    try s.waitListening(try s.mainSock(), 600);

    _ = try p.query("INSERT INTO kv SELECT range, 'b' || range FROM range(1000, 2000)");
    try waitSameKv(&p, &s, 120);

    _ = try p.query("INSERT INTO kv SELECT range, 'c' || range FROM range(2000, 3000)");
    try waitSameKv(&p, &r, 120);
    p.stop();

    try waitSameKv(&r, &s, 120);

    const s_log = try s.readLog();
    if (std.mem.indexOf(u8, s_log, "copying a new snapshot") != null) {
        return cl.fail("the standby copied a new snapshot instead of reading the relay's log", .{});
    }
    const st = try s.psql(s.db_name, "SELECT duck.replication_status()");
    std.debug.print("standby status after the primary stopped: primary_flushed {d}\n", .{statusField(st, "primary_flushed")});

    s.stop();
    r.stop();
    failed = false;
}
