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

fn connInfo(a: std.mem.Allocator, c: *cl.Cluster) ![]const u8 {
    return std.fmt.allocPrint(a, "host={s} port={d} user={s} dbname={s}", .{ c.sock, c.pg_port, c.user, c.db_name });
}

test "divergence: a reader ahead of a new primary's history copies a snapshot instead of waiting" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_div_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_div_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_div_s");
    var failed = true;
    defer {
        s.deinit(failed);
        r.deinit(failed);
        p.deinit(failed);
    }
    try p.init_db(conf);
    try p.useHookExtension();
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    _ = try p.query("INSERT INTO kv SELECT range, 'a' || range FROM range(0, 1000)");

    // R stops receiving at 1000 rows; S follows the primary to 2000 rows.
    try r.startStandby(&p, "");
    try r.waitListening(try r.mainSock(), 600);
    try waitSameKv(&p, &r, 120);
    _ = try r.writeWork("replica.duckdb.pause", "");
    p.sleepSec(1);
    _ = try p.query("INSERT INTO kv SELECT range, 'b' || range FROM range(1000, 2000)");
    try s.startStandby(&p, "");
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&p, &s, 120);

    // The primary goes away; R (behind, at 1000 rows) becomes the primary.
    p.stopImmediate();
    try r.removeFile(try r.path("replica.duckdb.pause"));
    try r.promote();
    for (0..600) |_| {
        const st = r.psqlQuiet(r.db_name, "SELECT duck.replication_status()") orelse "";
        if (std.mem.indexOf(u8, st, "\"role\":\"primary\"") != null) break;
        r.sleepSec(1);
    }

    // The new primary writes nothing more, so its log ends at the promotion (about 811 bytes). S has
    // records past that point from the old primary, which the new history does not have.
    // S must copy a snapshot from the new primary, not wait for it.
    try s.appendConf(try std.fmt.allocPrint(a, "duck.log_source_conninfo = '{s}'\n", .{try connInfo(a, &r)}));
    s.stop();
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&r, &s, 120);

    s.stop();
    r.stop();
    failed = false;
}
