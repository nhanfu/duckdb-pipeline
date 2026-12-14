const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on\nmax_wal_senders = 32";

/// Autocommit insert latency on the primary, with 0, 4 and 16 replicas reading its log.
/// Each run starts its own primary and replicas, writes, then checks that every replica has all rows.
fn runWith(a: std.mem.Allocator, io: std.Io, n: usize, writes: usize) !void {
    var name_buf: [64]u8 = undefined;
    const pname = try std.fmt.bufPrint(&name_buf, "duck_fan{d}_p", .{n});
    var p = try cl.Cluster.init(a, io, pname);
    var failed = true;
    defer p.deinit(failed);
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);

    const reps = try a.alloc(cl.Cluster, n);
    for (reps, 0..) |*r, i| {
        const rname = try std.fmt.allocPrint(a, "duck_fan{d}_r{d}", .{ n, i });
        r.* = try cl.Cluster.init(a, io, rname);
        try r.startStandbyOnPort(&p, p.pg_port + 1 + @as(u16, @intCast(i)), "");
        try r.waitListening(try r.mainSock(), 600);
    }

    const lat = try a.alloc(f64, writes);
    for (0..writes) |i| {
        const sql = try std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, 'w')", .{i});
        const t0 = sup.nowMs(io);
        _ = try p.query(sql);
        lat[i] = sup.nowMs(io) - t0;
    }

    const want = try std.fmt.allocPrint(a, "{d}", .{writes});
    for (reps) |*r| {
        for (0..1200) |_| {
            const got = cl.Cluster.line(r.query("SELECT count(*) FROM kv") catch "", 2);
            if (std.mem.eql(u8, got, want)) break;
            sup.sleepMs(io, 100);
        }
        const got = cl.Cluster.line(try r.query("SELECT count(*) FROM kv"), 2);
        try cl.expect(std.mem.eql(u8, got, want), "a replica has {s} rows, want {s}", .{ got, want });
    }

    std.mem.sort(f64, lat, {}, std.sort.asc(f64));
    std.debug.print("perf fanout: replicas={d} autocommit inserts={d} p50={d:.2} ms p99={d:.2} ms max={d:.2} ms\n", .{
        n, writes, pct(lat, 50), pct(lat, 99), lat[lat.len - 1],
    });

    for (reps) |*r| r.stop();
    p.stop();
    failed = false;
}

fn pct(sorted: []const f64, p: usize) f64 {
    const i = @min(sorted.len - 1, sorted.len * p / 100);
    return sorted[i];
}

test "perf fanout: primary write latency with 0, 4 and 16 replicas" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const writes: usize = 2000;
    for ([_]usize{ 0, 4, 16 }) |n| {
        try runWith(a, std.testing.io, n, writes);
    }
}
