const std = @import("std");
const cl = @import("../framework/cluster.zig");
const ep = @import("../framework/epconn.zig");
const sup = @import("support.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";

const Shared = struct {
    io: std.Io,
    sock_p: []const u8,
    sock_s: []const u8,
    total: usize,
    rate: usize,
    done_ms: []f64,
    seen_ms: []f64,
    writer_end_ms: f64 = 0,
    write_failed: bool = false,
    read_failed: bool = false,
};

fn writer(sh: *Shared) void {
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const pc = ep.Conn.open(sh.io, a, sh.sock_p) catch {
        sh.write_failed = true;
        return;
    };
    defer pc.close();
    const start = sup.nowMs(sh.io);
    for (0..sh.total) |i| {
        const target = start + @as(f64, @floatFromInt(i)) * 1000.0 / @as(f64, @floatFromInt(sh.rate));
        const now = sup.nowMs(sh.io);
        if (target > now) sup.sleepMs(sh.io, @intFromFloat(target - now));
        const sql = std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, 'rate')", .{i}) catch {
            sh.write_failed = true;
            return;
        };
        _ = pc.ok(sql) catch {
            sh.write_failed = true;
            return;
        };
        sh.done_ms[i] = sup.nowMs(sh.io);
    }
    sh.writer_end_ms = sup.nowMs(sh.io);
}

fn visibleKey(sc: *ep.Conn, k: usize, a: std.mem.Allocator) !bool {
    const sql = try std.fmt.allocPrint(a, "SELECT 1 FROM kv WHERE k = {d}", .{k});
    const tag = try sc.ok(sql);
    return std.mem.eql(u8, tag, "SELECT 1");
}

fn reader(sh: *Shared) void {
    var conn_arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer conn_arena.deinit();
    var query_arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer query_arena.deinit();
    const sc = ep.Conn.open(sh.io, conn_arena.allocator(), sh.sock_s) catch {
        sh.read_failed = true;
        return;
    };
    defer sc.close();
    var next: usize = 0;
    while (next < sh.total) {
        if (sh.write_failed) return;
        const yes = visibleKey(sc, next, query_arena.allocator()) catch {
            sh.read_failed = true;
            return;
        };
        _ = query_arena.reset(.retain_capacity);
        if (yes) {
            sh.seen_ms[next] = sup.nowMs(sh.io);
            next += 1;
        }
    }
}

fn percentile(sorted: []const f64, p: usize) f64 {
    if (sorted.len == 0) return 0;
    const idx = @min(sorted.len - 1, sorted.len * p / 100);
    return sorted[idx];
}

test "perf: lag per commit at a steady write rate (RATE commits/s, SECONDS long)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const rate = sup.envInt("RATE", 100);
    const seconds = sup.envInt("SECONDS", 10);
    const total = rate * seconds;

    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_rate_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_rate_s");
    var failed = true;
    defer {
        s.deinit(failed);
        p.deinit(failed);
    }
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    try s.startStandby(&p, "");
    try s.waitListening(try s.mainSock(), 1200);
    const sock_p = try p.mainSock();
    const sock_s = try s.mainSock();

    const sh = try a.create(Shared);
    sh.* = .{
        .io = std.testing.io,
        .sock_p = sock_p,
        .sock_s = sock_s,
        .total = total,
        .rate = rate,
        .done_ms = try a.alloc(f64, total),
        .seen_ms = try a.alloc(f64, total),
    };
    const tr = try std.Thread.spawn(.{}, reader, .{sh});
    const tw = try std.Thread.spawn(.{}, writer, .{sh});
    tw.join();
    tr.join();
    try cl.expect(!sh.write_failed, "a write failed", .{});
    try cl.expect(!sh.read_failed, "the standby read failed", .{});

    const lags = try a.alloc(f64, total);
    for (0..total) |i| lags[i] = (sh.seen_ms[i] - sh.done_ms[i]);
    std.mem.sort(f64, lags, {}, std.sort.asc(f64));
    const write_ms = sh.writer_end_ms - sh.done_ms[0];
    const achieved = @as(f64, @floatFromInt(total)) / (write_ms / 1000.0);
    sup.perfLine("rate: {d} commits/s target, {d:.0} achieved over {d} commits; lag commit-to-visible p50 {d:.1} ms, p90 {d:.1} ms, p99 {d:.1} ms, max {d:.1} ms", .{ rate, achieved, total, percentile(lags, 50), percentile(lags, 90), percentile(lags, 99), lags[total - 1] });

    s.stop();
    p.stop();
    failed = false;
}

test "perf: catch-up after the standby was down (N commits while it is stopped)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const n = sup.envInt("N", 20000);

    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_catchup_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_catchup_s");
    var failed = true;
    defer {
        s.deinit(failed);
        p.deinit(failed);
    }
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    try s.startStandby(&p, "");
    try s.waitListening(try s.mainSock(), 1200);
    s.stop();

    const pc = try ep.Conn.open(p.io, a, try p.mainSock());
    defer pc.close();
    _ = try pc.ok(try std.fmt.allocPrint(a, "INSERT INTO kv SELECT range, 'down' FROM range(0, {d})", .{n}));

    const t0 = sup.nowMs(p.io);
    try s.restart();
    try s.waitListening(try s.mainSock(), 1200);
    const sc = try ep.Conn.open(s.io, a, try s.mainSock());
    defer sc.close();
    while (!try visibleKey(sc, n - 1, a)) sup.sleepMs(p.io, 5);
    const catch_up_ms = sup.nowMs(p.io) - t0;
    sup.perfLine("catch-up: standby down while {d} commits were made; last row visible {d:.0} ms after restart ({d:.0} rows/s)", .{ n, catch_up_ms, @as(f64, @floatFromInt(n)) / (catch_up_ms / 1000.0) });

    s.stop();
    p.stop();
    failed = false;
}
