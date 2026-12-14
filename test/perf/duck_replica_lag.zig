const std = @import("std");
const cl = @import("../framework/cluster.zig");
const ep = @import("../framework/epconn.zig");
const sup = @import("support.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";

fn visible(conn: *ep.Conn, k: usize, a: std.mem.Allocator) !bool {
    const tag = try conn.ok(try std.fmt.allocPrint(a, "SELECT 1 FROM kv WHERE k = {d}", .{k}));
    return std.mem.eql(u8, tag, "SELECT 1");
}

fn statusField(js: []const u8, name: []const u8) u64 {
    var buf: [64]u8 = undefined;
    const key = std.fmt.bufPrint(&buf, "\"{s}\":", .{name}) catch return 0;
    const i = std.mem.indexOf(u8, js, key) orelse return 0;
    var j = i + key.len;
    while (j < js.len and std.ascii.isDigit(js[j])) j += 1;
    return std.fmt.parseInt(u64, js[i + key.len .. j], 10) catch 0;
}

test "perf: replica snapshot copy, commit-to-visible lag and apply throughput" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const seed_rows = sup.envInt("SEED_ROWS", 1_000_000);
    const lag_n = sup.envInt("N", 300);
    const burst = sup.envInt("BURST", 3000);

    var p = try cl.Cluster.init(a, std.testing.io, "duck_replica_perf_p");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_replica_perf_s");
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
    const pc = try ep.Conn.open(p.io, a, try p.mainSock());
    defer pc.close();
    _ = try pc.ok(try std.fmt.allocPrint(a, "INSERT INTO kv SELECT range, 'seed-' || range FROM range(0, {d})", .{seed_rows}));

    // Snapshot: from starting the standby to its DuckDB holding the seed rows.
    const t0 = sup.nowMs(p.io);
    try s.startStandby(&p, "");
    try s.waitListening(try s.mainSock(), 1200);
    const sc = try ep.Conn.open(s.io, a, try s.mainSock());
    defer sc.close();
    while (!try visible(sc, seed_rows - 1, a)) sup.sleepMs(p.io, 5);
    const snap_total_ms = sup.nowMs(p.io) - t0;
    const sst = try s.psql(s.db_name, "SELECT duck.replication_status()");

    // Lag: one autocommit insert on the primary, then poll the standby until the row shows.
    const lags = try a.alloc(u64, lag_n);
    for (0..lag_n) |i| {
        const k = seed_rows + i;
        _ = try pc.ok(try std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, 'lag')", .{k}));
        const c0 = sup.nowMs(p.io);
        while (!try visible(sc, k, a)) {}
        lags[i] = @intFromFloat((sup.nowMs(p.io) - c0) * 1000.0);
    }
    std.mem.sort(u64, lags, {}, std.sort.asc(u64));

    // Apply throughput: a burst of autocommit inserts as fast as the primary takes them, and the
    // time until the standby has the last one.
    const first = seed_rows + lag_n;
    const b0 = sup.nowMs(p.io);
    for (0..burst) |i| _ = try pc.ok(try std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, 'burst')", .{first + i}));
    const primary_ms = sup.nowMs(p.io) - b0;
    while (!try visible(sc, first + burst - 1, a)) sup.sleepMs(p.io, 1);
    const replica_ms = sup.nowMs(p.io) - b0;

    sup.perfLine("replica snapshot: {d} rows, {d} bytes copied in {d} ms (server side), standby start to rows visible {d:.0} ms", .{ seed_rows, statusField(sst, "snapshot_bytes"), statusField(sst, "snapshot_ms"), snap_total_ms });
    sup.perfLine("replica lag, commit on primary to visible on standby: {d} commits, p50 {d} us, p90 {d} us, p99 {d} us, max {d} us", .{ lag_n, lags[lag_n / 2], lags[lag_n * 9 / 10], lags[@min(lag_n - 1, lag_n * 99 / 100)], lags[lag_n - 1] });
    sup.perfLine("replica apply: burst of {d} autocommit inserts, primary {d:.0} commits/s, standby caught up after {d:.0} ms ({d:.0} commits/s end to end)", .{ burst, @as(f64, @floatFromInt(burst)) / (primary_ms / 1000.0), replica_ms, @as(f64, @floatFromInt(burst)) / (replica_ms / 1000.0) });
    s.stop();
    p.stop();
    failed = false;
}
