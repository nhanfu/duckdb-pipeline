const std = @import("std");
const cl = @import("../framework/cluster.zig");
const ep = @import("../framework/epconn.zig");
const sup = @import("support.zig");

const Run = struct { commits_s: f64, p50_us: u64, p99_us: u64, batch_rows_s: f64 };

fn measure(a: std.mem.Allocator, log_on: bool, n: usize, batches: usize, batch_rows: usize) !Run {
    var c = try cl.Cluster.init(a, std.testing.io, if (log_on) "duck_log_commit_on" else "duck_log_commit_off");
    var failed = true;
    defer c.deinit(failed);
    try c.init_db(if (log_on) "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on" else "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'");
    try c.start();
    try c.waitListening(try c.mainSock(), 100);
    _ = try c.psql(c.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try c.psql(c.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try c.waitEndpoint("SELECT count(*) FROM kv", "0", 60);

    const conn = try ep.Conn.open(c.io, a, try c.mainSock());
    defer conn.close();
    const times = try a.alloc(u64, n);
    const t0 = sup.nowMs(c.io);
    for (0..n) |i| {
        const s = sup.nowMs(c.io);
        _ = try conn.ok(try std.fmt.allocPrint(a, "INSERT INTO kv VALUES ({d}, 'v')", .{i + 1}));
        times[i] = @intFromFloat((sup.nowMs(c.io) - s) * 1000.0);
    }
    const single_ms = sup.nowMs(c.io) - t0;
    std.mem.sort(u64, times, {}, std.sort.asc(u64));

    const t1 = sup.nowMs(c.io);
    var key: usize = n + 1;
    for (0..batches) |_| {
        _ = try conn.ok("BEGIN");
        _ = try conn.ok(try std.fmt.allocPrint(a, "INSERT INTO kv SELECT range, 'b' FROM range({d}, {d})", .{ key, key + batch_rows }));
        _ = try conn.ok(try std.fmt.allocPrint(a, "UPDATE kv SET v = 'u' WHERE k BETWEEN {d} AND {d}", .{ key, key + batch_rows / 10 }));
        _ = try conn.ok("COMMIT");
        key += batch_rows;
    }
    const batch_ms = sup.nowMs(c.io) - t1;
    const want = try std.fmt.allocPrint(a, "{d}", .{n + batches * batch_rows});
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM kv"), want), "row count is wrong", .{});
    c.stop();
    failed = false;
    return .{
        .commits_s = @as(f64, @floatFromInt(n)) / (single_ms / 1000.0),
        .p50_us = times[n / 2],
        .p99_us = times[@min(n - 1, n * 99 / 100)],
        .batch_rows_s = @as(f64, @floatFromInt(batches * batch_rows)) / (batch_ms / 1000.0),
    };
}

test "perf: commit cost of the duck log (duck.log off vs on)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const n = sup.envInt("N", 3000);
    const batches = sup.envInt("BATCHES", 100);
    const batch_rows = sup.envInt("BATCH_ROWS", 1000);
    const off = try measure(a, false, n, batches, batch_rows);
    const on = try measure(a, true, n, batches, batch_rows);
    sup.perfLine("duck.log off: {d} single-row autocommit inserts at {d:.0} commits/s (p50 {d} us, p99 {d} us); {d} txns of {d} rows at {d:.0} rows/s", .{ n, off.commits_s, off.p50_us, off.p99_us, batches, batch_rows, off.batch_rows_s });
    sup.perfLine("duck.log on:  {d} single-row autocommit inserts at {d:.0} commits/s (p50 {d} us, p99 {d} us); {d} txns of {d} rows at {d:.0} rows/s", .{ n, on.commits_s, on.p50_us, on.p99_us, batches, batch_rows, on.batch_rows_s });
}
