const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: charge/discharge schedule replicated and read back, optionally partitioned" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_charge_discharge");
    var failed = true;
    defer c.deinit(failed);

    const port = @as(u16, @intCast(sup.envInt("EPORT", 9607)));
    const tests = sup.envInt("TESTS", 8);
    const points = sup.envInt("POINTS", 500_000);
    const ppc = sup.envInt("PPC", 2000);
    const batch = sup.envInt("BATCH", 50_000);
    const max_open = sup.envInt("MAXOPEN", 4);
    const chart_runs = sup.envInt("CHART_RUNS", 5);
    const chart_max = sup.envInt("CHART_MAX", 2500);
    const chart_last = sup.envInt("CHART_LAST", 10);
    const budget_ms = sup.envInt("CHART_BUDGET_MS", 1000);
    const partitioned = sup.envInt("PARTITIONED", 1) == 1;
    if (points % ppc != 0) return cl.fail("POINTS must be a multiple of PPC", .{});
    const db = c.db_name;
    c.ep_port = port;

    const head = try std.fmt.allocPrint(a, "db={s} tables=testlist_table:appender,iv_basic_table:appender listen=127.0.0.1:{d}\n", .{ db, port });
    const part_lines = if (partitioned) try std.fmt.allocPrint(a, "partition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb max-open-files={d}\ntable db={s} name=iv_basic_table write=partition:tests>appender read=partition:tests\n", .{ db, max_open, db }) else "";
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "{s}{s}", .{ head, part_lines }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE testlist_table(test_id int4 PRIMARY KEY, status text NOT NULL)");
    _ = try c.psql(db, sup.charge_table_ddl);
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE testlist_table, iv_basic_table", .{db}));
    for (1..tests + 1) |t| {
        _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO testlist_table VALUES ({d}, 'running')", .{100 + t}));
    }

    const threads = try a.alloc(std.Thread, tests);
    const writers = try a.alloc(sup.ChargeWriter, tests);
    const start = sup.nowMs(c.io);
    for (0..tests) |i| {
        writers[i] = .{ .c = c, .tid = 100 + i + 1, .points = points, .batch = batch, .ppc = ppc };
        threads[i] = try std.Thread.spawn(.{}, sup.ChargeWriter.main, .{&writers[i]});
    }
    for (threads) |t| t.join();
    const written = sup.nowMs(c.io);
    for (writers) |w| {
        if (w.err) |e| return cl.fail("writer for test {d} failed: {s}", .{ w.tid, @errorName(e) });
    }
    try c.waitFlush();
    const flushed = sup.nowMs(c.io);
    const total = tests * points;
    const secs = (written - start) / 1000.0;
    sup.perfLine("write to PG: {d} rows in {d:.1} s, about {d:.0} rows/s", .{ total, secs, @as(f64, @floatFromInt(total)) / secs });
    sup.perfLine("replicator caught up {d:.1} s after the writes finished (overall {d:.0} rows/s from the first write)", .{ (flushed - written) / 1000.0, @as(f64, @floatFromInt(total)) * 1000.0 / (flushed - start) });

    for (1..tests + 1) |t| {
        const id = 100 + t;
        const want = try c.psql(db, try std.fmt.allocPrint(a, "SELECT count(*) || '|' || sum(point) || '|' || sum(cycle) || '|' || count(*) FILTER (WHERE step = 'charge') FROM iv_basic_table WHERE test_id = {d}", .{id}));
        const got = cl.Cluster.line(try c.query(try std.fmt.allocPrint(a, "SELECT count(*), sum(point), sum(cycle), count(*) FILTER (WHERE step = 'charge') FROM iv_basic_table WHERE test_id = {d}", .{id})), 2);
        try cl.expect(sup.eqPipe(want, got), "test {d}: endpoint [{s}] differs from Postgres [{s}]", .{ id, got, want });
    }
    std.debug.print("reads per test_id match Postgres ({d} tests, {d} points per test, {d} points per cycle)\n", .{ tests, points, ppc });

    const ids = try sup.rangeList(a, 101, tests);
    const pg_all = try c.psql(db, try std.fmt.allocPrint(a, "SELECT count(*) FROM iv_basic_table WHERE test_id IN ({s})", .{ids}));
    const ep_all = try c.scalar(try std.fmt.allocPrint(a, "SELECT count(*) FROM iv_basic_table WHERE test_id IN ({s})", .{ids}));
    try cl.expect(std.mem.eql(u8, ep_all, pg_all), "IN over all tests: endpoint {s}, Postgres {s}", .{ ep_all, pg_all });
    try cl.expect(std.mem.eql(u8, ep_all, try std.fmt.allocPrint(a, "{d}", .{total})), "IN over all tests gave {s} rows, want {d}", .{ ep_all, total });

    const last_cycle: i64 = @as(i64, @intCast(points / ppc)) - 1;
    const first_cycle = last_cycle - @as(i64, @intCast(chart_last)) + 1;
    const stride = (chart_last * ppc + chart_max - 1) / chart_max;
    std.debug.print("query-charts: last {d} cycles ({d}..{d}), maxCount {d}, stride {d}, {d} runs per test\n", .{ chart_last, first_cycle, last_cycle, chart_max, stride, chart_runs });

    var over: usize = 0;
    for (1..tests + 1) |t| {
        const id = 100 + t;
        const want_rows = try c.psql(db, try std.fmt.allocPrint(a, "SELECT count(*) FROM (SELECT 1 FROM iv_basic_table WHERE test_id = {d} AND cycle >= {d} AND point % {d} = 0 ORDER BY point LIMIT {d}) x", .{ id, first_cycle, stride, chart_max }));
        const want_n = try std.fmt.parseInt(usize, want_rows, 10);
        const times = try a.alloc(u64, chart_runs);
        var rows: usize = 0;
        for (times) |*tm| {
            const sql = try sup.chartSql(a, id, first_cycle, stride, chart_max);
            const s0 = sup.nowMs(c.io);
            const out = try c.query(sql);
            tm.* = @intFromFloat(sup.nowMs(c.io) - s0);
            rows = sup.dataRowCount(out);
            try cl.expect(rows == want_n, "test {d}: chart returned {d} rows, Postgres {d}", .{ id, rows, want_n });
        }
        const med = sup.median(times);
        const mx = std.mem.max(u64, times);
        std.debug.print("test {d}: {d} rows, median {d} ms, max {d} ms\n", .{ id, rows, med, mx });
        if (mx > budget_ms) over += 1;
    }
    try cl.expect(over == 0, "query-charts over the {d} ms budget for {d} tests", .{ budget_ms, over });
    std.debug.print("query-charts within the {d} ms budget for every test\n", .{budget_ms});

    c.stop();
    failed = false;
}
