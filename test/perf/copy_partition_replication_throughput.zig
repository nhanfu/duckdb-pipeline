const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: COPY into Postgres replicated into partition files (only=off)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_partition_replication_throughput");
    var failed = true;
    defer c.deinit(failed);

    const stream = sup.envInt("STREAM", 1_000_000);
    const keys = sup.envInt("KEYS", 20);
    const max_open = sup.envInt("MAX_OPEN", keys);
    const wait_s = sup.envInt("WAIT_S", 600);
    const port = @as(u16, @intCast(sup.envInt("P1", 9622)));
    if (keys < 1 or keys > 64) return cl.fail("KEYS must be in 1..64", .{});
    if (stream < keys) return cl.fail("STREAM must be at least KEYS", .{});
    const db = c.db_name;
    c.ep_port = port;

    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender only=off listen=127.0.0.1:{d}
        \\partition db={s} name=tests1 key=test_id file=tests/test_{{key}}.duckdb max-open-files={d}
        \\table db={s} name=readings write=partition:tests1>appender read=partition:tests1
        \\
    , .{ db, port, db, max_open, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(id bigint PRIMARY KEY, test_id int4 NOT NULL, value double precision, ts timestamptz, note text)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..wait_s) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    const csv = try sup.genCsv(&c, a, "stream.csv", try std.fmt.allocPrint(a, "SELECT i AS id, i % {d} + 1 AS test_id, i * 0.5 AS value, TIMESTAMPTZ '2026-12-07 00:00:00+00' AS ts, 'stream' AS note FROM range(1, {d} + 1) t(i)", .{ keys, stream }));

    const key_list = try sup.keyList(a, keys);
    const start = sup.nowMs(c.io);
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (id, test_id, value, ts, note) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    const copy_ms = sup.nowMs(c.io) - start;
    _ = try sup.pollScalar(&c, try std.fmt.allocPrint(a, "SELECT count(*) FROM readings WHERE test_id IN ({s})", .{key_list}), try std.fmt.allocPrint(a, "{d}", .{stream}), wait_s * 1000);
    const ms = sup.nowMs(c.io) - start;

    const pg_raw = try c.psql(db, "SET duck.route_reads = off; SELECT test_id, count(*), sum(id) FROM readings GROUP BY 1 ORDER BY 1");
    const pg = std.mem.trimStart(u8, pg_raw, "SET\n");
    const ep = try c.query(try std.fmt.allocPrint(a, "SELECT test_id, count(*), sum(id) FROM readings WHERE test_id IN ({s}) GROUP BY 1 ORDER BY 1", .{key_list}));
    try cl.expect(sup.samePipeRows(pg, ep), "Postgres and the endpoint differ by test_id", .{});
    const heap = try c.psql(db, "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, heap, try std.fmt.allocPrint(a, "{d}", .{stream})), "Postgres heap holds {s} rows, want {d}", .{ heap, stream });

    c.stop();
    var file_sum: u64 = 0;
    for (1..keys + 1) |j| {
        const f = try c.path(try std.fmt.allocPrint(a, "tests/test_{d}.duckdb", .{j}));
        try cl.expect(c.fileExists(f), "missing partition file for test {d}", .{j});
        file_sum += try std.fmt.parseInt(u64, try c.duckdbCli(f, "SELECT count(*) FROM readings"), 10);
    }
    try cl.expect(file_sum == stream, "partition files hold {d} rows, want {d}", .{ file_sum, stream });
    const main_rows = try c.duckdbCli(try c.path(try std.fmt.allocPrint(a, "{s}.duckdb", .{db})), "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, main_rows, "0"), "main DuckDB holds {s} partition rows", .{main_rows});

    const rate = @as(f64, @floatFromInt(stream)) * 1000.0 / ms;
    sup.perfLine("COPY CSV into the partition table through replication (only=off, {d} test_id, max-open-files={d}): {d} rows in {d:.0} ms, about {d:.0} rows/s (COPY into Postgres took {d:.0} ms, then waiting for the endpoint)", .{ keys, max_open, stream, ms, rate, copy_ms });
    failed = false;
}
