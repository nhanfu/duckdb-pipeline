const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: COPY into a partition table under duckdb_only, per test_id files" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_partition_duckdb_only_throughput");
    var failed = true;
    defer c.deinit(failed);

    const stream = sup.envInt("STREAM", 1_000_000);
    const keys = sup.envInt("KEYS", 20);
    const max_open = sup.envInt("MAX_OPEN", keys);
    const binary = sup.envInt("BINARY", 0) == 1;
    const bin_rows = sup.envInt("BIN_ROWS", 100_000);
    const wait_s = sup.envInt("WAIT_S", 600);
    const port = @as(u16, @intCast(sup.envInt("P1", 9621)));
    if (keys < 1 or keys > 64) return cl.fail("KEYS must be in 1..64", .{});
    if (stream < keys) return cl.fail("STREAM must be at least KEYS", .{});
    const db = c.db_name;
    c.ep_port = port;

    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender only=on listen=127.0.0.1:{d}
        \\partition db={s} name=tests1 key=test_id file=tests/test_{{key}}.duckdb max-open-files={d} writer=appender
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

    var counts: [65]u64 = @splat(0);
    var sums: [65]u64 = @splat(0);
    for (1..stream + 1) |i| {
        const j = i % keys + 1;
        counts[j] += 1;
        sums[j] += i;
    }

    const start = sup.nowMs(c.io);
    const tag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (id, test_id, value, ts, note) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    const end = sup.nowMs(c.io);
    try cl.expect(std.mem.eql(u8, tag, try std.fmt.allocPrint(a, "COPY {d}", .{stream})), "command tag was '{s}'", .{tag});

    const key_list = try sup.keyList(a, keys);
    const ep_sql = try std.fmt.allocPrint(a, "SELECT test_id, count(*), sum(id) FROM readings WHERE test_id IN ({s}) GROUP BY 1 ORDER BY 1", .{key_list});
    const ep = try c.query(ep_sql);
    for (1..keys + 1) |j| {
        const want = try std.fmt.allocPrint(a, "{d}\t{d}\t{d}", .{ j, counts[j], sums[j] });
        const got = cl.Cluster.line(ep, j + 1);
        try cl.expect(std.mem.eql(u8, got, want), "endpoint row for test {d} is [{s}], want [{s}]", .{ j, got, want });
    }
    const pg_raw = try c.psql(db, try std.fmt.allocPrint(a, "SET duck.route_reads = on; {s}", .{ep_sql}));
    const pg_routed = std.mem.trimStart(u8, pg_raw, "SET\n");
    try cl.expect(sup.samePipeRows(pg_routed, ep), "Postgres route_reads and the endpoint differ by test_id", .{});
    const heap = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM readings"));
    try cl.expect(std.mem.eql(u8, heap, "0"), "Postgres heap received {s} rows although only=on", .{heap});

    const ms = end - start;
    const rate = @as(f64, @floatFromInt(stream)) * 1000.0 / ms;
    var total: usize = stream;

    if (binary) {
        const bin = try c.path("stream.bin");
        _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT g::bigint AS id, (g % {d} + 1)::int4 AS test_id, (g * 0.5)::float8 AS value, timestamptz '2026-12-07 00:00:00+00' AS ts, 'stream'::text AS note FROM generate_series({d} + 1, {d} + {d}) g) TO '{s}' (FORMAT binary)", .{ keys, stream, stream, bin_rows, bin }));
        const bstart = sup.nowMs(c.io);
        const btag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (id, test_id, value, ts, note) FROM '{s}' (FORMAT binary)", .{bin}));
        const bend = sup.nowMs(c.io);
        try cl.expect(std.mem.eql(u8, btag, try std.fmt.allocPrint(a, "COPY {d}", .{bin_rows})), "binary command tag was '{s}'", .{btag});
        const got = try c.scalar(try std.fmt.allocPrint(a, "SELECT count(*) FROM readings WHERE test_id IN ({s})", .{key_list}));
        const want = stream + bin_rows;
        try cl.expect(std.mem.eql(u8, got, try std.fmt.allocPrint(a, "{d}", .{want})), "after binary COPY the endpoint counts {s}, want {d}", .{ got, want });
        const bms = bend - bstart;
        const brate = @as(f64, @floatFromInt(bin_rows)) * 1000.0 / bms;
        sup.perfLine("COPY binary into the partition table (only=on, {d} test_id, max-open-files={d}): {d} rows in {d:.0} ms, about {d:.0} rows/s", .{ keys, max_open, bin_rows, bms, brate });
        total += bin_rows;
    }

    c.stop();
    var file_sum: u64 = 0;
    for (1..keys + 1) |j| {
        const f = try c.path(try std.fmt.allocPrint(a, "tests/test_{d}.duckdb", .{j}));
        try cl.expect(c.fileExists(f), "missing partition file for test {d}", .{j});
        file_sum += try std.fmt.parseInt(u64, try c.duckdbCli(f, "SELECT count(*) FROM readings"), 10);
    }
    try cl.expect(file_sum == total, "partition files hold {d} rows, want {d}", .{ file_sum, total });
    const main_rows = try c.duckdbCli(try c.path(try std.fmt.allocPrint(a, "{s}.duckdb", .{db})), "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, main_rows, "0"), "main DuckDB holds {s} partition rows", .{main_rows});

    sup.perfLine("COPY CSV into the partition table (only=on, {d} test_id, max-open-files={d}): {d} rows in {d:.0} ms, about {d:.0} rows/s (end to end, until the tag)", .{ keys, max_open, stream, ms, rate });
    failed = false;
}
