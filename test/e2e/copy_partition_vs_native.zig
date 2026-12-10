const std = @import("std");
const cl = @import("../framework/cluster.zig");

const p1: u16 = 9623;
const n_rows = 200000;

test "COPY CSV into a partition file gives the same result as DuckDB's own COPY on the same data" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_partition_vs_native");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    c.ep_port = p1;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=readings:appender only=on listen=127.0.0.1:{d}\npartition db={s} name=tests1 key=test_id file=tests/test_{{key}}.duckdb max-open-files=2 writer=appender\ntable db={s} name=readings write=partition:tests1>appender read=partition:tests1\n", .{ db, p1, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    const csv = try c.path("src.csv");
    const gen = try std.fmt.allocPrint(a, "COPY (SELECT i AS id, 1 AS test_id, i * 0.5 AS value, TIMESTAMPTZ '2026-12-07 00:00:00+00' AS ts, CASE WHEN i % 7 = 0 THEN NULL ELSE 'n' || i END AS note FROM range(1, {d} + 1) t(i)) TO '{s}' (FORMAT csv, HEADER false)", .{ n_rows, csv });
    const native = try c.path("native.duckdb");
    _ = try c.duckdbCli(native, try std.fmt.allocPrint(a, "{s}; CREATE TABLE readings(id BIGINT PRIMARY KEY, test_id INTEGER NOT NULL, value DOUBLE, ts TIMESTAMPTZ, note VARCHAR); COPY readings FROM '{s}' (FORMAT CSV);", .{ gen, csv }));
    const want = std.mem.trim(u8, try c.duckdbCli(native, "SELECT concat_ws(',', count(*), sum(id), CAST(sum(value) * 2 AS BIGINT), count(note), count(ts)) FROM readings"), "\"");

    _ = try c.psql(db, "CREATE TABLE readings(id bigint PRIMARY KEY, test_id int4 NOT NULL, value float8, ts timestamptz, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings");
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    const tag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (id, test_id, value, ts, note) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    try cl.expect(std.mem.eql(u8, tag, try std.fmt.allocPrint(a, "COPY {d}", .{n_rows})), "COPY tag was '{s}'", .{tag});

    const raw = try c.psql(db, "SET duck.route_reads = on; SELECT concat_ws(',', count(*), sum(id), CAST(sum(value) * 2 AS BIGINT), count(note), count(ts)) FROM readings WHERE test_id = 1");
    const got = cl.lastLine(raw);
    try cl.expect(std.mem.eql(u8, got, want), "partition [{s}] differs from DuckDB native [{s}]", .{ got, want });
    failed = false;
}
