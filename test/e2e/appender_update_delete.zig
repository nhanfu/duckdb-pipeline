const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "appender table applies UPDATE and DELETE and matches the expected row counts in DuckDB" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "appender_update_delete");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE readings(device_id int4 NOT NULL, sensor_id int2 NOT NULL, ts timestamptz NOT NULL, value float8, quality int2, note text, PRIMARY KEY(device_id, sensor_id, ts))");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, 0, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, 0, 'base' FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) FROM readings", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql(db, "UPDATE readings SET note = 'edited' WHERE device_id <= 10");
    _ = try c.psql(db, "DELETE FROM readings WHERE device_id BETWEEN 11 AND 20");
    _ = try c.psql(db, "INSERT INTO readings SELECT g, 1, timestamptz '2026-12-08 00:00:00+00' + (g * interval '1 millisecond'), g, 1, 'new' FROM generate_series(5001, 5005) g");

    var flushed = false;
    for (0..60) |_| {
        const v = try c.psql(db, "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) FROM pg_replication_slots WHERE slot_name = 'duck_ext_slot'");
        if (std.mem.eql(u8, v, "t")) {
            flushed = true;
            break;
        }
        c.sleepSec(1);
    }
    try cl.expect(flushed, "replicator did not flush all WAL", .{});

    c.stop();
    const file = c.path("replica.duckdb") catch unreachable;
    const want: usize = base - 10 + 5;
    const count = try c.duckdbCli(file, "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, count, try std.fmt.allocPrint(a, "{d}", .{want})), "DuckDB row count {s}, want {d}", .{ count, want });
    const updated = try c.duckdbCli(file, "SELECT count(*) FROM readings WHERE note = 'edited'");
    try cl.expect(std.mem.eql(u8, updated, "10"), "updated rows {s}, want 10", .{updated});
    const deleted = try c.duckdbCli(file, "SELECT count(*) FROM readings WHERE device_id BETWEEN 11 AND 20");
    try cl.expect(std.mem.eql(u8, deleted, "0"), "{s} rows not deleted", .{deleted});
    failed = false;
}
