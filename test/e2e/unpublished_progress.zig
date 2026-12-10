const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 100;
const noise = 3000;

test "WAL of an unpublished table is acknowledged so the slot keeps up with the current WAL position" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "unpublished_progress");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE readings(id int4 PRIMARY KEY, v text)");
    _ = try c.psql(db, "CREATE TABLE noise(id int4 PRIMARY KEY, v text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, 'base' FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) FROM readings", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO noise SELECT g, repeat('x', 200) FROM generate_series(1, {d}) g", .{noise}));

    var advanced = false;
    for (0..60) |_| {
        const v = try c.psql(db, "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) FROM pg_replication_slots WHERE slot_name = 'duck_ext_slot'");
        if (std.mem.eql(u8, v, "t")) {
            advanced = true;
            break;
        }
        c.sleepSec(1);
    }
    try cl.expect(advanced, "confirmed position did not catch up with WAL after writes to an unpublished table", .{});
    failed = false;
}
