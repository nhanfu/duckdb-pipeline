const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "delete then reinsert of the same key and an update that changes the key are applied to an appender table" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "delete_reinsert");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'kv:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(db, "ALTER TABLE kv REPLICA IDENTITY FULL");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO kv SELECT g, 'base' FROM generate_series(1, {d}) g", .{base}));

    try c.waitEndpoint("SELECT count(*) FROM kv", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql(db, "BEGIN; DELETE FROM kv WHERE k = 1; INSERT INTO kv VALUES (1, 'again'); COMMIT;");
    _ = try c.psql(db, "DELETE FROM kv WHERE k = 2");
    _ = try c.psql(db, "INSERT INTO kv VALUES (2, 'back')");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "UPDATE kv SET k = {d} WHERE k = 3", .{base + 500}));

    try c.waitEndpoint("SELECT v FROM kv WHERE k = 1", "again", 60);
    try c.waitEndpoint("SELECT v FROM kv WHERE k = 2", "back", 60);
    try c.waitEndpoint("SELECT count(*) FROM kv", try std.fmt.allocPrint(a, "{d}", .{base}), 60);
    try c.waitEndpoint(try std.fmt.allocPrint(a, "SELECT count(*) FROM kv WHERE k = {d}", .{base + 500}), "1", 60);
    try c.waitEndpoint("SELECT count(*) FROM kv WHERE k = 3", "0", 60);
    failed = false;
}
