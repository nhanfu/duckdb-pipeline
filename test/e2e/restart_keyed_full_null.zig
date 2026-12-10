const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "after a restart, update and delete on a row with NULL and a primary key are applied correctly" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var c = try cl.Cluster.init(arena.allocator(), std.testing.io, "restart_keyed_full_null");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'kv:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(db, "ALTER TABLE kv REPLICA IDENTITY FULL");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    _ = try c.psql(db, "INSERT INTO kv VALUES (1, NULL), (2, 'b')");
    try c.waitEndpoint("SELECT count(*) FROM kv", "2", 60);

    c.stop();
    try c.restart();

    _ = try c.psql(db, "UPDATE kv SET v = 'c' WHERE k = 1");
    try c.waitEndpoint("SELECT v FROM kv WHERE k = 1", "c", 60);
    try c.waitEndpoint("SELECT count(*) FROM kv", "2", 60);
    _ = try c.psql(db, "DELETE FROM kv WHERE k = 1");
    try c.waitEndpoint("SELECT count(*) FROM kv", "1", 60);
    failed = false;
}
