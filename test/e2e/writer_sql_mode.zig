const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "sql writer runs insert, update and delete through the endpoint when duckdb_only is on" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var c = try cl.Cluster.init(arena.allocator(), std.testing.io, "writer_sql_mode");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'kv:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    _ = try c.psql(db, "INSERT INTO kv VALUES (1, 'a')");
    try c.waitEndpoint("SELECT count(*) FROM kv", "1", 60);

    c.stop();
    try c.appendConf("duck.tables = 'kv:sql'\nduck.duckdb_only = on\n");
    try c.restart();
    try c.waitEndpoint("SELECT count(*) FROM kv", "1", 60);

    _ = try c.psql(db, "INSERT INTO kv VALUES (2, 'b')");
    _ = try c.psql(db, "UPDATE kv SET v = 'c' WHERE k = 2");
    _ = try c.psql(db, "DELETE FROM kv WHERE k = 1");
    try c.waitEndpoint("SELECT v FROM kv WHERE k = 2", "c", 60);
    try c.waitEndpoint("SELECT count(*) FROM kv WHERE k = 1", "0", 60);
    failed = false;
}
