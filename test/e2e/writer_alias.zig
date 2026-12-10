const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "sql and removed bag writers run as appender with a warning, and replication stays in sync" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var c = try cl.Cluster.init(arena.allocator(), std.testing.io, "writer_alias");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'kv:sql,bagt:bag'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(db, "CREATE TABLE bagt(a int, b text)");
    _ = try c.psql(db, "ALTER TABLE bagt REPLICA IDENTITY FULL");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv, bagt");
    _ = try c.psql(db, "INSERT INTO kv VALUES (1, 'a'), (2, 'b')");
    _ = try c.psql(db, "INSERT INTO bagt VALUES (1, 'x'), (1, 'x')");

    try c.waitEndpoint("SELECT count(*) FROM kv", "2", 60);
    try c.waitEndpoint("SELECT count(*) FROM bagt", "2", 60);

    _ = try c.psql(db, "UPDATE kv SET v = 'c' WHERE k = 2");
    _ = try c.psql(db, "DELETE FROM kv WHERE k = 1");
    _ = try c.psql(db, "DELETE FROM bagt WHERE ctid = (SELECT min(ctid) FROM bagt)");
    try c.waitEndpoint("SELECT count(*) FROM kv", "1", 60);
    try c.waitEndpoint("SELECT v FROM kv WHERE k = 2", "c", 60);
    try c.waitEndpoint("SELECT count(*) FROM bagt", "1", 60);

    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, "warning: table kv uses the sql writer while duck.duckdb_only is off") != null, "no warning for the sql writer", .{});
    try cl.expect(std.mem.indexOf(u8, log, "warning: table bagt uses the removed bag writer") != null, "no warning for the bag writer", .{});
    failed = false;
}
