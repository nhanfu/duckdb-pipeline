const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "table with REPLICA IDENTITY USING INDEX (no primary key) applies DELETE and UPDATE" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var c = try cl.Cluster.init(arena.allocator(), std.testing.io, "identity_index");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'u:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE u(id int NOT NULL, a text, b text)");
    _ = try c.psql(db, "CREATE UNIQUE INDEX u_id_idx ON u(id)");
    _ = try c.psql(db, "ALTER TABLE u REPLICA IDENTITY USING INDEX u_id_idx");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE u");
    _ = try c.psql(db, "INSERT INTO u VALUES (1, 'a', 'x'), (2, 'b', NULL)");

    try c.waitEndpoint("SELECT count(*) FROM u", "2", 60);
    _ = try c.psql(db, "DELETE FROM u WHERE id = 1");
    try c.waitEndpoint("SELECT count(*) FROM u", "1", 60);
    _ = try c.psql(db, "UPDATE u SET b = 'z' WHERE id = 2");
    try c.waitEndpoint("SELECT count(*) FROM u", "1", 60);
    try c.waitEndpoint("SELECT b FROM u WHERE id = 2", "z", 60);
    failed = false;
}
