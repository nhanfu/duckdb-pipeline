const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "DROP TYPE IF EXISTS works on a missing type and after DROP TYPE" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var c = try cl.Cluster.init(arena.allocator(), std.testing.io, "drop_type_if_exists");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");

    _ = try c.psql(db, "DROP TYPE IF EXISTS db_log_level");
    _ = try c.psql(db, "CREATE TYPE db_log_level AS ENUM ('a', 'b')");
    _ = try c.psql(db, "DROP TYPE db_log_level");
    _ = try c.psql(db, "DROP TYPE IF EXISTS db_log_level");
    _ = try c.psql(db, "SELECT 1");
    failed = false;
}
