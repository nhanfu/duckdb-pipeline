const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "ALTER REPLICA IDENTITY goes through Postgres while duckdb_only is on and does not stall the replicator" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "replica_identity_ddl");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'noid:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE noid(a int, b text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE noid");
    _ = try c.psql(db, "INSERT INTO noid SELECT g, 'x' || g FROM generate_series(1, 10) g");
    try c.waitEndpoint("SELECT count(*) FROM noid", "10", 60);

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    _ = try c.psql(db, "ALTER TABLE noid REPLICA IDENTITY FULL");
    const ri = try c.psql(db, "SELECT relreplident FROM pg_class WHERE relname = 'noid'");
    try cl.expect(std.mem.eql(u8, ri, "f"), "replica identity did not change to FULL: {s}", .{ri});

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = off");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    _ = try c.psql(db, "INSERT INTO noid VALUES (100, 'after')");
    try c.waitEndpoint("SELECT count(*) FROM noid", "11", 60);
    failed = false;
}
