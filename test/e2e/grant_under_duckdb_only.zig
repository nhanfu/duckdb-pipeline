const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "GRANT and REVOKE run on Postgres while duckdb_only is on, and DuckDB changes only by the INSERT" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "grant_under_duckdb_only");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c', g::float8 FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    _ = try c.psql("postgres", "CREATE ROLE ro NOLOGIN");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "GRANT CONNECT ON DATABASE {s} TO ro", .{db}));
    _ = try c.psql(db, "GRANT USAGE ON SCHEMA public TO ro");
    _ = try c.psql(db, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO ro");
    _ = try c.psql(db, "REVOKE SELECT ON orders FROM ro");
    _ = try c.psql(db, "GRANT SELECT ON orders TO ro");
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT has_table_privilege('ro', 'orders', 'SELECT')"), "t"), "Postgres did not grant SELECT to ro", .{});

    _ = try c.psql(db, "INSERT INTO orders VALUES (9000001, 'api', 42.5)");
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base + 1}), 60);

    c.stop();
    const file = try c.path("replica.duckdb");
    const roles = try c.duckdbCli(file, "SELECT count(*) FROM orders WHERE customer = 'ro'");
    try cl.expect(std.mem.eql(u8, roles, "0"), "GRANT leaked into DuckDB: {s} rows", .{roles});
    failed = false;
}
