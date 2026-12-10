const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "snapshot lands in DuckDB when duckdb_only is on and later writes go to DuckDB" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "snapshot_under_duckdb_only");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint, customer text, amount double precision)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c', g::float8 FROM generate_series(1, {d}) g", .{base}));

    c.stop();
    try c.appendConf("duck.duckdb_only = on\nduck.database = 'duck_test'\n");
    try c.restart();

    try c.waitEndpoint(try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM orders", .{}), try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql(db, "INSERT INTO orders VALUES (9000001, 'api', 1)");
    const pg_count = try c.psql(db, "SELECT count(*) FROM orders");
    try cl.expect(std.mem.eql(u8, pg_count, try std.fmt.allocPrint(a, "{d}", .{base})), "INSERT with duckdb_only on still reached Postgres: {s}", .{pg_count});
    const dk_count = cl.Cluster.line(try c.query("SELECT count(*) AS n FROM orders"), 2);
    try cl.expect(std.mem.eql(u8, dk_count, try std.fmt.allocPrint(a, "{d}", .{base + 1})), "INSERT with duckdb_only on did not reach DuckDB: {s}", .{dk_count});
    c.stop();
    failed = false;
}
