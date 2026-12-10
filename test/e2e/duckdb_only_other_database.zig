const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "duckdb_only does not apply to a database other than duck.database, writes go through Postgres and replicate" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckdb_only_other_database");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'\nduck.duckdb_only = on\nduck.database = 'database_khac'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql(db, "INSERT INTO orders VALUES (9000001, 'pg', 1, 'new', now(), false)");
    _ = try c.psql(db, "UPDATE orders SET status = 'paid' WHERE id = 1");
    _ = try c.psql(db, "CREATE TABLE extra_pg(a int)");
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM orders"), try std.fmt.allocPrint(a, "{d}", .{base + 1})), "Postgres does not have the row just inserted", .{});

    try c.waitEndpoint("SELECT count(*) || '|' || max(status) FROM orders WHERE id IN (1, 9000001)", "2|paid", 60);

    _ = try c.psql(db, "SET duck.route_reads = on; SELECT count(*) FROM orders");
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM orders"), try std.fmt.allocPrint(a, "{d}", .{base + 1})), "count is wrong before the route check", .{});
    const ins = try c.query("INSERT INTO orders VALUES (9000002, 'marker', 1, 'new', now(), false)");
    try cl.expect(std.mem.startsWith(u8, ins, "C INSERT"), "marker insert through the endpoint failed: {s}", .{ins});
    const routed = cl.lastLine(try c.psql(db, "SET duck.route_reads = on; SELECT count(*) FROM orders"));
    try cl.expect(std.mem.eql(u8, routed, try std.fmt.allocPrint(a, "{d}", .{base + 1})), "SELECT on a database outside duck.database was routed to DuckDB: {s}", .{routed});

    const extra = try c.query("SELECT count(*) FROM extra_pg");
    try cl.expect(std.mem.startsWith(u8, extra, "E"), "DuckDB has table extra_pg although it is not in duck.tables", .{});
    c.stop();
    failed = false;
}
