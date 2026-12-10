const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "duckdb_only routes INSERT, UPDATE and DELETE to DuckDB, applies DDL to both, and rolls back DDL DuckDB rejects" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckdb_only");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    _ = try c.psql(db, "INSERT INTO orders VALUES (9000001, 'api', 42.5, 'new', TIMESTAMPTZ '2026-12-08 00:00:00+00', true)");
    _ = try c.psql(db, "UPDATE orders SET status = 'paid' WHERE id = 1");
    _ = try c.psql(db, "DELETE FROM orders WHERE id = 2");

    const dk_count = cl.Cluster.line(try c.query("SELECT count(*) AS n FROM orders"), 2);
    try cl.expect(std.mem.eql(u8, dk_count, try std.fmt.allocPrint(a, "{d}", .{base})), "DuckDB count {s} after insert and delete, want {d}", .{ dk_count, base });
    try c.waitEndpoint("SELECT status FROM orders WHERE id = 1", "paid", 60);

    const pg_count = try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM orders");
    try cl.expect(std.mem.eql(u8, cl.lastLine(pg_count), try std.fmt.allocPrint(a, "{d}", .{base})), "Postgres changed although duckdb_only is on: {s}", .{pg_count});

    _ = try c.psql(db, "CREATE TABLE zz(a int)");
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'zz'"), "1"), "Postgres has no table zz after DDL", .{});
    const dk_zz = cl.Cluster.line(try c.query("SELECT count(*) AS n FROM zz"), 2);
    try cl.expect(std.mem.eql(u8, dk_zz, "0"), "DuckDB has no table zz after DDL: '{s}'", .{dk_zz});

    try cl.expect(c.psqlFails(db, "CREATE TABLE zz2(a int) WITH (fillfactor = 50)"), "DDL rejected by DuckDB succeeded on Postgres", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'zz2'"), "0"), "Postgres kept zz2 after DuckDB rejected it", .{});
    failed = false;
}
