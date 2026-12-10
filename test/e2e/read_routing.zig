const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "SELECT is routed to DuckDB with route_reads, catalog and non-replicated tables stay in Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "read_routing");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, {d}) g", .{base}));
    _ = try c.psql(db, "CREATE TABLE plain(x int)");
    _ = try c.psql(db, "INSERT INTO plain VALUES (7)");
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    const out = try c.query("INSERT INTO orders VALUES (9000001, 'api', 42.5, 'marker', TIMESTAMPTZ '2026-12-08 00:00:00+00', true)");
    try cl.expect(std.mem.startsWith(u8, out, "C INSERT 0 1"), "write to DuckDB returned '{s}'", .{out});

    const routed = try c.psql(db, "SET duck.route_reads = on; SELECT count(*) FROM orders");
    const routed_last = cl.lastLine(routed);
    try cl.expect(std.mem.eql(u8, routed_last, try std.fmt.allocPrint(a, "{d}", .{base + 1})), "routed count {s}, want {d}", .{ routed_last, base + 1 });

    const mark = cl.lastLine(try c.psql(db, "SET duck.route_reads = on; SELECT status FROM orders WHERE id = 9000001"));
    try cl.expect(std.mem.eql(u8, mark, "marker"), "routed row not readable: '{s}'", .{mark});

    const direct = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM orders"));
    try cl.expect(std.mem.eql(u8, direct, try std.fmt.allocPrint(a, "{d}", .{base})), "route_reads off gave {s}, want {d}", .{ direct, base });

    const catalog = cl.lastLine(try c.psql(db, "SET duck.route_reads = on; SELECT count(*) > 0 FROM pg_class"));
    try cl.expect(std.mem.eql(u8, catalog, "t"), "catalog query did not reach Postgres: '{s}'", .{catalog});

    const fallback = cl.lastLine(try c.psql(db, "SET duck.route_reads = on; SELECT x FROM plain"));
    try cl.expect(std.mem.eql(u8, fallback, "7"), "non-replicated table did not fall back to Postgres: '{s}'", .{fallback});
    failed = false;
}
