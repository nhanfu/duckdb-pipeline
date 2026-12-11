const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "endpoint reads the snapshot, writes, restricts the socket to its owner and rejects multiple statements, and keeps transactions per session" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_guards");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base}), 60);

    const ins = try c.query("INSERT INTO orders VALUES (9000001, 'api', 42.5, 'new', TIMESTAMPTZ '2026-12-08 00:00:00+00', true)");
    try cl.expect(std.mem.startsWith(u8, ins, "C INSERT 0 1"), "INSERT returned '{s}'", .{ins});
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base + 1}), 60);

    const row = try c.query("SELECT id, customer, amount, paid FROM orders WHERE id = 9000001");
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(row, 2), "9000001\tapi\t42.5\ttrue"), "written row not readable: {s}", .{row});

    const sock = try c.mainSock();
    const stat = try std.process.run(a, std.testing.io, .{ .argv = &.{ "stat", "-c", "%a", sock } });
    try cl.expect(std.mem.eql(u8, std.mem.trim(u8, stat.stdout, " \r\n\t"), "600"), "socket mode is {s}, want 600", .{stat.stdout});

    const multi = try c.query("SELECT 1; SELECT 2");
    try cl.expect(std.mem.startsWith(u8, multi, "E only one statement"), "multiple statements returned '{s}'", .{multi});

    const begin = try c.query("BEGIN");
    try cl.expect(std.mem.startsWith(u8, begin, "C BEGIN"), "BEGIN returned '{s}'", .{begin});
    const commit = try c.query("COMMIT");
    try cl.expect(std.mem.startsWith(u8, commit, "E") and std.mem.indexOf(u8, commit, "no transaction is open") != null, "COMMIT on a new session returned '{s}'", .{commit});
    failed = false;
}
