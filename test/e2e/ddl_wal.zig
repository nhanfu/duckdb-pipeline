const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "DDL on a replicated table goes through WAL, DDL on other tables is filtered out, and DML after DDL matches" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "ddl_wal");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c', g::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series(1, {d}) g", .{base}));
    try c.waitEndpoint("SELECT count(*) AS n FROM orders", try std.fmt.allocPrint(a, "{d}", .{base}), 90);

    _ = try c.psql(db, "ALTER TABLE orders ADD COLUMN note2 text");
    _ = try c.psql(db, "CREATE TABLE extra(a int)");
    _ = try c.psql(db, "UPDATE orders SET note2 = 'x' WHERE id = 1");
    _ = try c.psql(db, "INSERT INTO orders (id, customer, amount, status, updated_at, paid, note2) VALUES (9000001, 'a', 1, 'new', now(), false, 'n2')");

    const sum = "SELECT count(*) || '|' || count(note2) FROM orders";
    var pg_v: []const u8 = "";
    var dk_v: []const u8 = "";
    for (0..90) |_| {
        pg_v = try c.psql(db, sum);
        dk_v = cl.Cluster.line(c.query(sum) catch "", 2);
        if (std.mem.eql(u8, pg_v, dk_v)) break;
        c.sleepSec(1);
    }
    try cl.expect(std.mem.eql(u8, pg_v, dk_v), "orders differ after DDL: postgres={s} duckdb={s}", .{ pg_v, dk_v });

    const extra = try c.query("SELECT count(*) FROM extra");
    try cl.expect(std.mem.startsWith(u8, extra, "E"), "DuckDB has table extra although it is not in duck.tables: {s}", .{extra});
    const n2 = cl.Cluster.line(try c.query("SELECT note2 FROM orders WHERE id = 1"), 2);
    try cl.expect(std.mem.eql(u8, n2, "x"), "UPDATE of the new column did not reach DuckDB: '{s}'", .{n2});
    failed = false;
}
