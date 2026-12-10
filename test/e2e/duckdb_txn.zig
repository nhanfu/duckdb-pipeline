const std = @import("std");
const cl = @import("../framework/cluster.zig");

const base = 1000;

test "ROLLBACK and failures inside a transaction undo DML and DDL on DuckDB, and COMMIT applies both" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckdb_txn");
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

    _ = try c.psql(db, "BEGIN; INSERT INTO orders VALUES (9000001, 'rb', 1, 'new', now(), false); ROLLBACK;");
    try hasRow(&c, 9000001, "0");

    _ = try c.psql(db, "BEGIN; INSERT INTO orders VALUES (9000002, 'cm', 1, 'new', now(), false); COMMIT;");
    try hasRow(&c, 9000002, "1");

    try cl.expect(c.psqlFails(db, "BEGIN; INSERT INTO orders VALUES (9000003, 'err', 1, 'new', now(), false); INSERT INTO orders VALUES (1, 'dup', 1, 'new', now(), false); COMMIT;"), "duplicate key inside a transaction did not fail", .{});
    try hasRow(&c, 9000003, "0");

    _ = try c.psql(db, "BEGIN; INSERT INTO orders VALUES (9000004, 'ddl', 1, 'new', now(), false); CREATE TABLE tx_rb(a int); ROLLBACK;");
    try hasRow(&c, 9000004, "0");
    const dk_tx_rb = try c.query("SELECT count(*) AS n FROM tx_rb");
    try cl.expect(std.mem.startsWith(u8, dk_tx_rb, "E"), "ROLLBACK did not undo CREATE TABLE on DuckDB: {s}", .{dk_tx_rb});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'tx_rb'"), "0"), "Postgres still has tx_rb after ROLLBACK", .{});

    _ = try c.psql(db, "BEGIN; CREATE TABLE tx_ok(a int); INSERT INTO tx_ok VALUES (5); COMMIT;");
    try c.waitEndpoint("SELECT a FROM tx_ok", "5", 60);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'tx_ok'"), "1"), "Postgres has no table tx_ok", .{});

    try cl.expect(c.psqlFails(db, "CREATE TABLE tx_bad(a int) WITH (fillfactor = 50)"), "DDL rejected by DuckDB succeeded on Postgres", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'tx_bad'"), "0"), "Postgres kept tx_bad after DuckDB rejected it", .{});
    failed = false;
}

fn hasRow(c: *cl.Cluster, id: usize, want: []const u8) !void {
    const sql = try std.fmt.allocPrint(c.gpa, "SELECT count(*) AS n FROM orders WHERE id = {d}", .{id});
    try c.waitEndpoint(sql, want, 60);
}
