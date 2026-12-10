const std = @import("std");
const cl = @import("../framework/cluster.zig");

fn containsInOrder(text: []const u8, needles: []const []const u8) bool {
    var rest = text;
    for (needles) |n| {
        const i = std.mem.indexOf(u8, rest, n) orelse return false;
        rest = rest[i + n.len ..];
    }
    return true;
}

test "COPY CSV with a bad row is rejected by DuckDB with a clear error, changes no rows, and rolls back inside a transaction" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_csv_bad_row");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    try c.init_db("duck.tables = 'bad_t:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE bad_t(id bigint PRIMARY KEY, qty int4, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE bad_t");
    try c.waitEndpoint("SELECT count(*) FROM bad_t", "0", 60);

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    const good = try c.writeWork("good.csv", "1,10,a\n2,20,b\n3,30,c\n");
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy bad_t (id, qty, note) FROM '{s}' (FORMAT csv)", .{good}));
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM bad_t"), "3"), "valid COPY CSV did not insert 3 rows", .{});

    const nonnum = try c.writeWork("nonnum.csv", "10,1,x\n11,abc,y\n12,3,z\n");
    const fields = try c.writeWork("fields.csv", "20,1,x\n21,2\n22,3,z\n");

    try expectFail(&c, a, db, "non-numeric value", nonnum, "FORMAT csv", &.{ "rejected by DuckDB", "Could not convert string \"abc\"" });
    try expectFail(&c, a, db, "wrong field count", fields, "FORMAT csv", &.{ "rejected by DuckDB", "Expected Number of Columns: 3 Found: 2" });

    const script = try c.writeWork("txn.sql", try std.fmt.allocPrint(a, "BEGIN;\nINSERT INTO bad_t VALUES (100, 1, 'in transaction');\n\\copy bad_t (id, qty, note) FROM '{s}' (FORMAT csv)\nCOMMIT;\n", .{nonnum}));
    const txn = try c.psqlFileOutcome(db, script);
    try cl.expect(!txn.ok, "COPY with a bad row inside a transaction did not fail", .{});
    try cl.expect(std.mem.indexOf(u8, txn.err, "rejected by DuckDB") != null, "COPY inside a transaction gave no DuckDB error: {s}", .{txn.err});
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM bad_t"), "3"), "transaction with a failed COPY was not rolled back fully", .{});

    try expectFail(&c, a, db, "HEADER match", good, "FORMAT csv, HEADER match", &.{"duckdb_only = on"});
    try expectFail(&c, a, db, "FORCE_NULL", good, "FORMAT csv, FORCE_NULL (note)", &.{"duckdb_only = on"});

    const left = try c.countPgdata("duck_copy_*");
    try cl.expect(left == 0, "{d} temporary COPY CSV files left after errors", .{left});
    const pg = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM bad_t"));
    try cl.expect(std.mem.eql(u8, pg, "0"), "Postgres received rows although duckdb_only is on: {s}", .{pg});
    failed = false;
}

fn expectFail(c: *cl.Cluster, a: std.mem.Allocator, db: []const u8, label: []const u8, file: []const u8, opts: []const u8, patterns: []const []const u8) !void {
    const sql = try std.fmt.allocPrint(a, "\\copy bad_t (id, qty, note) FROM '{s}' ({s})", .{ file, opts });
    const out = try c.psqlOutcome(db, sql);
    try cl.expect(!out.ok, "{s}: COPY succeeded but must fail", .{label});
    try cl.expect(containsInOrder(out.err, patterns), "{s}: unexpected error text: {s}", .{ label, out.err });
    const n = try c.scalar("SELECT count(*) FROM bad_t");
    try cl.expect(std.mem.eql(u8, n, "3"), "{s}: DuckDB row count changed to {s} after failed COPY", .{ label, n });
}
