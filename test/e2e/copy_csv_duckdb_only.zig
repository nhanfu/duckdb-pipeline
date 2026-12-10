const std = @import("std");
const cl = @import("../framework/cluster.zig");

const cols = "id, customer, qty, small, price, ratio, ok, flag, ts, tstz";
const rows = 1200;

const Expect = struct {
    n: []const u8,
    sum_id: []const u8,
    sum_qty: []const u8,
    rnull: []const u8,
    md5_6: []const u8,
    flag: []const u8,
    ts4: []const u8,
    tstz7: []const u8,
};

test "COPY CSV into DuckDB under duckdb_only keeps NULLs, quoting, NaN, bit, timestamps and leaves no temp files" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_csv_duckdb_only");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    try c.init_db("duck.tables = 'copy_t:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE copy_t(id bigint PRIMARY KEY, customer text, qty int4, small int2, price float8, ratio real, ok boolean, flag bit(1), ts timestamp, tstz timestamptz)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE copy_t");
    _ = try c.psql(db, "CREATE TABLE src(id bigint, customer text, qty int4, small int2, price float8, ratio real, ok boolean, flag bit(1), ts timestamp, tstz timestamptz)");
    _ = try c.psql(db, try std.fmt.allocPrint(a,
        \\INSERT INTO src SELECT g,
        \\  CASE WHEN g = 1 THEN NULL WHEN g = 2 THEN 'o''brien' WHEN g = 6 THEN 'a,b "c"' || chr(10) || 'line2' WHEN g = 8 THEN '' WHEN g = 9 THEN 'NULL' ELSE 'n' || g END,
        \\  g * 2, (g % 100)::int2,
        \\  CASE WHEN g = 3 THEN 'NaN'::float8 ELSE g * 0.5 END,
        \\  CASE WHEN g = 5 THEN NULL ELSE (g / 2.0)::real END,
        \\  g % 2 = 0,
        \\  CASE WHEN g = 1 THEN NULL WHEN g % 2 = 1 THEN B'1' ELSE B'0' END,
        \\  timestamp '1999-12-31 23:59:59.999999' + g * interval '1 second',
        \\  timestamptz '2026-12-08 00:00:00+00' + g * interval '1 minute'
        \\FROM generate_series(1, {d}) g
    , .{rows}));

    const csv1 = try c.path("src.csv");
    const csv2 = try c.path("src_pipe.csv");
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy src ({s}) TO '{s}' (FORMAT csv)", .{ cols, csv1 }));
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy src ({s}) TO '{s}' (FORMAT csv, HEADER true, DELIMITER '|', NULL 'NULL')", .{ cols, csv2 }));

    try c.waitEndpoint("SELECT count(*) FROM copy_t", "0", 60);
    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    const exp = Expect{
        .n = try c.psql(db, "SELECT count(*) FROM src"),
        .sum_id = try c.psql(db, "SELECT sum(id) FROM src"),
        .sum_qty = try c.psql(db, "SELECT sum(qty) FROM src"),
        .rnull = try c.psql(db, "SELECT count(*) FROM src WHERE ratio IS NULL"),
        .md5_6 = try c.psql(db, "SELECT md5(customer) FROM src WHERE id = 6"),
        .flag = try c.psql(db, "SELECT count(*) FROM src WHERE flag = B'1'"),
        .ts4 = try c.psql(db, "SELECT ts FROM src WHERE id = 4"),
        .tstz7 = try c.psql(db, "SELECT (extract(epoch from tstz) * 1000000)::bigint FROM src WHERE id = 7"),
    };

    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy copy_t ({s}) FROM '{s}' (FORMAT csv)", .{ cols, csv1 }));
    try check(&c, a, "csv default", exp, db);

    _ = try c.psql(db, "DELETE FROM copy_t");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM copy_t"), "0"), "DELETE on DuckDB did not remove all rows", .{});

    const tag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy copy_t ({s}) FROM '{s}' (FORMAT csv, HEADER true, DELIMITER '|', NULL 'NULL')", .{ cols, csv2 }));
    try cl.expect(std.mem.eql(u8, tag, try std.fmt.allocPrint(a, "COPY {d}", .{rows})), "command tag was '{s}', want 'COPY {d}'", .{ tag, rows });
    try check(&c, a, "csv header, delimiter |, null NULL", exp, db);

    const left = try c.countPgdata("duck_copy_*");
    try cl.expect(left == 0, "{d} temporary COPY CSV files left in the data directory", .{left});
    failed = false;
}

fn check(c: *cl.Cluster, a: std.mem.Allocator, label: []const u8, exp: Expect, db: []const u8) !void {
    const n = try c.scalar("SELECT count(*) FROM copy_t");
    try cl.expect(std.mem.eql(u8, n, exp.n), "{s}: DuckDB counted {s}, want {s}", .{ label, n, exp.n });
    const sum_id = try c.scalar("SELECT sum(id) FROM copy_t");
    try cl.expect(std.mem.eql(u8, sum_id, exp.sum_id), "{s}: id sum {s}, want {s}", .{ label, sum_id, exp.sum_id });
    const sum_qty = try c.scalar("SELECT sum(qty) FROM copy_t");
    try cl.expect(std.mem.eql(u8, sum_qty, exp.sum_qty), "{s}: qty sum {s}, want {s}", .{ label, sum_qty, exp.sum_qty });
    const nulls = try c.scalar("SELECT count(*) FROM copy_t WHERE customer IS NULL");
    try cl.expect(std.mem.eql(u8, nulls, "1"), "{s}: NULL customers {s}", .{ label, nulls });
    const rnull = try c.scalar("SELECT count(*) FROM copy_t WHERE ratio IS NULL");
    try cl.expect(std.mem.eql(u8, rnull, exp.rnull), "{s}: NULL ratio {s}, want {s}", .{ label, rnull, exp.rnull });
    const quote = try c.scalar("SELECT customer FROM copy_t WHERE id = 2");
    try cl.expect(std.mem.eql(u8, quote, "o'brien"), "{s}: quoted string gave '{s}'", .{ label, quote });
    const md5 = try c.scalar("SELECT md5(customer) FROM copy_t WHERE id = 6");
    try cl.expect(std.mem.eql(u8, md5, exp.md5_6), "{s}: comma/quote/newline string md5 {s}, want {s}", .{ label, md5, exp.md5_6 });
    const empty = try c.scalar("SELECT customer IS NOT NULL AND customer = '' FROM copy_t WHERE id = 8");
    try cl.expect(std.mem.eql(u8, empty, "true"), "{s}: empty string became NULL: '{s}'", .{ label, empty });
    const lit = try c.scalar("SELECT customer FROM copy_t WHERE id = 9");
    try cl.expect(std.mem.eql(u8, lit, "NULL"), "{s}: literal 'NULL' gave '{s}'", .{ label, lit });
    const nan = try c.scalar("SELECT isnan(price) FROM copy_t WHERE id = 3");
    try cl.expect(std.mem.eql(u8, nan, "true"), "{s}: NaN gave '{s}'", .{ label, nan });
    const flag = try c.scalar("SELECT count(*) FROM copy_t WHERE flag");
    try cl.expect(std.mem.eql(u8, flag, exp.flag), "{s}: bit(1) count {s}, want {s}", .{ label, flag, exp.flag });
    const ts = try c.scalar("SELECT ts FROM copy_t WHERE id = 4");
    try cl.expect(std.mem.eql(u8, ts, exp.ts4), "{s}: timestamp '{s}', want '{s}'", .{ label, ts, exp.ts4 });
    const tstz = try c.scalar("SELECT epoch_us(tstz) FROM copy_t WHERE id = 7");
    try cl.expect(std.mem.eql(u8, tstz, exp.tstz7), "{s}: timestamptz {s}, Postgres {s}", .{ label, tstz, exp.tstz7 });
    const pg = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM copy_t"));
    try cl.expect(std.mem.eql(u8, pg, "0"), "{s}: Postgres received rows although duckdb_only is on: {s}", .{ label, pg });
    _ = a;
}
