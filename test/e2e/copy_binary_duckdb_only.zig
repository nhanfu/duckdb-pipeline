const std = @import("std");
const cl = @import("../framework/cluster.zig");

const cols = "id, customer, qty, small, price, ratio, ok, flag, ts, tstz";
const rows = 1200;

test "COPY binary into DuckDB under duckdb_only keeps NULL, quotes, NaN, bit, timestamps and leaves Postgres empty" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_binary_duckdb_only");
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
        \\  CASE WHEN g = 1 THEN NULL WHEN g = 2 THEN 'o''brien' ELSE 'n' || g END,
        \\  g * 2, (g % 100)::int2,
        \\  CASE WHEN g = 3 THEN 'NaN'::float8 ELSE g * 0.5 END,
        \\  CASE WHEN g = 5 THEN NULL ELSE (g / 2.0)::real END,
        \\  g % 2 = 0,
        \\  CASE WHEN g = 1 THEN NULL WHEN g % 2 = 1 THEN B'1' ELSE B'0' END,
        \\  timestamp '1999-12-31 23:59:59.999999' + g * interval '1 second',
        \\  timestamptz '2026-12-08 00:00:00+00' + g * interval '1 minute'
        \\FROM generate_series(1, {d}) g
    , .{rows}));

    const bin = try c.path("src.bin");
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy src TO '{s}' (FORMAT binary)", .{bin}));

    try c.waitEndpoint("SELECT count(*) FROM copy_t", "0", 60);
    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy copy_t ({s}) FROM '{s}' (FORMAT binary)", .{ cols, bin }));

    const want_n = try c.psql(db, "SELECT count(*) FROM src");
    const want_sum = try c.psql(db, "SELECT sum(id) FROM src");
    const want_flag = try c.psql(db, "SELECT count(*) FROM src WHERE flag = B'1'");
    const got_n = try c.scalar("SELECT count(*) FROM copy_t");
    try cl.expect(std.mem.eql(u8, got_n, want_n), "DuckDB counted {s}, want {s}", .{ got_n, want_n });
    const got_sum = try c.scalar("SELECT sum(id) FROM copy_t");
    try cl.expect(std.mem.eql(u8, got_sum, want_sum), "id sum {s}, want {s}", .{ got_sum, want_sum });
    const nulls = try c.scalar("SELECT count(*) FROM copy_t WHERE customer IS NULL");
    try cl.expect(std.mem.eql(u8, nulls, "1"), "NULL customers {s}", .{nulls});
    const quote = try c.scalar("SELECT customer FROM copy_t WHERE id = 2");
    try cl.expect(std.mem.eql(u8, quote, "o'brien"), "quoted string gave '{s}'", .{quote});
    const nan = try c.scalar("SELECT isnan(price) FROM copy_t WHERE id = 3");
    try cl.expect(std.mem.eql(u8, nan, "true"), "NaN gave '{s}'", .{nan});
    const flag = try c.scalar("SELECT count(*) FROM copy_t WHERE flag");
    try cl.expect(std.mem.eql(u8, flag, want_flag), "bit(1) count {s}, want {s}", .{ flag, want_flag });
    const want_ts = try c.psql(db, "SELECT ts FROM src WHERE id = 4");
    const ts = try c.scalar("SELECT ts FROM copy_t WHERE id = 4");
    try cl.expect(std.mem.eql(u8, ts, want_ts), "timestamp '{s}', want '{s}'", .{ ts, want_ts });
    const want_tstz = try c.psql(db, "SELECT (extract(epoch from tstz) * 1000000)::bigint FROM src WHERE id = 7");
    const tstz = try c.scalar("SELECT epoch_us(tstz) FROM copy_t WHERE id = 7");
    try cl.expect(std.mem.eql(u8, tstz, want_tstz), "timestamptz DuckDB {s}, Postgres {s}", .{ tstz, want_tstz });

    const pg = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM copy_t"));
    try cl.expect(std.mem.eql(u8, pg, "0"), "Postgres received rows although duckdb_only is on: {s}", .{pg});
    failed = false;
}
