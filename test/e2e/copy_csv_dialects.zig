const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "COPY CSV parses CRLF, custom QUOTE and ESCAPE, quoted NULL strings and fields larger than one stream chunk" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_csv_dialects");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    try c.init_db("duck.tables = 'd_t:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE d_t(id bigint PRIMARY KEY, note text, qty int4)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE d_t");
    try c.waitEndpoint("SELECT count(*) FROM d_t", "0", 60);
    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    const crlf = try c.writeWork("crlf.csv", "1,\"x,y\r\nz\",10\r\n2,plain,20\r\n");
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy d_t (id, note, qty) FROM '{s}' (FORMAT csv)", .{crlf}));
    try expectScalar(&c, "SELECT note = 'x,y' || chr(13) || chr(10) || 'z' FROM d_t WHERE id = 1", "true");
    try expectScalar(&c, "SELECT note || ':' || qty FROM d_t WHERE id = 2", "plain:20");

    const esc = try c.writeWork("esc.csv", "3,\"a\\\"b\\\\c\\d\",30\n");
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy d_t (id, note, qty) FROM '{s}' (FORMAT csv, ESCAPE '\\')", .{esc}));
    try expectScalar(&c, "SELECT note FROM d_t WHERE id = 3", "a\"b\\c\\d");

    const quote = try c.writeWork("quote.csv", "4;'it''s; fine';40\n");
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy d_t (id, note, qty) FROM '{s}' (FORMAT csv, DELIMITER ';', QUOTE '''')", .{quote}));
    try expectScalar(&c, "SELECT note FROM d_t WHERE id = 4", "it's; fine");

    const nul = try c.writeWork("nul.csv", "5,NULL,50\n6,\"NULL\",NULL\n7,,70\n");
    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy d_t (id, note, qty) FROM '{s}' (FORMAT csv, NULL 'NULL')", .{nul}));
    try expectScalar(&c, "SELECT count(*) FROM d_t WHERE id = 5 AND note IS NULL AND qty = 50", "1");
    try expectScalar(&c, "SELECT count(*) FROM d_t WHERE id = 6 AND note = 'NULL' AND qty IS NULL", "1");
    try expectScalar(&c, "SELECT count(*) FROM d_t WHERE id = 7 AND note = ''", "1");

    var big: std.ArrayList(u8) = .empty;
    try big.appendSlice(a, "8,\"");
    for (0..300_000) |i| try big.appendSlice(a, if (i % 1000 == 999) "\"\"\n" else "abcdefg");
    try big.appendSlice(a, "\",80\n9,tail,90");
    const big_csv = try c.writeWork("big.csv", big.items);
    const tag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy d_t (id, note, qty) FROM '{s}' (FORMAT csv)", .{big_csv}));
    try cl.expect(std.mem.eql(u8, tag, "COPY 2"), "large-field COPY tag was '{s}'", .{tag});
    const want_len = try std.fmt.allocPrint(a, "{d}", .{300_000 / 1000 * (999 * 7 + 2)});
    try expectScalar(&c, "SELECT length(note) FROM d_t WHERE id = 8", want_len);
    try expectScalar(&c, "SELECT note || ':' || qty FROM d_t WHERE id = 9", "tail:90");

    try expectScalar(&c, "SELECT count(*) FROM d_t", "9");
    const pg = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM d_t"));
    try cl.expect(std.mem.eql(u8, pg, "0"), "Postgres received rows although duckdb_only is on: {s}", .{pg});
    failed = false;
}

fn expectScalar(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    const got = try c.scalar(sql);
    try cl.expect(std.mem.eql(u8, got, want), "{s} gave '{s}', want '{s}'", .{ sql, got, want });
}
