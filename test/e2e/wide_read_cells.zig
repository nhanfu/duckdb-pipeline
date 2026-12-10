const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "reading three columns across 100 rows through DuckDB returns the right data" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "wide_read_cells");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'wide_t:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE wide_t(a int not null, b int not null, c int not null)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_wide_pub FOR TABLE wide_t");
    try waitEndpointDigits(&c, "SELECT count(*) FROM wide_t", 60);

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.route_reads = on");
    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    _ = try c.psql(db, "INSERT INTO wide_t SELECT g, g * 2, g * 3 FROM generate_series(1, 100) g");

    const file = try c.writeWork("wide.sql", "SELECT a, b, c FROM wide_t ORDER BY a\n");
    const rows = try c.psqlFile(db, file);
    const n = std.mem.count(u8, rows, "\n") + 1;
    try cl.expect(n == 100, "rows read through DuckDB: {d}, want 100", .{n});

    const sum = try c.psql(db, "SELECT sum(a) + sum(b) + sum(c) FROM wide_t");
    try cl.expect(std.mem.eql(u8, sum, "30300"), "wrong sum: {s}, want 30300", .{sum});
    failed = false;
}

fn waitEndpointDigits(c: *cl.Cluster, sql: []const u8, timeout_s: usize) !void {
    for (0..timeout_s) |_| {
        const l = cl.Cluster.line(c.query(sql) catch "", 2);
        if (l.len > 0 and std.ascii.isDigit(l[0])) return;
        c.sleepSec(1);
    }
    return cl.fail("endpoint never answered: {s}", .{sql});
}
