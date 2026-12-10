const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "a read over the extended protocol goes through DuckDB when duckdb_only is on" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "extended_read_routing");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'version_table:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE version_table(version_schema_field text not null, version_comments_field text not null)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE version_table");
    try waitCount(&c, "SELECT count(*) FROM version_table", 60);

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.route_reads = on");
    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    _ = try c.psql(db, "INSERT INTO version_table VALUES ('10.08', '10.08')");

    const file = try c.writeWork("extended.sql", "SELECT count(1) FROM version_table \\bind \\g\n");
    const got = try c.psqlFile(db, file);
    try cl.expect(std.mem.eql(u8, got, "1"), "extended SELECT did not go through DuckDB: '{s}'", .{got});
    failed = false;
}

/// Polls an endpoint count query until line 2 is a number, as the bash tests did.
fn waitCount(c: *cl.Cluster, sql: []const u8, timeout_s: usize) !void {
    for (0..timeout_s) |_| {
        const l = cl.Cluster.line(c.query(sql) catch "", 2);
        if (l.len > 0 and std.ascii.isDigit(l[0])) return;
        c.sleepSec(1);
    }
    return cl.fail("endpoint never answered: {s}", .{sql});
}
