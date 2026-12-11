const std = @import("std");
const cl = @import("../framework/cluster.zig");

const body_len = 20 * 1024 * 1024;

test "an INSERT larger than 16 MiB on a DuckDB-only table reaches DuckDB through the SQL endpoint" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckonly_large_statement");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=blobs:appender only=off
        \\table db={s} name=blobs only=on
        \\
    , .{ db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE blobs(id bigint PRIMARY KEY, body text)");
    try c.waitEndpoint("SELECT count(*) FROM blobs", "0", 60);

    const body = try a.alloc(u8, body_len);
    @memset(body, 'x');
    const script = try std.fmt.allocPrint(a, "INSERT INTO blobs VALUES (1, '{s}');\n", .{body});
    const file = try c.writeWork("large.sql", script);
    _ = try c.psqlFile(db, file);

    try c.waitEndpoint("SELECT count(*) FROM blobs", "1", 60);
    const len = try c.scalar("SELECT length(body) FROM blobs WHERE id = 1");
    const want = try std.fmt.allocPrint(a, "{d}", .{body_len});
    try cl.expect(std.mem.eql(u8, len, want), "DuckDB stored body length {s}, want {s}", .{ len, want });
    failed = false;
}
