const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "duck.database naming the current database turns on duckdb_only for it" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckdb_only_named_database");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'kv:sql'\nduck.duckdb_only = on\nduck.database = 'duck_test'");
    try c.start();
    try c.waitListening(try c.mainSock(), 100);
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try c.waitEndpoint("SELECT count(*) FROM kv", "0", 60);

    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, "treated as appender") == null, "replicator ran as appender although duck.database names this database", .{});

    _ = try c.psql(db, "INSERT INTO kv VALUES (1, 'a')");
    _ = try c.psql(db, "UPDATE kv SET v = 'b' WHERE k = 1");
    const pg_rows = try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM kv");
    try cl.expect(std.mem.eql(u8, lastLine(pg_rows), "0"), "duckdb_only did not apply to the database in duck.database; Postgres accepted writes", .{});
    try c.waitEndpoint("SELECT v FROM kv WHERE k = 1", "b", 60);

    const ins = try c.query("INSERT INTO kv VALUES (2, 'c')");
    try cl.expect(std.mem.startsWith(u8, ins, "C INSERT 0 1"), "INSERT through the endpoint failed: {s}", .{ins});
    try c.waitEndpoint("SELECT count(*) FROM kv", "2", 60);
    c.stop();
    failed = false;
}

fn lastLine(text: []const u8) []const u8 {
    const i = std.mem.lastIndexOfScalar(u8, text, '\n') orelse return text;
    return text[i + 1 ..];
}
