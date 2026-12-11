const std = @import("std");
const cl = @import("../framework/cluster.zig");

const port: u16 = 9683;
const forbidden = "are not allowed through the SQL endpoint";

test "the SQL endpoint rejects ATTACH, DETACH, USE and PRAGMA add_parquet_key from clients" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_forbidden_statements");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=kv:appender only=off listen=127.0.0.1:{d}
        \\
    , .{ db, port }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'\nmax_worker_processes = 16", .{ conf, c.work }));
    try c.start();
    _ = try c.psql(db, "CREATE TABLE kv(id int4 PRIMARY KEY, v text)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE kv", .{db}));
    _ = try c.psql(db, "INSERT INTO kv VALUES (1, 'one')");
    try waitPort(&c, "SELECT v FROM kv WHERE id = 1", "one");

    const other = try c.path("other.duckdb");
    const rejected = [_][]const u8{
        "DETACH duckfile",
        "detach database duckfile",
        "  /* leading */ -- comment\n  DeTaCh duckfile",
        "PRAGMA add_parquet_key('duck_temp', 'YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE=')",
        "pragma ADD_PARQUET_KEY('x', 'YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE=')",
        "CALL add_parquet_key('x', 'YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE=')",
        "USE memory",
        try std.fmt.allocPrint(a, "ATTACH '{s}' AS other", .{other}),
        "SELECT 1; DETACH duckfile",
        "SELECT 1;\n/* x */ use memory",
        "SET temp_file_encryption = false",
        "SET GLOBAL temp_directory = '/tmp'",
        "RESET temp_file_encryption",
    };
    for (rejected) |sql| {
        const got = try c.queryAt(port, cl.token, sql);
        try cl.expect(std.mem.startsWith(u8, got, "E ") and std.mem.indexOf(u8, got, forbidden) != null, "'{s}' was not rejected: {s}", .{ sql, got });
    }
    try cl.expect(!c.fileExists(other), "ATTACH from a client created {s}", .{other});

    try expectData(&c, "SELECT v FROM kv WHERE id = 1", "one");
    try expectData(&c, "SELECT 'DETACH duckfile'", "DETACH duckfile");
    try expectData(&c, "SELECT count(*) FROM duckdb_databases() WHERE database_name = 'duckfile'", "1");
    try expectData(&c, "SELECT current_database()", "duckfile");
    const set = try c.queryAt(port, cl.token, "SET threads = 2");
    try cl.expect(!std.mem.startsWith(u8, set, "E "), "SET threads gave {s}", .{set});
    const create = try c.queryAt(port, cl.token, "CREATE TABLE scratch_t(x INTEGER)");
    try cl.expect(!std.mem.startsWith(u8, create, "E "), "CREATE TABLE gave {s}", .{create});
    const ins = try c.queryAt(port, cl.token, "INSERT INTO scratch_t VALUES (1), (2)");
    try cl.expect(std.mem.eql(u8, ins, "C INSERT 0 2"), "INSERT gave {s}", .{ins});
    const upd = try c.queryAt(port, cl.token, "UPDATE scratch_t SET x = 3 WHERE x = 2");
    try cl.expect(std.mem.eql(u8, upd, "C UPDATE 1"), "UPDATE gave {s}", .{upd});
    const del = try c.queryAt(port, cl.token, "DELETE FROM scratch_t WHERE x = 1");
    try cl.expect(std.mem.eql(u8, del, "C DELETE 1"), "DELETE gave {s}", .{del});
    try expectData(&c, "SELECT sum(x) FROM scratch_t", "3");
    const drop = try c.queryAt(port, cl.token, "DROP TABLE scratch_t");
    try cl.expect(!std.mem.startsWith(u8, drop, "E "), "DROP TABLE gave {s}", .{drop});

    _ = try c.psql(db, "INSERT INTO kv VALUES (2, 'two')");
    try waitPort(&c, "SELECT count(*) FROM kv", "2");
    failed = false;
}

fn expectData(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    const got = try c.queryAt(port, cl.token, sql);
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(got, 2), want), "'{s}' gave '{s}', want '{s}'", .{ sql, got, want });
}

fn waitPort(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    var last: []const u8 = "";
    for (0..60) |_| {
        last = c.queryAt(port, cl.token, sql) catch "";
        if (std.mem.eql(u8, cl.Cluster.line(last, 2), want)) return;
        c.sleepSec(1);
    }
    return cl.fail("'{s}' gave '{s}', want '{s}'", .{ sql, last, want });
}
