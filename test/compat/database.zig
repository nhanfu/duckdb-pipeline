//! duck_compat keeps the rows of each managed database in its own DuckDB file. These tests
//! check the life of that file: created with the database, copied by CREATE DATABASE ...
//! TEMPLATE, removed by DROP DATABASE, and served again after a restart or a stopped worker.
const std = @import("std");
const cl = @import("../framework/cluster.zig");

fn compatConf(a: std.mem.Allocator, databases: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a,
        \\shared_preload_libraries = 'duck_compat'
        \\duckpg.databases = '{s}'
        \\duckpg.memory_limit = '256MB'
        \\max_worker_processes = 16
    , .{databases});
}

fn dbOid(c: *cl.Cluster, name: []const u8) ![]const u8 {
    return c.psql("postgres", try std.fmt.allocPrint(c.gpa, "SELECT oid FROM pg_database WHERE datname = '{s}'", .{name}));
}

fn dbDir(c: *cl.Cluster, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(c.gpa, "{s}/duckpg/{s}", .{ c.pgdata, try dbOid(c, name) });
}

fn dbSock(c: *cl.Cluster, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(c.gpa, "{s}/db.duckdb.sock", .{try dbDir(c, name)});
}

/// The first value of the first row that `sql` returns on the DuckDB file of database `name`.
fn duckValue(c: *cl.Cluster, name: []const u8, sql: []const u8) ![]const u8 {
    const sock = try dbSock(c, name);
    try c.waitListening(sock, 150);
    const out = try c.queryAt(sock, sql);
    if (std.mem.startsWith(u8, out, "E ") or std.mem.indexOf(u8, out, "\nE ") != null) return cl.fail("{s} on {s}: {s}", .{ sql, name, out });
    return cl.Cluster.line(out, 2);
}

fn duckOk(c: *cl.Cluster, name: []const u8, sql: []const u8) !void {
    const sock = try dbSock(c, name);
    try c.waitListening(sock, 150);
    const out = try c.queryAt(sock, sql);
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(out), "C "), "{s} on {s}: {s}", .{ sql, name, out });
}

fn waitGone(c: *cl.Cluster, path: []const u8, timeout_s: usize) !void {
    for (0..timeout_s * 10) |_| {
        if (!c.fileExists(path)) return;
        c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("{s} is still there after {d} s", .{ path, timeout_s });
}

fn workerPid(c: *cl.Cluster, name: []const u8) ![]const u8 {
    const pattern = try std.fmt.allocPrint(c.gpa, "duckpg worker {s}( |$)", .{name});
    return cl.lastLine(try c.runOut(&.{ "pgrep", "-f", pattern }));
}

test "each managed database gets its own DuckDB file, TEMPLATE copies it, DROP DATABASE removes it, and it survives a restart" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_db");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try compatConf(a, "*"));
    try c.start();

    // duck_test is created by start(); its worker opens a DuckDB file of its own.
    try duckOk(&c, "duck_test", "CREATE TABLE t(a INTEGER)");
    try duckOk(&c, "duck_test", "INSERT INTO t VALUES (1), (2)");
    try cl.expect(std.mem.eql(u8, try duckValue(&c, "duck_test", "SELECT count(*) FROM t"), "2"), "duck_test holds 2 rows", .{});

    // postgres and the templates keep no DuckDB file.
    const pg_dir = try std.fmt.allocPrint(a, "{s}/duckpg/{s}", .{ c.pgdata, try dbOid(&c, "postgres") });
    try cl.expect(!c.fileExists(pg_dir), "the postgres database got a DuckDB directory", .{});

    // A database made from a managed template starts with a copy of the template's rows,
    // and the two files change apart from then on.
    _ = try c.psql("postgres", "CREATE DATABASE copy1 TEMPLATE duck_test");
    try cl.expect(std.mem.eql(u8, try duckValue(&c, "copy1", "SELECT count(*) FROM t"), "2"), "copy1 starts with the 2 rows of its template", .{});
    try duckOk(&c, "copy1", "INSERT INTO t VALUES (3)");
    try cl.expect(std.mem.eql(u8, try duckValue(&c, "copy1", "SELECT count(*) FROM t"), "3"), "copy1 holds 3 rows", .{});
    try cl.expect(std.mem.eql(u8, try duckValue(&c, "duck_test", "SELECT count(*) FROM t"), "2"), "the template still holds 2 rows", .{});

    // A database made from template1 starts empty.
    _ = try c.psql("postgres", "CREATE DATABASE fresh");
    try c.waitListening(try dbSock(&c, "fresh"), 150);
    const fresh_out = try c.queryAt(try dbSock(&c, "fresh"), "SELECT count(*) FROM t");
    try cl.expect(std.mem.indexOf(u8, fresh_out, "does not exist") != null, "a database made from template1 has the table of another database: {s}", .{fresh_out});

    // DROP DATABASE stops the worker and removes the directory.
    const copy_dir = try dbDir(&c, "copy1");
    _ = try c.psql("postgres", "DROP DATABASE copy1");
    try waitGone(&c, copy_dir, 30);

    // The rows are still there after a restart.
    c.stop();
    try c.restart();
    try cl.expect(std.mem.eql(u8, try duckValue(&c, "duck_test", "SELECT count(*) FROM t"), "2"), "duck_test keeps its rows across a restart", .{});

    failed = false;
}

test "duckpg.databases picks the managed databases, and a stopped worker is started again" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_list");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try compatConf(a, "duck_test, kept"));
    try c.start();

    _ = try c.psql("postgres", "CREATE DATABASE kept");
    _ = try c.psql("postgres", "CREATE DATABASE skipped");
    try duckOk(&c, "kept", "CREATE TABLE k(a INTEGER)");
    c.sleepSec(2);
    try cl.expect(!c.fileExists(try dbDir(&c, "skipped")), "a database outside duckpg.databases got a DuckDB directory", .{});

    // A copy of a managed database under a name outside the list gets no file either.
    _ = try c.psql("postgres", "CREATE DATABASE skipped_copy TEMPLATE kept");
    c.sleepSec(2);
    try cl.expect(!c.fileExists(try dbDir(&c, "skipped_copy")), "a copy outside duckpg.databases got a DuckDB directory", .{});

    // The launcher starts a worker again after it stops.
    const pid = try workerPid(&c, "kept");
    try cl.expect(pid.len > 0, "no worker runs for kept", .{});
    _ = try c.runOut(&.{ "kill", "-TERM", pid });
    for (0..200) |_| {
        const now: []const u8 = workerPid(&c, "kept") catch "";
        if (now.len > 0 and !std.mem.eql(u8, now, pid)) break;
        c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    const again = try workerPid(&c, "kept");
    try cl.expect(again.len > 0 and !std.mem.eql(u8, again, pid), "the worker of kept was not started again (before {s}, now {s})", .{ pid, again });
    try duckOk(&c, "kept", "INSERT INTO k VALUES (1)");

    // Removing a database from the list stops its worker.
    try c.appendConf("duckpg.databases = 'duck_test'\n");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    for (0..100) |_| {
        const now: []const u8 = workerPid(&c, "kept") catch "";
        if (now.len == 0) break;
        c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    try cl.expect((try workerPid(&c, "kept")).len == 0, "the worker of kept still runs after kept left duckpg.databases", .{});

    failed = false;
}
