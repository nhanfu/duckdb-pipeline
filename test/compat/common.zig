//! Helpers shared by the duck_compat tests.
const std = @import("std");
const cl = @import("../framework/cluster.zig");

pub fn compatConf(a: std.mem.Allocator, databases: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a,
        \\shared_preload_libraries = 'duck_compat'
        \\duckpg.databases = '{s}'
        \\duckpg.memory_limit = '256MB'
        \\max_worker_processes = 16
    , .{databases});
}

pub fn dbOid(c: *cl.Cluster, name: []const u8) ![]const u8 {
    return c.psql("postgres", try std.fmt.allocPrint(c.gpa, "SELECT oid FROM pg_database WHERE datname = '{s}'", .{name}));
}

pub fn dbDir(c: *cl.Cluster, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(c.gpa, "{s}/duckpg/{s}", .{ c.pgdata, try dbOid(c, name) });
}

pub fn dbSock(c: *cl.Cluster, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(c.gpa, "{s}/db.duckdb.sock", .{try dbDir(c, name)});
}

/// The first value of the first row that `sql` returns on the DuckDB file of database `name`.
pub fn duckValue(c: *cl.Cluster, name: []const u8, sql: []const u8) ![]const u8 {
    const sock = try dbSock(c, name);
    try c.waitListening(sock, 150);
    const out = try c.queryAt(sock, sql);
    if (std.mem.startsWith(u8, out, "E ") or std.mem.indexOf(u8, out, "\nE ") != null) return cl.fail("{s} on {s}: {s}", .{ sql, name, out });
    return cl.Cluster.line(out, 2);
}

pub fn duckOk(c: *cl.Cluster, name: []const u8, sql: []const u8) !void {
    const sock = try dbSock(c, name);
    try c.waitListening(sock, 150);
    const out = try c.queryAt(sock, sql);
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(out), "C "), "{s} on {s}: {s}", .{ sql, name, out });
}

pub fn waitGone(c: *cl.Cluster, path: []const u8, timeout_s: usize) !void {
    for (0..timeout_s * 10) |_| {
        if (!c.fileExists(path)) return;
        c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("{s} is still there after {d} s", .{ path, timeout_s });
}

pub fn workerPid(c: *cl.Cluster, name: []const u8) ![]const u8 {
    const pattern = try std.fmt.allocPrint(c.gpa, "duckpg worker {s}( |$)", .{name});
    return cl.lastLine(try c.runOut(&.{ "pgrep", "-f", pattern }));
}
