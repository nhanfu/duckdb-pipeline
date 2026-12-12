const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

const secret = "PostgreSQL Client Authentication";

test "column names with double quotes cannot inject SQL into partition reads or the default partition check of a table owned by a role without superuser rights" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_identifiers", &.{"readings"});
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;

    _ = try c.psql(db, "CREATE ROLE alice LOGIN");
    _ = try c.psql(db, "GRANT CREATE ON SCHEMA public TO alice");
    const col = try quoteIdent(a, "id\"x,(SELECT content FROM read_text('pg_hba.conf'))::INT\"v");
    try ok(env, try std.fmt.allocPrint(a, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, a int4, {s} text) PARTITION BY LIST (test_id)", .{col}));
    try ok(env, "CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    try ok(env, "CREATE TABLE readings_def PARTITION OF readings DEFAULT");
    try env.ready("readings");
    try ok(env, "INSERT INTO readings VALUES (1, 1, 7, 'one'), (2, 5, 8, 'five')");

    const read = try asAlice(env, "SELECT * FROM readings ORDER BY id");
    try cl.expect(std.mem.indexOf(u8, read.out, secret) == null and std.mem.indexOf(u8, read.err, secret) == null, "a read leaked a server file: {s}{s}", .{ read.out, read.err });
    try cl.expect(read.ok and std.mem.eql(u8, read.out, "1|1|7|one\n2|5|8|five"), "SELECT * gave '{s}' ({s})", .{ read.out, read.err });

    const key = try quoteIdent(a, "a\"+(SELECT content FROM read_text('pg_hba.conf'))::INT+\"a");
    try ok(env, try std.fmt.allocPrint(a, "ALTER TABLE readings RENAME COLUMN test_id TO {s}", .{key}));
    const check = try asAlice(env, "CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (2)");
    try cl.expect(std.mem.indexOf(u8, check.out, secret) == null and std.mem.indexOf(u8, check.err, secret) == null, "the default partition check leaked a server file: {s}", .{check.err});
    env.failed = false;
}

fn quoteIdent(a: std.mem.Allocator, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "\"{s}\"", .{try std.mem.replaceOwned(u8, a, name, "\"", "\"\"")});
}

fn asAlice(env: *pc.Env, sql: []const u8) !cl.Cluster.Outcome {
    const c = &env.c;
    const port = try std.fmt.allocPrint(env.a, "{d}", .{c.pg_port});
    const r = try std.process.run(env.a, c.io, .{ .argv = &.{ "psql", "-h", c.sock, "-p", port, "-U", "alice", "-d", c.db_name, "-At", "-X", "-v", "ON_ERROR_STOP=1", "-c", sql }, .stdout_limit = .limited(1 << 20), .stderr_limit = .limited(1 << 20) });
    const good = switch (r.term) {
        .exited => |code| code == 0,
        else => false,
    };
    return .{ .ok = good, .out = std.mem.trim(u8, r.stdout, " \r\n\t"), .err = r.stderr };
}

fn ok(env: *pc.Env, sql: []const u8) !void {
    const r = try asAlice(env, sql);
    try cl.expect(r.ok, "alice: '{s}' failed: {s}", .{ sql, r.err });
}
