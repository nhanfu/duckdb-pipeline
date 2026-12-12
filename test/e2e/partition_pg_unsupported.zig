const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "partitioning features that duck cannot store are refused with a clear error and change nothing" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const env = try pc.Env.init(a, "partition_pg_unsupported", &.{ "readings", "other" });
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;

    try refused(env, "CREATE TABLE other(id bigint, test_id int4) PARTITION BY LIST (id)", "42P17", "must be partitioned by column \"test_id\"");
    try refused(env, "CREATE TABLE other(id bigint, test_id int4) PARTITION BY RANGE (test_id, id)", "0A000", "exactly one column");
    try refused(env, "CREATE TABLE other(id bigint, test_id int4) PARTITION BY LIST ((test_id + 1))", "0A000", "expression");
    try refused(env, "CREATE TABLE plain_p(id bigint, test_id int4) PARTITION BY LIST (test_id)", "0A000", "needs a table line");
    _ = try c.psql(db, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    _ = try c.psql(db, "CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    try refused(env, "CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (2) PARTITION BY LIST (test_id)", "0A000", "multi-level partitioning is not supported");
    try refused(env, "CREATE TABLE \"readings b\" PARTITION OF readings FOR VALUES IN (2)", "0A000", "cannot be used as a file name");
    try refused(env, "ALTER TABLE readings DETACH PARTITION readings_a", "0A000", "DETACH PARTITION are not supported");
    try refused(env, "ALTER TABLE readings_a RENAME TO readings_z", "0A000", "not supported on partition");
    try refused(env, "DROP TABLE readings_a, other", "0A000", "DROP TABLE statement of their own");
    _ = try c.psql(db, "CREATE TABLE other(id bigint, test_id int4)");
    try env.ready("readings, other");
    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 1, 1)");
    const direct = try c.psqlOutcome(db, "INSERT INTO readings_a VALUES (2, 1, 1)");
    try cl.expect(!direct.ok and std.mem.indexOf(u8, direct.err, "not routed to its partition files") != null, "INSERT into a partition by name: {s}", .{direct.err});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM readings"), "1"), "a refused statement changed rows", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT string_agg(relname, ',' ORDER BY relname) FROM pg_class WHERE relname LIKE 'readings%' AND relkind IN ('r', 'p')"), "readings,readings_a"), "refused DDL left catalog entries", .{});
    env.failed = false;
}

fn refused(env: *pc.Env, sql: []const u8, state: []const u8, needle: []const u8) !void {
    const err = try env.pgError(env.c.db_name, sql);
    const want = try std.fmt.allocPrint(env.a, "ERROR:  {s}: ", .{state});
    try cl.expect(std.mem.startsWith(u8, err, want) and std.mem.indexOf(u8, err, needle) != null, "'{s}' failed with '{s}', want {s} and '{s}'", .{ sql, err, state, needle });
}
