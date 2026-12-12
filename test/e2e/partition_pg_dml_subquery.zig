const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "UPDATE and DELETE on a partitioned table that read a partition table in a subquery are refused instead of seeing one partition at a time" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_dml_subquery", &.{"readings"});
    defer env.deinit();

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    try env.both("CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (2)");
    try env.ready("readings");
    try env.sameTag("INSERT INTO readings VALUES (1, 1, 1), (2, 1, 100), (3, 2, 10), (4, 2, 20), (5, 2, 30)");

    try refused(env, "DELETE FROM readings WHERE v > (SELECT avg(v) FROM readings)");
    try refused(env, "UPDATE readings SET v = (SELECT count(*) FROM readings) WHERE id IN (1, 4)");
    try refused(env, "UPDATE readings SET v = 0 WHERE id IN (SELECT id FROM readings_b WHERE v > 10)");
    try refused(env, "DELETE FROM readings r WHERE EXISTS (SELECT 1 FROM readings x WHERE x.id = r.id + 1)");
    try refused(env, "DELETE FROM readings WHERE test_id = 2 RETURNING (SELECT max(v) FROM readings)");
    _ = try env.same("SELECT tableoid::regclass, id, v FROM readings ORDER BY id");

    try env.sameTag("UPDATE readings SET v = readings.v + 1 WHERE readings.test_id = 1");
    try env.sameTag("DELETE FROM readings r WHERE r.v > 25");
    _ = try env.same("SELECT tableoid::regclass, id, v FROM readings ORDER BY id");
    env.failed = false;
}

fn refused(env: *pc.Env, sql: []const u8) !void {
    const c = &env.c;
    const got = try c.psqlOutcome(c.db_name, sql);
    if (got.ok) {
        const want = try c.psqlOutcome(pc.ref_db, sql);
        return cl.fail("'{s}' ran on duck with '{s}' (Postgres: '{s}') instead of being refused", .{ sql, got.out, want.out });
    }
    try cl.expect(std.mem.indexOf(u8, got.err, "subquery") != null, "'{s}' failed with '{s}', want a subquery refusal", .{ sql, got.err });
}
