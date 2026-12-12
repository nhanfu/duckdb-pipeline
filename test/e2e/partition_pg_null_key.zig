const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "a NULL partition key fails like a Postgres LIST partitioned table without a NULL or DEFAULT partition" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_null_key", &.{"readings"});
    defer env.deinit();
    const c = &env.c;

    _ = try c.psql(c.db_name, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8)");
    _ = try c.psql(pc.ref_db, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    _ = try c.psql(pc.ref_db, "CREATE TABLE readings_1 PARTITION OF readings FOR VALUES IN (1)");
    _ = try c.psql(pc.ref_db, "CREATE TABLE readings_2 PARTITION OF readings FOR VALUES IN (2)");
    try env.ready("readings");

    try env.both("INSERT INTO readings VALUES (1, 1, 0.5), (2, 2, 1.5)");
    const err = try env.sameError("INSERT INTO readings VALUES (3, NULL, 1)");
    try cl.expect(std.mem.indexOf(u8, err, "ERROR:  23514: no partition of relation \"readings\" found for row") != null, "unexpected error text: {s}", .{err});
    _ = try env.sameError("INSERT INTO readings VALUES (4, 1, 1), (5, NULL, 1)");
    _ = try env.sameError("INSERT INTO readings SELECT 6, NULL::int4, 2");
    _ = try env.sameError("UPDATE readings SET test_id = NULL WHERE test_id = 1");
    _ = try env.sameError("BEGIN; INSERT INTO readings VALUES (7, 2, 1); INSERT INTO readings VALUES (8, NULL, 1); COMMIT;");
    const csv = try c.writeWork("null_key.csv", "9,1,1\n10,,1\n");
    _ = try env.sameError(try std.fmt.allocPrint(a, "\\copy readings (id, test_id, v) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    _ = try env.same("SELECT string_agg(id || ':' || test_id, ',' ORDER BY id) FROM readings WHERE test_id IN (1, 2)");
    env.failed = false;
}
