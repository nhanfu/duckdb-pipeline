const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "DROP TABLE of a partition undone by ROLLBACK TO SAVEPOINT keeps its file and rows, and a released savepoint still removes it on commit" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_drop_savepoint", &.{"readings"});
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    try env.both("CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (2)");
    try env.ready("readings");
    try env.sameTag("INSERT INTO readings VALUES (1, 1, 1), (2, 1, 2), (3, 2, 3)");
    const file_a = try c.path("parts/p_readings_a.duckdb");
    const file_b = try c.path("parts/p_readings_b.duckdb");
    try cl.expect(c.fileExists(file_a) and c.fileExists(file_b), "the partition files were not written", .{});

    try env.both("BEGIN; SAVEPOINT s; DROP TABLE readings_a; ROLLBACK TO SAVEPOINT s; COMMIT;");
    try cl.expect(c.fileExists(file_a), "ROLLBACK TO SAVEPOINT of DROP TABLE removed the partition file", .{});
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");

    try env.both("BEGIN; SAVEPOINT s1; SAVEPOINT s2; DROP TABLE readings_b; RELEASE SAVEPOINT s2; ROLLBACK TO SAVEPOINT s1; COMMIT;");
    try cl.expect(c.fileExists(file_b), "a DROP released into a savepoint that was rolled back removed the partition file", .{});
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");

    const refused = try c.psqlOutcome(db, "DO $$ BEGIN DROP TABLE readings_a; RAISE EXCEPTION 'undo'; EXCEPTION WHEN raise_exception THEN NULL; END $$");
    try cl.expect(!refused.ok and std.mem.indexOf(u8, refused.err, "only allows INSERT/UPDATE/DELETE and DDL") != null, "a DO block ran in a duckdb_only database: {s}", .{refused.err});
    try cl.expect(c.fileExists(file_a), "a refused DO block removed the partition file", .{});

    try env.both("BEGIN; SAVEPOINT s; DROP TABLE readings_b; RELEASE SAVEPOINT s; COMMIT;");
    try cl.expect(!c.fileExists(file_b), "a committed DROP inside a released savepoint kept the partition file", .{});
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");
    env.failed = false;
}
