const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "DROP SCHEMA CASCADE removes partition files, a new partition never shows rows of a leftover file, and a partition name already used in another schema is refused" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_files", &.{"readings"});
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    try env.ready("readings");
    try env.sameTag("INSERT INTO readings VALUES (1, 1, 1)");

    try env.both("CREATE SCHEMA s");
    try env.both("CREATE TABLE s.readings_x PARTITION OF readings FOR VALUES IN (3)");
    try env.sameTag("INSERT INTO readings VALUES (30, 3, 1)");
    const file_x = try c.path("parts/p_readings_x.duckdb");
    try cl.expect(c.fileExists(file_x), "the partition in schema s has no file", .{});
    try env.both("DROP SCHEMA s CASCADE");
    try cl.expect(!c.fileExists(file_x), "DROP SCHEMA CASCADE kept the file of its partition", .{});
    try env.both("CREATE TABLE readings_x PARTITION OF readings FOR VALUES IN (4)");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");

    const file_y = try c.path("parts/p_readings_y.duckdb");
    _ = try c.runOut(&.{ "cp", try c.path("parts/p_readings_a.duckdb"), file_y });
    try env.both("CREATE TABLE readings_y PARTITION OF readings FOR VALUES IN (5)");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");
    try env.sameTag("INSERT INTO readings VALUES (50, 5, 1)");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");

    try env.both("CREATE SCHEMA s2");
    const dup = try c.psqlOutcome(db, "CREATE TABLE s2.readings_a PARTITION OF readings FOR VALUES IN (6)");
    try cl.expect(!dup.ok and std.mem.indexOf(u8, dup.err, "already") != null, "a second partition named readings_a in another schema was accepted: {s}", .{dup.err});
    _ = try c.psql(pc.ref_db, "CREATE TABLE s2.readings_a PARTITION OF readings FOR VALUES IN (6)");
    _ = try c.psql(pc.ref_db, "DROP TABLE s2.readings_a");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");

    const again = try c.psqlOutcome(db, "BEGIN; DROP TABLE readings_y; CREATE TABLE readings_y PARTITION OF readings FOR VALUES IN (5); COMMIT;");
    try cl.expect(!again.ok and std.mem.indexOf(u8, again.err, "dropped earlier in this transaction") != null, "re-creating a partition dropped in the same transaction: {s}", .{again.err});
    try cl.expect(c.fileExists(file_y), "a rolled back DROP and CREATE removed the partition file", .{});
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");

    try env.both("DROP TABLE readings");
    const left = try c.listDir(try c.path("parts"));
    try cl.expect(left.len == 0, "DROP TABLE of the partitioned table left {d} files, first {s}", .{ left.len, if (left.len > 0) left[0] else "" });
    env.failed = false;
}
