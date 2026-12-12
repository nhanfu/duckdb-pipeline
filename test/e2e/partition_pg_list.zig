const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "a Postgres LIST partitioned table with several values, NULL and DEFAULT partitions behaves like Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_list", &.{"readings"});
    defer env.deinit();
    const c = &env.c;

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1, 2)");
    try env.both("CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (3, NULL)");
    try env.ready("readings");

    try env.sameTag("INSERT INTO readings VALUES (1, 1, 0.5), (2, 2, 1.5), (3, 3, 2.5), (4, NULL, 3.5)");
    _ = try env.sameError("INSERT INTO readings VALUES (5, 7, 1)");
    _ = try env.sameError("INSERT INTO readings SELECT g, g, 0 FROM generate_series(5, 9) g");
    _ = try env.sameError("BEGIN; INSERT INTO readings VALUES (20, 1, 0); INSERT INTO readings VALUES (21, 99, 0); COMMIT;");
    const bad_csv = try c.writeWork("bad.csv", "30,1,1\n31,8,1\n");
    _ = try env.sameError(try std.fmt.allocPrint(a, "\\copy readings (id, test_id, v) FROM '{s}' WITH (FORMAT csv)", .{bad_csv}));

    try env.both("CREATE TABLE readings_def PARTITION OF readings DEFAULT");
    try env.sameTag("INSERT INTO readings SELECT g, g, g * 0.5 FROM generate_series(5, 9) g");
    const csv = try c.writeWork("rows.csv", "10,1,1\n11,,2\n12,42,3\n");
    try env.sameTag(try std.fmt.allocPrint(a, "\\copy readings (id, test_id, v) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    try env.sameTag("BEGIN; INSERT INTO readings VALUES (13, 2, 0); INSERT INTO readings VALUES (14, 77, 0); ROLLBACK;");

    _ = try env.same("SELECT tableoid::regclass, test_id, count(*), sum(v) FROM readings GROUP BY 1, 2 ORDER BY 2 NULLS FIRST");
    try cl.expect(std.mem.eql(u8, try env.same("SELECT count(*) FROM readings"), "12"), "wrong row count", .{});
    try cl.expect(std.mem.eql(u8, try env.same("SELECT string_agg(id::text, ',' ORDER BY id) FROM readings WHERE test_id IS NULL"), "4,11"), "wrong NULL rows", .{});
    _ = try env.same("SELECT string_agg(id::text, ',' ORDER BY id) FROM readings WHERE test_id IN (2, 7, 42)");
    _ = try env.same("SELECT id, test_id FROM readings_b ORDER BY id");
    _ = try env.same("SELECT *, tableoid::regclass FROM readings ORDER BY id");
    _ = try env.same("SELECT r.*, tableoid::regclass FROM readings r WHERE tableoid = 'readings_def'::regclass ORDER BY id");
    _ = try env.same("SELECT tableoid::regclass, count(*) FROM readings GROUP BY 1 ORDER BY 1");
    _ = try env.same("SELECT id, tableoid::regclass FROM readings_def WHERE test_id > 6 ORDER BY id");

    _ = try env.same("SELECT c.relname, pg_get_expr(c.relpartbound, c.oid) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = 'readings'::regclass ORDER BY 1");
    _ = try env.same("SELECT partstrat, partnatts FROM pg_partitioned_table WHERE partrelid = 'readings'::regclass");
    for ([_][]const u8{ "readings_a", "readings_b", "readings_def" }) |leaf| {
        const f = try c.path(try std.fmt.allocPrint(a, "parts/p_{s}.duckdb", .{leaf}));
        try cl.expect(c.fileExists(f), "file {s} of partition {s} is missing", .{ f, leaf });
    }

    try env.sameTag("UPDATE readings SET v = v + 1 WHERE id > 8");
    try env.sameTag("DELETE FROM readings WHERE test_id = 3");
    _ = try env.same("SELECT tableoid::regclass, id, test_id, v FROM readings ORDER BY id");

    _ = try env.sameError("CREATE TABLE readings_c PARTITION OF readings FOR VALUES IN (42)");
    try env.both("CREATE TABLE readings_c PARTITION OF readings FOR VALUES IN (43)");
    try env.sameTag("INSERT INTO readings VALUES (15, 43, 1)");
    _ = try env.same("SELECT tableoid::regclass, id FROM readings WHERE test_id >= 42 ORDER BY id");

    try cl.expect(c.fileExists(try c.path("parts/p_readings_c.duckdb")), "partition readings_c has no file", .{});
    try env.both("BEGIN; DROP TABLE readings_c; ROLLBACK;");
    try cl.expect(c.fileExists(try c.path("parts/p_readings_c.duckdb")), "a rolled back DROP TABLE removed the file of readings_c", .{});
    try env.both("DROP TABLE readings_c");
    try cl.expect(!c.fileExists(try c.path("parts/p_readings_c.duckdb")), "the file of the dropped partition readings_c is still there", .{});
    try cl.expect(std.mem.eql(u8, try env.same("SELECT count(*) FROM readings"), "11"), "wrong row count after DROP", .{});
    env.failed = false;
}
