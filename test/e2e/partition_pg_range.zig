const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "a Postgres RANGE partitioned table routes FROM inclusive, TO exclusive, MINVALUE and MAXVALUE like Postgres and reads only the pruned files" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_range", &.{ "readings", "ticks" });
    defer env.deinit();
    const c = &env.c;

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY RANGE (test_id)");
    try env.both("CREATE TABLE readings_lo PARTITION OF readings FOR VALUES FROM (MINVALUE) TO (10)");
    try env.both("CREATE TABLE readings_mid PARTITION OF readings FOR VALUES FROM (10) TO (20)");
    try env.both("CREATE TABLE readings_hi PARTITION OF readings FOR VALUES FROM (30) TO (MAXVALUE)");
    try env.both("CREATE TABLE ticks(id bigint NOT NULL, test_id timestamp, v float8) PARTITION BY RANGE (test_id)");
    try env.both("CREATE TABLE ticks_jan PARTITION OF ticks FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')");
    try env.both("CREATE TABLE ticks_feb PARTITION OF ticks FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')");
    try env.ready("readings, ticks");

    try env.sameTag("INSERT INTO readings VALUES (1, -2147483648, 1), (2, 9, 1), (3, 10, 1), (4, 19, 1), (5, 30, 1), (6, 2147483647, 1)");
    for ([_][]const u8{ "20", "29", "NULL" }) |k| {
        _ = try env.sameError(try std.fmt.allocPrint(a, "INSERT INTO readings VALUES (9, {s}, 1)", .{k}));
    }
    _ = try env.sameError("INSERT INTO readings SELECT g, g, 0 FROM generate_series(15, 25) g");
    const csv = try c.writeWork("rows.csv", "7,0,2\n8,31,2\n");
    try env.sameTag(try std.fmt.allocPrint(a, "\\copy readings (id, test_id, v) FROM '{s}' WITH (FORMAT csv)", .{csv}));

    try env.sameTag("INSERT INTO ticks VALUES (1, '2026-01-01 00:00:00', 1), (2, '2026-01-31 23:59:59.999999', 1), (3, '2026-02-01 00:00:00', 1), (4, '2026-02-28 12:00:00', 1)");
    _ = try env.sameError("INSERT INTO ticks VALUES (5, '2026-03-01 00:00:00', 1)");
    _ = try env.sameError("INSERT INTO ticks VALUES (5, '2025-12-31 23:59:59.999999', 1)");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM ticks ORDER BY id");
    _ = try env.same("SELECT tableoid::regclass, count(*) FROM ticks WHERE test_id >= '2026-02-01' GROUP BY 1 ORDER BY 1");

    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");
    try cl.expect(std.mem.eql(u8, try env.same("SELECT string_agg(id::text, ',' ORDER BY id) FROM readings WHERE test_id >= 10 AND test_id < 20"), "3,4"), "wrong mid range rows", .{});
    _ = try env.same("SELECT string_agg(id::text, ',' ORDER BY id) FROM readings WHERE test_id BETWEEN 9 AND 30");
    _ = try env.same("SELECT c.relname, pg_get_expr(c.relpartbound, c.oid) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = 'readings'::regclass ORDER BY 1");

    const hi = try c.path("parts/p_readings_hi.duckdb");
    try cl.expect(c.fileExists(hi), "partition readings_hi has no file", .{});
    _ = try c.runOut(&.{ "chmod", "000", hi });
    const pruned = try c.psql(c.db_name, "SELECT string_agg(id::text, ',' ORDER BY id) FROM readings WHERE test_id < 20");
    try cl.expect(std.mem.eql(u8, pruned, "1,2,3,4,7"), "a read pruned to readings_lo and readings_mid gave '{s}'", .{pruned});
    try cl.expect(c.psqlFails(c.db_name, "SELECT count(*) FROM readings WHERE test_id > 25"), "a read of readings_hi did not open its file", .{});
    _ = try c.runOut(&.{ "chmod", "600", hi });

    try env.both("CREATE TABLE readings_def PARTITION OF readings DEFAULT");
    try env.sameTag("INSERT INTO readings VALUES (10, 20, 1), (11, 29, 1), (12, NULL, 1)");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");
    _ = try env.same("SELECT string_agg(id::text, ',' ORDER BY id) FROM readings WHERE test_id IS NULL OR test_id = 25");
    _ = try env.sameError("CREATE TABLE readings_gap PARTITION OF readings FOR VALUES FROM (20) TO (30)");
    env.failed = false;
}
