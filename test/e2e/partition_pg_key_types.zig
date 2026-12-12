const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "partition bounds of timestamptz and bytea keys route like Postgres whatever the session DateStyle, TimeZone and bytea_output" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_key_styles", &.{ "ticks", "blobs" });
    defer env.deinit();

    const style = "SET DateStyle = 'SQL, DMY'; SET TimeZone = 'Asia/Bangkok'; SET bytea_output = 'escape'; SET IntervalStyle = 'sql_standard'; ";
    try env.both("CREATE TABLE ticks(id bigint NOT NULL, test_id timestamptz, v float8) PARTITION BY RANGE (test_id)");
    try env.both(style ++ "CREATE TABLE ticks_jan PARTITION OF ticks FOR VALUES FROM ('2024-01-01 00:00:00+00') TO ('2024-02-01 00:00:00+00')");
    try env.both(style ++ "CREATE TABLE ticks_feb PARTITION OF ticks FOR VALUES FROM ('2024-02-01 00:00:00+00') TO ('2024-03-01 00:00:00+00')");
    try env.both("CREATE TABLE blobs(id bigint NOT NULL, test_id bytea, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE blobs_a PARTITION OF blobs FOR VALUES IN ('\\x01')");
    try env.both("CREATE TABLE blobs_b PARTITION OF blobs FOR VALUES IN ('\\x4243', '\\x41')");
    try env.ready("ticks, blobs");

    try env.sameTag(style ++ "INSERT INTO ticks VALUES (1, '2024-01-01 00:00:00+00', 1), (2, '2024-01-31 23:59:59+00', 1), (3, '2024-02-01 06:00:00+07', 1), (4, '2024-02-15 00:00:00+00', 1)");
    _ = try env.same(style ++ "SELECT tableoid::regclass, id FROM ticks ORDER BY id");
    _ = try env.same(style ++ "SELECT string_agg(id::text, ',' ORDER BY id) FROM ticks WHERE test_id >= '2024-02-01 00:00:00+00'");
    _ = try env.sameError("SET TimeZone = 'Asia/Bangkok'; INSERT INTO ticks VALUES (5, '2024-03-01 00:00:00+00', 1)");

    try env.sameTag(style ++ "INSERT INTO blobs VALUES (1, '\\x01', 1), (2, 'BC', 1), (3, 'A', 1)");
    _ = try env.same(style ++ "SELECT tableoid::regclass, id FROM blobs ORDER BY id");
    _ = try env.sameError("INSERT INTO blobs VALUES (4, '\\x02', 1)");
    env.failed = false;
}
