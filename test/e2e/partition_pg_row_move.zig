const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "UPDATE of the partition key moves rows between partition files like Postgres, all or nothing" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_row_move", &.{ "readings", "spans" });
    defer env.deinit();

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4 NOT NULL, v float8, PRIMARY KEY (id, test_id)) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1, 2)");
    try env.both("CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (3, 4)");
    try env.both("CREATE TABLE readings_c PARTITION OF readings FOR VALUES IN (5)");
    try env.both("CREATE TABLE spans(id bigint NOT NULL, test_id int4, v float8) PARTITION BY RANGE (test_id)");
    try env.both("CREATE TABLE spans_lo PARTITION OF spans FOR VALUES FROM (MINVALUE) TO (100)");
    try env.both("CREATE TABLE spans_hi PARTITION OF spans FOR VALUES FROM (100) TO (200)");
    try env.ready("readings, spans");

    try env.sameTag("INSERT INTO readings SELECT g, 1 + g % 4, g FROM generate_series(1, 40) g");
    try env.sameTag("INSERT INTO spans SELECT g, g * 5, g FROM generate_series(1, 30) g");
    const all = "SELECT tableoid::regclass, id, test_id, v FROM readings ORDER BY id, test_id";
    const spans = "SELECT tableoid::regclass, id, test_id, v FROM spans ORDER BY id";

    try env.sameTag("UPDATE readings SET test_id = 3 WHERE id = 4");
    _ = try env.same(all);
    try env.sameTag("UPDATE readings SET test_id = test_id + 1, v = v * 2 WHERE id <= 20");
    _ = try env.same(all);
    try env.sameTag("UPDATE readings SET test_id = 5 WHERE test_id = 4 AND id % 3 = 0 RETURNING id, test_id");
    _ = try env.same(all);

    try env.sameTag("INSERT INTO readings VALUES (100, 5, 0), (100, 3, 0), (101, 1, 0)");
    const before = try env.same(all);
    _ = try env.sameError("UPDATE readings SET test_id = test_id + 1");
    try cl.expect(std.mem.eql(u8, try env.same(all), before), "a failed UPDATE changed rows", .{});
    const dup = try env.c.psqlOutcome(env.c.db_name, "UPDATE readings SET test_id = 5 WHERE id >= 100 AND test_id <> 5");
    try cl.expect(!dup.ok, "moving a row onto an existing primary key must fail", .{});
    try cl.expect(std.mem.eql(u8, try env.same(all), before), "an UPDATE that failed in one file changed rows in others", .{});

    try env.both("BEGIN; UPDATE readings SET test_id = 1 WHERE test_id = 5; ROLLBACK;");
    try cl.expect(std.mem.eql(u8, try env.same(all), before), "ROLLBACK did not undo the row movement", .{});
    try env.both("BEGIN; UPDATE readings SET test_id = 1 WHERE test_id = 5; DELETE FROM readings WHERE id = 40; COMMIT;");
    _ = try env.same(all);

    try env.sameTag("UPDATE spans SET test_id = test_id + 50 WHERE id BETWEEN 10 AND 25");
    _ = try env.same(spans);
    _ = try env.sameError("UPDATE spans SET test_id = 200 WHERE id = 1");
    _ = try env.sameError("UPDATE spans SET test_id = NULL WHERE id = 2");
    _ = try env.same(spans);
    env.failed = false;
}
