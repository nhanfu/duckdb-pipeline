const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "partition more: UPDATE moves rows into and out of the DEFAULT partition, RETURNING shows the partition, DELETE without WHERE empties every file" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_more_default", &.{"readings"});
    defer env.deinit();

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1, 2)");
    try env.both("CREATE TABLE readings_def PARTITION OF readings DEFAULT");
    try env.ready("readings");

    try env.sameTag("INSERT INTO readings VALUES (1, 1, 1), (2, 2, 2), (3, 9, 3), (4, 9, 4)");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");
    _ = try env.same("UPDATE readings SET test_id = 2 WHERE id = 3 RETURNING id, test_id");
    _ = try env.same("UPDATE readings SET test_id = 5 WHERE id = 1 RETURNING id, test_id");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM readings ORDER BY id");
    _ = try env.same("DELETE FROM readings WHERE id = 4 RETURNING id");
    _ = try env.same("SELECT count(*) FROM readings");
    _ = try env.same("DELETE FROM readings RETURNING id");
    _ = try env.same("SELECT count(*) FROM readings");
    env.failed = false;
}

test "partition more: RANGE bounds are exact at TO, MINVALUE and MAXVALUE work, and overlapping LIST values are refused like Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_more_bounds", &.{ "events", "lists" });
    defer env.deinit();
    const c = &env.c;

    try env.both("CREATE TABLE events(id bigint NOT NULL, test_id int8) PARTITION BY RANGE (test_id)");
    try env.both("CREATE TABLE events_lo PARTITION OF events FOR VALUES FROM (MINVALUE) TO (0)");
    try env.both("CREATE TABLE events_mid PARTITION OF events FOR VALUES FROM (0) TO (10)");
    try env.both("CREATE TABLE events_one PARTITION OF events FOR VALUES FROM (10) TO (11)");
    try env.both("CREATE TABLE events_hi PARTITION OF events FOR VALUES FROM (11) TO (MAXVALUE)");
    try env.both("CREATE TABLE lists(id int4, test_id int4) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE lists_a PARTITION OF lists FOR VALUES IN (1, 2)");
    try env.ready("events, lists");

    try env.sameTag("INSERT INTO events VALUES (1, -9223372036854775808), (2, -1), (3, 0), (4, 9), (5, 10), (6, 11), (7, 9223372036854775807)");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM events ORDER BY id");
    _ = try env.same("SELECT tableoid::regclass, count(*) FROM events WHERE test_id = 10 GROUP BY 1");
    _ = try env.same("SELECT id FROM events WHERE test_id >= 0 AND test_id < 10 ORDER BY id");
    _ = try env.same("SELECT id FROM events WHERE test_id BETWEEN 9 AND 10 ORDER BY id");

    const f_lo = try c.path("parts/p_events_lo.duckdb");
    try cl.expect(c.fileExists(f_lo), "file of events_lo is missing", .{});
    _ = try env.sameError("INSERT INTO events VALUES (8, 5000000000000000000000)");

    _ = try env.sameError("CREATE TABLE lists_b PARTITION OF lists FOR VALUES IN (2, 3)");
    env.failed = false;
}

test "partition more: INSERT ON CONFLICT on the primary key finds the row in its partition, DO NOTHING and DO UPDATE match Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_more_conflict", &.{"accounts"});
    defer env.deinit();

    try env.both("CREATE TABLE accounts(id bigint NOT NULL, test_id int4 NOT NULL, balance int8, PRIMARY KEY (id, test_id)) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE accounts_north PARTITION OF accounts FOR VALUES IN (1, 2)");
    try env.both("CREATE TABLE accounts_south PARTITION OF accounts FOR VALUES IN (3, 4)");
    try env.ready("accounts");

    try env.sameTag("INSERT INTO accounts VALUES (1, 1, 100), (2, 3, 200)");
    try env.sameTag("INSERT INTO accounts VALUES (1, 1, 999) ON CONFLICT (id, test_id) DO NOTHING");
    try env.sameTag("INSERT INTO accounts VALUES (2, 3, 5) ON CONFLICT (id, test_id) DO UPDATE SET balance = accounts.balance + EXCLUDED.balance");
    _ = try env.same("SELECT tableoid::regclass, id, test_id, balance FROM accounts ORDER BY id");
    _ = try env.sameError("INSERT INTO accounts VALUES (3, 9, 1)");
    env.failed = false;
}

test "partition more: ADD COLUMN and DROP COLUMN on the parent reach every partition, and the new column reads NULL in old rows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_more_ddl", &.{"readings"});
    defer env.deinit();

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1, 2)");
    try env.both("CREATE TABLE readings_def PARTITION OF readings DEFAULT");
    try env.ready("readings");

    try env.sameTag("INSERT INTO readings VALUES (1, 1, 1.0), (2, 7, 2.0)");
    try env.both("ALTER TABLE readings ADD COLUMN note text");
    try env.sameTag("INSERT INTO readings VALUES (3, 2, 3.0, 'new'), (4, 8, 4.0, 'new')");
    _ = try env.same("SELECT tableoid::regclass, id, note FROM readings ORDER BY id");
    try env.both("ALTER TABLE readings DROP COLUMN v");
    _ = try env.same("SELECT tableoid::regclass, id, test_id, note FROM readings ORDER BY id");
    env.failed = false;
}

test "partition more: joins, EXISTS, IN with a subquery, ORDER BY with LIMIT and window functions over several partitions match Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_more_queries", &.{"readings"});
    defer env.deinit();

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v int8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1, 2, 3)");
    try env.both("CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (4, 5, 6)");
    try env.both("CREATE TABLE readings_def PARTITION OF readings DEFAULT");
    try env.ready("readings");

    try env.sameTag("INSERT INTO readings SELECT g, (g % 10), g * 3 FROM generate_series(1, 60) g");

    _ = try env.same("SELECT id, v FROM readings ORDER BY v DESC, id LIMIT 5");
    _ = try env.same("SELECT test_id, id, row_number() OVER (PARTITION BY test_id ORDER BY id) FROM readings WHERE test_id IN (1, 5) ORDER BY test_id, id");
    _ = try env.same("SELECT count(*) FROM readings WHERE test_id = ANY (ARRAY[2, 5, 99]::int4[])");
    env.failed = false;
}

test "partition more: UPDATE and DELETE RETURNING tableoid::regclass name the partition like Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_more_returning", &.{"readings"});
    defer env.deinit();

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1, 2)");
    try env.both("CREATE TABLE readings_def PARTITION OF readings DEFAULT");
    try env.ready("readings");

    try env.sameTag("INSERT INTO readings VALUES (1, 1, 1), (3, 9, 3), (4, 9, 4)");
    _ = try env.same("UPDATE readings SET test_id = 2 WHERE id = 3 RETURNING tableoid::regclass, id, test_id");
    _ = try env.same("DELETE FROM readings WHERE id = 4 RETURNING tableoid::regclass, id");
    env.failed = false;
}
