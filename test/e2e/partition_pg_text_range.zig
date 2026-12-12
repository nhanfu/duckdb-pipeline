const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "RANGE partitioning by a text key is refused unless the key collation is C or POSIX, and with COLLATE C rows and pruning match Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_text_range", &.{ "rt", "rc" });
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;

    try env.both("CREATE TABLE rc(id bigint NOT NULL, test_id text, v float8) PARTITION BY RANGE (test_id COLLATE \"C\")");
    try env.both("CREATE TABLE rc_lo PARTITION OF rc FOR VALUES FROM ('a') TO ('b')");
    try env.both("CREATE TABLE rc_up PARTITION OF rc FOR VALUES FROM ('A') TO ('Z')");
    try env.both("CREATE TABLE rc_def PARTITION OF rc DEFAULT");
    const create = "CREATE TABLE rt(id bigint NOT NULL, test_id text, v float8) PARTITION BY RANGE (test_id COLLATE \"en_US.utf8\")";
    const err = try env.pgError(db, create);
    if (err.len == 0) {
        _ = try c.psql(pc.ref_db, create);
        try env.both("CREATE TABLE rt_lo PARTITION OF rt FOR VALUES FROM ('a') TO ('b')");
        try env.both("CREATE TABLE rt_def PARTITION OF rt DEFAULT");
        try env.ready("rt, rc");
        try env.sameTag("INSERT INTO rt VALUES (1, 'Ab', 1), (2, 'A', 1), (3, 'ábc', 1), (4, 'a', 1)");
        _ = try env.same("SELECT tableoid::regclass, id, test_id FROM rt ORDER BY id");
        _ = try env.same("SELECT string_agg(id::text, ',' ORDER BY id) FROM rt WHERE test_id = 'Ab' OR test_id = 'ábc'");
        return cl.fail("RANGE on a text key with collation en_US.utf8 was accepted", .{});
    }
    try cl.expect(std.mem.startsWith(u8, err, "ERROR:  0A000: ") and std.mem.indexOf(u8, err, "COLLATE \"C\"") != null, "the refusal was '{s}'", .{err});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM pg_class WHERE relname = 'rt'"), "0"), "the refused table was created", .{});

    try env.both("CREATE TABLE rt(id bigint NOT NULL, test_id text, v float8)");
    try env.ready("rt, rc");
    try env.sameTag("INSERT INTO rc VALUES (1, 'Ab', 1), (2, 'A', 1), (3, 'ábc', 1), (4, 'a', 1), (5, 'b', 1)");
    _ = try env.same("SELECT tableoid::regclass, id, test_id FROM rc ORDER BY id");
    _ = try env.same("SELECT string_agg(id::text, ',' ORDER BY id) FROM rc WHERE test_id = 'Ab' OR test_id = 'ábc'");
    _ = try env.same("SELECT string_agg(id::text, ',' ORDER BY id) FROM rc WHERE test_id COLLATE \"C\" >= 'a' AND test_id COLLATE \"C\" < 'b'");
    env.failed = false;
}
