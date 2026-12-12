const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

test "a Postgres HASH partitioned table puts every row in the same partition as Postgres for integer, bigint and text keys" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_pg_hash", &.{ "readings", "big", "names" });
    defer env.deinit();
    const c = &env.c;

    const tables = [_]struct { name: []const u8, ty: []const u8, gen: []const u8 }{
        .{ .name = "readings", .ty = "int4", .gen = "g" },
        .{ .name = "big", .ty = "int8", .gen = "g * 1000003 - 99999999999" },
        .{ .name = "names", .ty = "text", .gen = "'name-' || g || repeat('x', g % 23)" },
    };
    for (tables) |t| {
        try env.both(try std.fmt.allocPrint(a, "CREATE TABLE {s}(id bigint NOT NULL, test_id {s}, v float8) PARTITION BY HASH (test_id)", .{ t.name, t.ty }));
        try env.both(try std.fmt.allocPrint(a, "CREATE TABLE {s}_r0 PARTITION OF {s} FOR VALUES WITH (MODULUS 2, REMAINDER 0)", .{ t.name, t.name }));
        try env.both(try std.fmt.allocPrint(a, "CREATE TABLE {s}_r1 PARTITION OF {s} FOR VALUES WITH (MODULUS 4, REMAINDER 1)", .{ t.name, t.name }));
        try env.both(try std.fmt.allocPrint(a, "CREATE TABLE {s}_r3 PARTITION OF {s} FOR VALUES WITH (MODULUS 8, REMAINDER 3)", .{ t.name, t.name }));
    }
    try env.ready("readings, big, names");

    for (tables) |t| {
        const pick = try std.fmt.allocPrint(a, "SELECT g, {s} FROM generate_series(-300, 300) g", .{t.gen});
        const ok_rows = try c.psql(pc.ref_db, try std.fmt.allocPrint(a, "SELECT count(*) FROM ({s}) s(g, k) WHERE satisfies_hash_partition('{s}'::regclass, 2, 0, k) OR satisfies_hash_partition('{s}'::regclass, 4, 1, k) OR satisfies_hash_partition('{s}'::regclass, 8, 3, k)", .{ pick, t.name, t.name, t.name }));
        try cl.expect(!std.mem.eql(u8, ok_rows, "0") and !std.mem.eql(u8, ok_rows, "601"), "{s}: the sample must hit both covered and missing remainders, got {s}", .{ t.name, ok_rows });
        const ins = try std.fmt.allocPrint(a, "INSERT INTO {s} SELECT g, k, g * 0.5 FROM ({s}) s(g, k) WHERE satisfies_hash_partition('{s}'::regclass, 2, 0, k) OR satisfies_hash_partition('{s}'::regclass, 4, 1, k) OR satisfies_hash_partition('{s}'::regclass, 8, 3, k)", .{ t.name, pick, t.name, t.name, t.name });
        _ = try c.psql(pc.ref_db, ins);
        const rows = try c.psql(pc.ref_db, try std.fmt.allocPrint(a, "SELECT string_agg(format('(%s, %L, %s)', id, test_id, v), ', ' ORDER BY id) FROM {s}", .{t.name}));
        _ = try c.psql(c.db_name, try std.fmt.allocPrint(a, "INSERT INTO {s} VALUES {s}", .{ t.name, rows }));
        _ = try env.same(try std.fmt.allocPrint(a, "SELECT tableoid::regclass, count(*), min(id), max(id) FROM {s} GROUP BY 1 ORDER BY 1", .{t.name}));
        _ = try env.same(try std.fmt.allocPrint(a, "SELECT string_agg(id::text, ',' ORDER BY id) FROM {s} WHERE tableoid = '{s}_r3'::regclass", .{ t.name, t.name }));
        const missing = try c.psql(pc.ref_db, try std.fmt.allocPrint(a, "SELECT quote_literal(k) FROM ({s}) s(g, k) WHERE NOT (satisfies_hash_partition('{s}'::regclass, 2, 0, k) OR satisfies_hash_partition('{s}'::regclass, 4, 1, k) OR satisfies_hash_partition('{s}'::regclass, 8, 3, k)) ORDER BY g LIMIT 1", .{ pick, t.name, t.name, t.name }));
        _ = try env.sameError(try std.fmt.allocPrint(a, "INSERT INTO {s} VALUES (100000, {s}, 0)", .{ t.name, missing }));
        const one = try c.psql(pc.ref_db, try std.fmt.allocPrint(a, "SELECT quote_literal(test_id) FROM {s} ORDER BY id LIMIT 1", .{t.name}));
        _ = try env.same(try std.fmt.allocPrint(a, "SELECT tableoid::regclass, id FROM {s} WHERE test_id = {s} ORDER BY id", .{ t.name, one }));
    }
    try env.sameTag("INSERT INTO readings VALUES (200000, NULL, 0)");
    _ = try env.same("SELECT tableoid::regclass, id FROM readings WHERE test_id IS NULL");
    env.failed = false;
}
