const std = @import("std");
const cl = @import("../framework/cluster.zig");
const sup = @import("support.zig");

test "perf: mixed INSERT, UPDATE and DELETE rounds replicated into the appender" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "stream_mixed_dml_throughput_sql");
    var failed = true;
    defer c.deinit(failed);

    const base = sup.envInt("BASE", 200_000);
    const rounds = sup.envInt("ROUNDS", 10);
    const batch = sup.envInt("BATCH", 50_000);
    const wait_s = sup.envInt("WAIT_S", 600);
    const db = c.db_name;

    try c.init_db("duck.tables = 'orders:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c' || (g % 100), g * 0.5 FROM generate_series(1, {d}) g", .{base}));
    try sup.waitSnapshot(&c, wait_s);
    const count = try c.scalar("SELECT count(*) AS n FROM orders");
    try cl.expect(std.mem.eql(u8, count, try std.fmt.allocPrint(a, "{d}", .{base})), "snapshot has {s} rows, want {d}", .{ count, base });

    var ops: usize = 0;
    const start = sup.nowMs(c.io);
    var next: usize = base + 1;
    for (0..rounds) |_| {
        const hi = next + batch - 1;
        _ = try c.psql(db, try std.fmt.allocPrint(a, "BEGIN; INSERT INTO orders SELECT g, 'n', g * 0.5 FROM generate_series({d}, {d}) g; UPDATE orders SET amount = amount + 1 WHERE id BETWEEN {d} AND {d} AND id % 2 = 0; DELETE FROM orders WHERE id BETWEEN {d} AND {d} AND id % 5 = 0; COMMIT;", .{ next, hi, next, hi, next, hi }));
        ops += batch + batch / 2 + batch / 5;
        next = hi + 1;
    }
    const pg_v = try c.psql(db, "SELECT count(*) || '|' || (round(sum(amount) * 100))::bigint FROM orders");
    _ = try sup.pollScalar(&c, "SELECT count(*) || '|' || CAST(round(sum(amount) * 100) AS BIGINT) AS s FROM orders", pg_v, wait_s * 1000);
    const ms = sup.nowMs(c.io) - start;
    const rate = @as(f64, @floatFromInt(ops)) * 1000.0 / ms;
    sup.perfLine("stream mixed DML into the appender: about {d} operations (insert, update, delete) in {d:.0} ms, about {d:.0} operations/s", .{ ops, ms, rate });
    failed = false;
}
