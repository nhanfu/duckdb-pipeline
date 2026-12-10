const std = @import("std");
const cl = @import("../framework/cluster.zig");

const orders_base = 100000;
const readings_base = 100000;
const rounds = 5;
const timeout_s = 240;

const pg_orders = "SELECT concat_ws('|', count(*), sum(id), floor(sum(amount))::numeric, count(*) FILTER (WHERE paid), sum((extract(epoch from updated_at) * 1000)::numeric)::numeric(30,0)) FROM orders";
const dk_orders = "SELECT concat_ws('|', count(*), sum(id), CAST(floor(sum(amount)) AS HUGEINT), count(*) FILTER (WHERE paid), CAST(sum(epoch_ms(updated_at)) AS HUGEINT)) FROM orders";
const pg_readings = "SELECT concat_ws('|', count(*), sum(device_id), count(note), floor(sum(value))::numeric, sum((extract(epoch from ts) * 1000)::numeric)::numeric(30,0)) FROM readings";
const dk_readings = "SELECT concat_ws('|', count(*), sum(device_id), count(note), CAST(floor(sum(value)) AS HUGEINT), CAST(sum(epoch_ms(ts)) AS HUGEINT)) FROM readings";

const extra_conf = "duck.tables = 'readings:appender,orders:appender'";

test "replicated tables converge with Postgres through the endpoint" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var c = try cl.Cluster.init(a, std.testing.io, "converges");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db(extra_conf);
    try c.start();
    const db = c.db_name;

    _ = try c.psql(db, "CREATE TABLE readings(device_id int4 NOT NULL, sensor_id int2 NOT NULL, ts timestamptz NOT NULL, value float8, quality int2, note text, PRIMARY KEY(device_id, sensor_id, ts))");
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings, orders");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO orders SELECT g, 'c' || (g % 100), (g % 1000)::float8, 'new', timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), false FROM generate_series(1, {d}) g", .{orders_base}));
    _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, CASE WHEN g % 10 = 0 THEN NULL ELSE 'n' || g END FROM generate_series(1, {d}) g", .{readings_base}));

    try converge(&c, a, "snapshot");
    try workload(&c, a);
    try converge(&c, a, "after the write rounds");

    c.stop();
    const log = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, c.pg_log, a, .limited(1 << 22));
    if (std.mem.indexOf(u8, log, "duck: replicator starting") == null) return cl.fail("log has no replicator start line", .{});
    if (std.mem.indexOf(u8, log, "duck: replicator stopped") == null) return cl.fail("worker did not stop cleanly when Postgres shut down", .{});
    failed = false;
}

fn converge(c: *cl.Cluster, a: std.mem.Allocator, label: []const u8) !void {
    var last_pg: []const u8 = "";
    var last_dk: []const u8 = "";
    var t: usize = 0;
    while (t < timeout_s) : (t += 1) {
        const pg = try c.psql(c.db_name, pg_orders);
        const dk = cl.Cluster.line(c.query(dk_orders) catch "", 2);
        last_pg = pg;
        last_dk = dk;
        if (std.mem.eql(u8, pg, dk)) {
            const pg2 = try c.psql(c.db_name, pg_readings);
            const dk2 = cl.Cluster.line(c.query(dk_readings) catch "", 2);
            if (std.mem.eql(u8, pg2, dk2)) {
                return;
            }
        }
        std.Io.sleep(std.testing.io, .fromSeconds(1), .awake) catch {};
    }
    _ = a;
    return cl.fail("{s}: no convergence after {d}s, postgres={s} endpoint={s}", .{ label, timeout_s, last_pg, last_dk });
}

fn workload(c: *cl.Cluster, a: std.mem.Allocator) !void {
    var next_o: usize = orders_base + 1;
    var next_r: usize = readings_base + 1;
    for (0..rounds) |r| {
        const lo_u = 1 + r * 5000;
        const lo_d = 50001 + r * 1000;
        const lo_o = next_o;
        const lo_r = next_r;
        next_o += 10000;
        next_r += 10000;
        const sql = try std.fmt.allocPrint(a,
            \\BEGIN;
            \\INSERT INTO orders SELECT g, 'c' || (g % 100), (g % 1000)::float8, 'new', timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), false FROM generate_series({d}, {d}) g;
            \\UPDATE orders SET status = 'paid', amount = amount + 1, paid = true, updated_at = timestamptz '2026-12-08 00:00:00+00' + ({d} * interval '1 second') WHERE id BETWEEN {d} AND {d};
            \\DELETE FROM orders WHERE id BETWEEN {d} AND {d};
            \\INSERT INTO readings SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, CASE WHEN g % 10 = 0 THEN NULL ELSE 'n' || g END FROM generate_series({d}, {d}) g;
            \\COMMIT;
        , .{ lo_o, lo_o + 9999, r, lo_u, lo_u + 4999, lo_d, lo_d + 999, lo_r, lo_r + 9999 });
        _ = try c.psql(c.db_name, sql);
    }
}
