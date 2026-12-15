const std = @import("std");
const cl = @import("../framework/cluster.zig");

const batches = 200;

const Writer = struct {
    c: cl.Cluster,
    done: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    fn main(self: *Writer) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        self.run();
        self.done.store(true, .seq_cst);
    }

    fn run(self: *Writer) void {
        const a = self.c.gpa;
        const db = self.c.db_name;
        for (0..batches) |b| {
            const lo = b * 1000 + 1;
            const sql = std.fmt.allocPrint(a,
                \\BEGIN;
                \\INSERT INTO orders SELECT g, 'c' || (g % 100), (g % 1000)::float8, 'new', timestamptz '2026-12-07 00:00:00+00', false FROM generate_series({d}, {d}) g;
                \\UPDATE orders SET status = 'paid', paid = true WHERE id BETWEEN {d} AND {d};
                \\DELETE FROM orders WHERE id BETWEEN {d} AND {d};
                \\INSERT INTO readings SELECT g % 10000, (g % 16)::int2, timestamptz '2026-12-07 00:00:00+00' + (g * interval '1 millisecond'), g + 0.5, (g % 4)::int2, 'n' || g FROM generate_series({d}, {d}) g;
                \\COMMIT;
            , .{ lo, lo + 999, lo, lo + 99, lo + 500, lo + 509, lo, lo + 999 }) catch return;
            _ = self.c.psqlOutcome(db, sql) catch {};
            std.Io.sleep(std.testing.io, .fromMilliseconds(50), .awake) catch {};
        }
    }
};

fn workerPid(c: *cl.Cluster) !?[]const u8 {
    const pidfile = try c.readFileAt(try cl.join(c.gpa, c.pgdata, "postmaster.pid"));
    const pm = std.mem.trim(u8, cl.Cluster.line(pidfile, 1), " \r\n");
    const r = try std.process.run(c.gpa, c.io, .{ .argv = &.{ "pgrep", "-P", pm, "-f", "duck replicator" } });
    const line = std.mem.trim(u8, r.stdout, " \r\n\t");
    if (line.len == 0) return null;
    const nl = std.mem.indexOfScalar(u8, line, '\n') orelse line.len;
    return line[0..nl];
}

test "killing the replicator worker mid-write recovers, and DuckDB converges to Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "kill_resume");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    try c.init_db("duck.tables = 'readings:appender,orders:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE readings(device_id int4 NOT NULL, sensor_id int2 NOT NULL, ts timestamptz NOT NULL, value float8, quality int2, note text, PRIMARY KEY(device_id, sensor_id, ts))");
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, customer text, amount double precision, status text, updated_at timestamptz, paid boolean)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE readings, orders");

    var writer = Writer{ .c = c };
    const thread = try std.Thread.spawn(.{}, Writer.main, .{&writer});

    var old: []const u8 = "";
    for (0..120) |_| {
        if (try workerPid(&c)) |pid| {
            old = try a.dupe(u8, pid);
            break;
        }
        c.sleepSec(1);
    }
    try cl.expect(old.len > 0, "no duck replicator background worker found", .{});
    c.sleepSec(2);
    try cl.expect(!writer.done.load(.seq_cst), "writer finished before the kill; raise batches so the test is meaningful", .{});
    const kill = try std.process.run(a, std.testing.io, .{ .argv = &.{ "kill", "-9", old } });
    try cl.expect(kill.term == .exited and kill.term.exited == 0, "could not kill worker {s}", .{old});
    std.debug.print("killed -9 worker {s} during writes\n", .{old});
    thread.join();

    var new: ?[]const u8 = null;
    for (0..120) |_| {
        if (try workerPid(&c)) |pid| {
            if (!std.mem.eql(u8, pid, old)) {
                new = try a.dupe(u8, pid);
                break;
            }
        }
        c.sleepSec(1);
    }
    try cl.expect(new != null, "worker was not restarted after the crash", .{});

    try converge(&c, a, "after worker crash");
    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, "duck: replicator starting") != null, "log has no replicator start line", .{});
    c.stop();
    failed = false;
}

fn converge(c: *cl.Cluster, a: std.mem.Allocator, label: []const u8) !void {
    const pg_orders = "SELECT concat_ws('|', count(*), sum(id), floor(sum(amount))::numeric, count(*) FILTER (WHERE paid)) FROM orders";
    const dk_orders = "SELECT concat_ws('|', count(*), sum(id), CAST(floor(sum(amount)) AS HUGEINT), count(*) FILTER (WHERE paid)) FROM orders";
    const pg_readings = "SELECT concat_ws('|', count(*), sum(device_id), count(note), floor(sum(value))::numeric) FROM readings";
    const dk_readings = "SELECT concat_ws('|', count(*), sum(device_id), count(note), CAST(floor(sum(value)) AS HUGEINT)) FROM readings";
    var pg: []const u8 = "";
    var dk: []const u8 = "";
    for (0..120) |t| {
        pg = try c.psql(c.db_name, pg_orders);
        dk = c.scalar(dk_orders) catch "";
        if (std.mem.eql(u8, pg, dk)) {
            pg = try c.psql(c.db_name, pg_readings);
            dk = c.scalar(dk_readings) catch "";
            if (std.mem.eql(u8, pg, dk)) {
                std.debug.print("{s}: converged after {d}s ({s})\n", .{ label, t, pg });
                return;
            }
        }
        c.sleepSec(1);
    }
    _ = a;
    return cl.fail("{s}: did not converge, postgres={s} endpoint={s}", .{ label, pg, dk });
}
