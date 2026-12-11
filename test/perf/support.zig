const std = @import("std");
const cl = @import("../framework/cluster.zig");

pub fn envInt(name: []const u8, default: usize) usize {
    const s = cl.envOr(name, "");
    if (s.len == 0) return default;
    return std.fmt.parseInt(usize, s, 10) catch default;
}

pub fn nowMs(io: std.Io) f64 {
    const ts = std.Io.Clock.awake.now(io);
    return @as(f64, @floatFromInt(ts.nanoseconds)) / 1e6;
}

pub fn sleepMs(io: std.Io, ms: i64) void {
    std.Io.sleep(io, .fromMilliseconds(ms), .awake) catch {};
}

pub fn hasSnapshotDone(log: []const u8) bool {
    var it = std.mem.splitScalar(u8, log, '\n');
    while (it.next()) |ln| {
        if (!std.mem.startsWith(u8, ln, "snapshot: ")) continue;
        if (std.mem.indexOf(u8, ln, " rows, ") != null) return true;
    }
    return false;
}

pub fn waitSnapshot(c: *cl.Cluster, timeout_s: usize) !void {
    for (0..timeout_s) |_| {
        const log = try c.readLog();
        if (hasSnapshotDone(log)) return;
        c.sleepSec(1);
    }
    return cl.fail("no snapshot line in the server log after {d}s", .{timeout_s});
}

pub fn lastSnapshotLine(log: []const u8) []const u8 {
    var found: []const u8 = "";
    var it = std.mem.splitScalar(u8, log, '\n');
    while (it.next()) |ln| {
        if (std.mem.indexOf(u8, ln, "snapshot: ") != null) found = ln;
    }
    return found;
}

/// Polls an endpoint scalar every 100 ms until it equals `want`; returns the elapsed milliseconds.
pub fn pollScalar(c: *cl.Cluster, sql: []const u8, want: []const u8, timeout_ms: usize) !f64 {
    const start = nowMs(c.io);
    var last: []const u8 = "";
    while (nowMs(c.io) - start < @as(f64, @floatFromInt(timeout_ms))) {
        last = c.scalar(sql) catch "";
        if (std.mem.eql(u8, last, want)) return nowMs(c.io) - start;
        sleepMs(c.io, 100);
    }
    return cl.fail("endpoint [{s}] = '{s}' after {d} ms, want '{s}'", .{ sql, last, timeout_ms, want });
}

/// Returns "1,2,...,k".
pub fn keyList(a: std.mem.Allocator, k: usize) ![]const u8 {
    var s: []const u8 = "1";
    for (2..k + 1) |j| s = try std.fmt.allocPrint(a, "{s},{d}", .{ s, j });
    return s;
}

/// Number of data rows in an endpoint response (header and the trailing "C ..." line excluded).
pub fn dataRowCount(text: []const u8) usize {
    var n: usize = 0;
    var idx: usize = 0;
    var it = std.mem.splitScalar(u8, text, '\n');
    while (it.next()) |ln| : (idx += 1) {
        if (idx == 0 or std.mem.startsWith(u8, ln, "C ")) continue;
        n += 1;
    }
    return n;
}

/// True when psql's '|'-separated output equals the endpoint's tab-separated data rows.
pub fn samePipeRows(pg: []const u8, ep: []const u8) bool {
    var pg_it = std.mem.splitScalar(u8, pg, '\n');
    var ep_it = std.mem.splitScalar(u8, ep, '\n');
    var idx: usize = 0;
    while (ep_it.next()) |eline| : (idx += 1) {
        if (idx == 0 or std.mem.startsWith(u8, eline, "C ")) continue;
        const pline = pg_it.next() orelse return false;
        if (pline.len != eline.len) return false;
        for (pline, eline) |p, e| {
            const mapped: u8 = if (e == '\t') '|' else e;
            if (p != mapped) return false;
        }
    }
    return pg_it.next() == null;
}

/// Writes a CSV file under the cluster work directory with DuckDB's CSV writer and returns its path.
pub fn genCsv(c: *cl.Cluster, a: std.mem.Allocator, name: []const u8, select_sql: []const u8) ![]const u8 {
    const path = try c.path(name);
    _ = try c.duckdbCli(try c.path("gen.duckdb"), try std.fmt.allocPrint(a, "COPY ({s}) TO '{s}' (FORMAT csv, HEADER false)", .{ select_sql, path }));
    return path;
}

pub fn perfLine(comptime fmt: []const u8, args: anytype) void {
    std.debug.print("PERF " ++ fmt ++ "\n", args);
}

/// Inserts charge/discharge rows for one test id in batches, as the bash writer did.
pub const ChargeWriter = struct {
    c: cl.Cluster,
    tid: usize,
    points: usize,
    batch: usize,
    ppc: usize,
    err: ?anyerror = null,

    pub fn main(self: *ChargeWriter) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        self.run() catch |e| {
            self.err = e;
        };
    }

    fn run(self: *ChargeWriter) !void {
        const a = self.c.gpa;
        const db = self.c.db_name;
        const h = self.ppc / 2;
        var b: usize = 0;
        while (b < self.points) : (b += self.batch) {
            const sql = try std.fmt.allocPrint(a,
                \\INSERT INTO iv_basic_table
                \\  SELECT {d}, (g % 8) + 1, ((g - g % {d}) / {d})::int, g,
                \\    CASE WHEN g % {d} < {d} THEN 'charge' ELSE 'discharge' END,
                \\    CASE WHEN g % {d} < {d} THEN 1.0 ELSE -1.0 END,
                \\    CASE WHEN g % {d} < {d} THEN 3.0 + 1.2 * ((g % {d}) / {d}::float8)
                \\         ELSE 4.2 - 1.2 * ((g % {d} - {d}) / {d}::float8) END,
                \\    timestamptz '2026-12-09 00:00:00+00' + g * interval '1 second'
                \\  FROM generate_series({d}, {d}) g
            , .{ self.tid, self.ppc, self.ppc, self.ppc, h, self.ppc, h, self.ppc, h, self.ppc, h, self.ppc, h, h, b + 1, b + self.batch });
            _ = try self.c.psql(db, sql);
        }
        _ = try self.c.psql(db, try std.fmt.allocPrint(a, "UPDATE testlist_table SET status = 'done' WHERE test_id = {d}", .{self.tid}));
    }
};

pub const charge_table_ddl = "CREATE TABLE iv_basic_table(test_id int4 NOT NULL, channel int2 NOT NULL, cycle int4 NOT NULL, point int4 NOT NULL, step text NOT NULL, current float8, voltage float8, ts timestamptz NOT NULL)";
pub const testlist_ddl = "CREATE TABLE testlist_table(test_id int4 PRIMARY KEY, status text NOT NULL)";

/// Chart query over the last `last` cycles, sampled with `stride`, limited to `max` rows.
pub fn chartSql(a: std.mem.Allocator, id: usize, first_cycle: i64, stride: usize, max: usize) ![]const u8 {
    return std.fmt.allocPrint(a, "SELECT epoch_us(ts) AS test_time, voltage, current FROM iv_basic_table WHERE test_id = {d} AND cycle >= {d} AND point % {d} = 0 ORDER BY point LIMIT {d}", .{ id, first_cycle, stride, max });
}

pub fn median(times: []u64) u64 {
    std.mem.sort(u64, times, {}, std.sort.asc(u64));
    return times[(times.len + 1) / 2 - 1];
}

/// True when a psql '|'-separated line equals an endpoint line whose tabs are the separators.
pub fn eqPipe(pg: []const u8, ep: []const u8) bool {
    if (pg.len != ep.len) return false;
    for (pg, ep) |p, e| {
        const mapped: u8 = if (e == '\t') '|' else e;
        if (p != mapped) return false;
    }
    return true;
}

/// Returns "from,from+1,...,from+count-1".
pub fn rangeList(a: std.mem.Allocator, from: usize, count: usize) ![]const u8 {
    var s: []const u8 = try std.fmt.allocPrint(a, "{d}", .{from});
    for (1..count) |j| s = try std.fmt.allocPrint(a, "{s},{d}", .{ s, from + j });
    return s;
}
