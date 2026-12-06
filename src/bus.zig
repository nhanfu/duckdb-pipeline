const std = @import("std");
const c = @import("c");
const ack = @import("ack.zig");
const queue = @import("queue.zig");
const sync = @import("sync.zig");
const bufZ = queue.bufZ;
const Allocator = std.mem.Allocator;

pub const max_id = 96;

pub const control_sql =
    \\CREATE SCHEMA IF NOT EXISTS duck_ctl;
    \\CREATE UNLOGGED TABLE IF NOT EXISTS duck_ctl.node_status(name text PRIMARY KEY, applied bigint NOT NULL DEFAULT 0,
    \\  seen_ms bigint NOT NULL DEFAULT 0, pos bigint NOT NULL DEFAULT 0);
    \\CREATE UNLOGGED TABLE IF NOT EXISTS duck_ctl.relay_status(k text PRIMARY KEY, v text NOT NULL);
    \\CREATE TABLE IF NOT EXISTS duck_ctl.node_flag(name text PRIMARY KEY, removed boolean NOT NULL DEFAULT false);
    \\CREATE TABLE IF NOT EXISTS duck_ctl.scope(k text PRIMARY KEY, v text NOT NULL);
;

pub const Error = error{ ControlDown, QueueDown, OutOfMemory, OpenFailed };

const NodeRec = struct {
    name: []u8,
    applied: u64 = 0,
    seen_ms: i64 = 0,
    pos: u64 = 0,
    removed: bool = false,
};

/// Trạng thái chia sẻ giữa relay và các thread node.
/// `mu` bảo vệ: nodes, safe, confirmed, gen, ctl. Queue có khóa riêng cho segment và rels.
/// Thứ tự khóa: Bus.mu rồi mới tới Queue.mu; Queue không bao giờ gọi ngược lại Bus.
/// Chỉ relay được gọi push, flush, setRel, trim; node chỉ gọi report, readAfter (qua NodeBus), loadRel.
pub const Bus = struct {
    gpa: Allocator,
    q: queue.Queue,
    mu: sync.Mutex,
    cv: sync.Cond,
    gen: u64 = 0,
    nodes: std.ArrayList(NodeRec) = .empty,
    safe: u64 = 0,
    confirmed: u64 = 0,
    timeout_ms: i64 = 30_000,
    ctl: ?*c.PGconn = null,
    ctl_err: [256]u8 = undefined,
    ctl_err_len: usize = 0,

    pub fn init(gpa: Allocator, queue_path: [:0]const u8) Error!Bus {
        return .{
            .gpa = gpa,
            .q = queue.Queue.open(gpa, queue_path) catch return error.OpenFailed,
            .mu = sync.Mutex.init(),
            .cv = sync.Cond.init(),
        };
    }

    pub fn deinit(self: *Bus) void {
        for (self.nodes.items) |n| self.gpa.free(n.name);
        self.nodes.deinit(self.gpa);
        if (self.ctl) |cn| c.PQfinish(cn);
        self.ctl = null;
        self.q.deinit();
        self.cv.deinit();
        self.mu.deinit();
    }

    fn setCtlErr(self: *Bus, msg: [*c]const u8) void {
        const s = std.mem.trim(u8, std.mem.span(msg), " \n");
        const k = @min(s.len, self.ctl_err.len);
        @memcpy(self.ctl_err[0..k], s[0..k]);
        self.ctl_err_len = k;
    }

    fn ctlFail(self: *Bus, conn: *c.PGconn, r: ?*c.PGresult) Error {
        if (r) |res| self.setCtlErr(c.PQresultErrorMessage(res)) else self.setCtlErr(c.PQerrorMessage(conn));
        return error.ControlDown;
    }

    pub fn attachControl(self: *Bus, conninfo: [:0]const u8) Error!void {
        self.mu.lock();
        defer self.mu.unlock();
        self.ctl_err_len = 0;
        const conn = c.PQconnectdb(conninfo.ptr) orelse return error.ControlDown;
        if (c.PQstatus(conn) != c.CONNECTION_OK) {
            self.setCtlErr(c.PQerrorMessage(conn));
            c.PQfinish(conn);
            return error.ControlDown;
        }
        self.ctl = conn;
        try self.ctlExec("SELECT set_config('duck.route_reads', 'off', false)", &.{});
        try self.ctlExec(control_sql, &.{});
    }

    pub fn errorMessage(self: *const Bus) []const u8 {
        if (self.ctl_err_len > 0) return self.ctl_err[0..self.ctl_err_len];
        return self.q.errorMessage();
    }

    /// Gọi khi đang giữ `mu`.
    fn ctlExec(self: *Bus, sql: [:0]const u8, params: []const []const u8) Error!void {
        const conn = self.ctl orelse return;
        self.ctl_err_len = 0;
        if (params.len == 0) {
            const r = c.PQexec(conn, sql.ptr);
            defer if (r) |res| c.PQclear(res);
            if (r == null) return self.ctlFail(conn, null);
            switch (c.PQresultStatus(r.?)) {
                c.PGRES_COMMAND_OK, c.PGRES_TUPLES_OK => return,
                else => return self.ctlFail(conn, r),
            }
        }
        var zs: [8][:0]u8 = undefined;
        var vals: [8][*c]const u8 = undefined;
        var made: usize = 0;
        defer for (zs[0..made]) |z| self.gpa.free(z);
        for (params, 0..) |p, i| {
            zs[i] = std.fmt.allocPrintSentinel(self.gpa, "{s}", .{p}, 0) catch return error.OutOfMemory;
            vals[i] = zs[i].ptr;
            made += 1;
        }
        const r = c.PQexecParams(conn, sql.ptr, @intCast(params.len), null, if (params.len > 0) &vals else null, null, null, 0);
        defer if (r) |res| c.PQclear(res);
        if (r == null) return self.ctlFail(conn, null);
        switch (c.PQresultStatus(r.?)) {
            c.PGRES_COMMAND_OK, c.PGRES_TUPLES_OK => {},
            else => return self.ctlFail(conn, r),
        }
    }

    /// Gọi khi đang giữ `mu`.
    fn findNode(self: *Bus, name: []const u8) ?*NodeRec {
        for (self.nodes.items) |*n| if (std.mem.eql(u8, n.name, name)) return n;
        return null;
    }

    /// Gọi khi đang giữ `mu`.
    fn node(self: *Bus, name: []const u8) Error!*NodeRec {
        if (self.findNode(name)) |n| return n;
        const copy = self.gpa.dupe(u8, name) catch return error.OutOfMemory;
        errdefer self.gpa.free(copy);
        try self.nodes.append(self.gpa, .{ .name = copy });
        return &self.nodes.items[self.nodes.items.len - 1];
    }

    fn wakeLocked(self: *Bus) void {
        self.gen += 1;
        self.cv.broadcast();
    }

    /// Đánh thức mọi thread node đang chờ. Relay gọi sau mỗi lần commit hoặc đổi safe.
    pub fn wake(self: *Bus) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.wakeLocked();
    }

    pub fn generation(self: *Bus) u64 {
        self.mu.lock();
        defer self.mu.unlock();
        return self.gen;
    }

    /// Chờ tới khi có wake sau `seen` hoặc hết `timeout_ms`.
    pub fn waitGen(self: *Bus, seen: u64, timeout_ms: i64) void {
        self.mu.lock();
        defer self.mu.unlock();
        if (self.gen != seen) return;
        self.cv.timedWait(&self.mu, timeout_ms);
    }

    pub fn push(self: *Bus, lsn: u64, msg: []const u8) Error!void {
        self.q.append(lsn, msg) catch |e| return mapQueue(e);
    }

    pub fn setRel(self: *Bus, oid: u32, raw: []const u8) Error!void {
        self.q.setRel(oid, raw) catch |e| return mapQueue(e);
    }

    pub fn flush(self: *Bus) Error!void {
        self.q.commit() catch |e| return mapQueue(e);
        self.wake();
    }

    pub fn flushIfFull(self: *Bus) Error!void {
        const before = self.q.unflushed();
        self.q.commitIfFull() catch |e| return mapQueue(e);
        if (self.q.unflushed() != before) self.wake();
    }

    pub fn unflushed(self: *const Bus) usize {
        return self.q.unflushed();
    }

    pub fn setSafe(self: *Bus, lsn: u64) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.safe = lsn;
        self.wakeLocked();
    }

    pub fn safeLsn(self: *Bus) u64 {
        self.mu.lock();
        defer self.mu.unlock();
        return self.safe;
    }

    pub fn readNodes(self: *Bus, a: Allocator) Error![]ack.NodeState {
        self.mu.lock();
        defer self.mu.unlock();
        var list: std.ArrayList(ack.NodeState) = .empty;
        errdefer freeNodes(a, list.items);
        errdefer list.deinit(a);
        for (self.nodes.items) |n| {
            try list.append(a, .{
                .name = try a.dupe(u8, n.name),
                .applied = n.applied,
                .last_seen_ms = n.seen_ms,
                .removed = n.removed,
            });
        }
        return list.toOwnedSlice(a);
    }

    pub fn freeNodes(a: Allocator, nodes: []ack.NodeState) void {
        for (nodes) |n| a.free(n.name);
    }

    pub fn markRemoved(self: *Bus, name: []const u8) Error!void {
        self.mu.lock();
        defer self.mu.unlock();
        const n = try self.node(name);
        n.removed = true;
        try self.ctlExec("INSERT INTO duck_ctl.node_flag(name, removed) VALUES ($1, true) ON CONFLICT (name) DO UPDATE SET removed = true", &.{name});
    }

    pub fn setConfirmed(self: *Bus, lsn: u64) Error!void {
        self.mu.lock();
        defer self.mu.unlock();
        self.confirmed = lsn;
        var b: [24]u8 = undefined;
        const s = bufZ(&b, "{d}", .{lsn}) catch unreachable;
        try self.ctlExec("INSERT INTO duck_ctl.relay_status(k, v) VALUES ('confirmed', $1) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v", &.{s});
    }

    pub fn syncControl(self: *Bus) Error!void {
        self.mu.lock();
        defer self.mu.unlock();
        for (self.nodes.items) |n| {
            var a: [24]u8 = undefined;
            var s: [24]u8 = undefined;
            var p: [24]u8 = undefined;
            const av = bufZ(&a, "{d}", .{n.applied}) catch unreachable;
            const sv = bufZ(&s, "{d}", .{n.seen_ms}) catch unreachable;
            const pv = bufZ(&p, "{d}", .{n.pos}) catch unreachable;
            try self.ctlExec(
                \\INSERT INTO duck_ctl.node_status(name, applied, seen_ms, pos) VALUES ($1, $2, $3, $4)
                \\ON CONFLICT (name) DO UPDATE SET applied = EXCLUDED.applied, seen_ms = EXCLUDED.seen_ms, pos = EXCLUDED.pos
            , &.{ n.name, av, sv, pv });
        }
        const conn = self.ctl orelse return;
        self.ctl_err_len = 0;
        const r = c.PQexec(conn, "SELECT name FROM duck_ctl.node_flag WHERE removed");
        defer if (r) |res| c.PQclear(res);
        if (r == null) return self.ctlFail(conn, null);
        if (c.PQresultStatus(r.?) != c.PGRES_TUPLES_OK) return self.ctlFail(conn, r);
        for (0..@intCast(c.PQntuples(r.?))) |i| {
            const name = std.mem.span(c.PQgetvalue(r.?, @intCast(i), 0));
            if (self.findNode(name)) |n| n.removed = true;
        }
    }

    pub fn trim(self: *Bus, now_ms: i64) Error!void {
        const upto = blk: {
            self.mu.lock();
            defer self.mu.unlock();
            var min: ?u64 = null;
            for (self.nodes.items) |n| {
                if (n.removed or now_ms - n.seen_ms > self.timeout_ms) continue;
                min = if (min) |m| @min(m, n.pos) else n.pos;
            }
            break :blk min orelse return;
        };
        if (upto == 0) return;
        self.q.trimBefore(upto) catch |e| return mapQueue(e);
    }

    fn seqOf(self: *const Bus, id: []const u8) u64 {
        const dash = std.mem.lastIndexOfScalar(u8, id, '-') orelse return 0;
        if (!std.mem.eql(u8, id[0..dash], &self.q.epochHex())) return 0;
        return std.fmt.parseInt(u64, id[dash + 1 ..], 10) catch 0;
    }

    pub fn loadRel(self: *Bus, oid: u32) ?[]const u8 {
        return self.q.loadRel(oid) catch null;
    }

    pub fn isRemoved(self: *Bus, name: []const u8) bool {
        self.mu.lock();
        defer self.mu.unlock();
        const n = self.findNode(name) orelse return false;
        return n.removed;
    }

    pub fn clearRemoved(self: *Bus, name: []const u8) Error!void {
        self.mu.lock();
        defer self.mu.unlock();
        const n = try self.node(name);
        n.removed = false;
        try self.ctlExec("UPDATE duck_ctl.node_flag SET removed = false WHERE name = $1", &.{name});
    }

    /// Node báo tiến độ. Gọi từ thread của node đó, độc lập với node khác.
    pub fn report(self: *Bus, name: []const u8, lsn: u64, pos_id: []const u8, now_ms: i64) Error!void {
        const pos = self.seqOf(pos_id);
        self.mu.lock();
        defer self.mu.unlock();
        const n = try self.node(name);
        n.applied = lsn;
        n.seen_ms = now_ms;
        n.pos = pos;
    }
};

/// Góc nhìn của một node: queue đọc riêng (con trỏ, bộ đệm) và các thao tác chia sẻ qua Bus.
pub const NodeBus = struct {
    bus: *Bus,
    reader: queue.Reader,

    pub fn init(bus: *Bus) NodeBus {
        return .{ .bus = bus, .reader = bus.q.reader() };
    }

    pub fn deinit(self: *NodeBus) void {
        self.reader.deinit();
    }

    pub fn safeLsn(self: *NodeBus) u64 {
        return self.bus.safeLsn();
    }

    pub fn readAfter(self: *NodeBus, id: []const u8, count: usize) Error![]queue.Entry {
        return self.reader.readAfter(self.bus.seqOf(id), count) catch |e| return mapQueue(e);
    }

    pub fn report(self: *NodeBus, name: []const u8, lsn: u64, pos_id: []const u8, now_ms: i64) Error!void {
        return self.bus.report(name, lsn, pos_id, now_ms);
    }

    pub fn loadRel(self: *NodeBus, oid: u32) ?[]const u8 {
        return self.bus.loadRel(oid);
    }
};

fn mapQueue(e: queue.Error) Error {
    return switch (e) {
        error.OutOfMemory => error.OutOfMemory,
        error.OpenFailed => error.OpenFailed,
        error.QueryFailed => error.QueueDown,
    };
}

fn openTestBus(a: Allocator, dir: [:0]const u8) !Bus {
    queue.removeTree(a, dir);
    return Bus.init(a, dir);
}

test "bus: cắt theo node chậm nhất, bỏ node hết hạn" {
    const a = std.testing.allocator;
    var b = try openTestBus(a, "/tmp/duck_bus_test");
    defer b.deinit();
    b.timeout_ms = 1000;
    try b.push(10, "m1");
    try b.flush();
    try b.push(20, "m2");
    try b.flush();
    try b.push(30, "m3");
    try b.flush();
    try std.testing.expectEqual(@as(usize, 3), b.q.backlog());
    const epoch = b.q.epochHex();
    var id1: [96]u8 = undefined;
    var id3: [96]u8 = undefined;
    const pos1 = try std.fmt.bufPrint(&id1, "{s}-1", .{epoch[0..]});
    const pos3 = try std.fmt.bufPrint(&id3, "{s}-3", .{epoch[0..]});
    try b.report("slow", 10, pos1, 100);
    try b.trim(100);
    try std.testing.expectEqual(@as(usize, 2), b.q.backlog());
    try b.report("fast", 30, pos3, 150);
    try b.trim(150);
    try std.testing.expectEqual(@as(usize, 2), b.q.backlog());
    try b.report("fast", 30, pos3, 4900);
    try b.trim(4900);
    try std.testing.expectEqual(@as(usize, 0), b.q.backlog());
}

test "id từ epoch khác bị coi là đọc từ đầu" {
    const a = std.testing.allocator;
    var b = try openTestBus(a, "/tmp/duck_bus_test");
    defer b.deinit();
    try b.push(10, "m1");
    try b.flush();
    try std.testing.expectEqual(@as(u64, 0), b.seqOf("abc-5"));
    try std.testing.expectEqual(@as(u64, 0), b.seqOf("0-0"));
    const epoch = b.q.epochHex();
    var id: [96]u8 = undefined;
    const cur = try std.fmt.bufPrint(&id, "{s}-7", .{epoch[0..]});
    try std.testing.expectEqual(@as(u64, 7), b.seqOf(cur));
}

test "bus cờ removed và điểm xác nhận" {
    const a = std.testing.allocator;
    var b = try openTestBus(a, "/tmp/duck_bus_test");
    defer b.deinit();
    try b.report("n1", 100, "0-0", 1000);
    try b.report("n2", 50, "0-0", 900);
    try b.markRemoved("n2");
    try std.testing.expect(b.isRemoved("n2"));
    try std.testing.expect(!b.isRemoved("n1"));
    try b.clearRemoved("n2");
    try std.testing.expect(!b.isRemoved("n2"));
    const nodes = try b.readNodes(a);
    defer {
        Bus.freeNodes(a, nodes);
        a.free(nodes);
    }
    try std.testing.expectEqual(@as(usize, 2), nodes.len);
    try b.setConfirmed(77);
    try std.testing.expectEqual(@as(u64, 77), b.confirmed);
}

fn wallMs() i64 {
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
    return @as(i64, ts.tv_sec) * 1000 + @divTrunc(@as(i64, ts.tv_nsec), 1_000_000);
}

test "heartbeat từ thread riêng: node ngừng báo thì hết hạn, node còn báo thì không" {
    const a = std.testing.allocator;
    var b = try openTestBus(a, "/tmp/duck_bus_hb");
    defer b.deinit();
    const Beat = struct {
        fn run(bus: *Bus, name: []const u8, stop: *std.atomic.Value(bool)) void {
            while (!stop.load(.acquire)) {
                bus.report(name, 0, "0-0", wallMs()) catch return;
                _ = c.usleep(5 * 1000);
            }
        }
    };
    var stop_live = std.atomic.Value(bool).init(false);
    var stop_dead = std.atomic.Value(bool).init(false);
    const live = try std.Thread.spawn(.{}, Beat.run, .{ &b, "live", &stop_live });
    const dead = try std.Thread.spawn(.{}, Beat.run, .{ &b, "dead", &stop_dead });
    _ = c.usleep(50 * 1000);
    stop_dead.store(true, .release);
    dead.join();
    _ = c.usleep(500 * 1000);
    const nodes = try b.readNodes(a);
    defer {
        Bus.freeNodes(a, nodes);
        a.free(nodes);
    }
    var out: [4]usize = undefined;
    const n = ack.expired(nodes, wallMs(), 300, &out);
    stop_live.store(true, .release);
    live.join();
    try std.testing.expectEqual(@as(usize, 1), n);
    try std.testing.expectEqualStrings("dead", nodes[out[0]].name);
}
