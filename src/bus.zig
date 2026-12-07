const std = @import("std");
const c = @import("c");
const ack = @import("ack.zig");
const control = @import("control.zig");
const sync = @import("sync.zig");
const Allocator = std.mem.Allocator;

pub const max_id = 96;

pub const Entry = struct {
    id: []const u8,
    lsn: u64,
    msg: []const u8,
};

pub const control_sql = control.control_sql;

pub const Error = error{ ControlDown, OutOfMemory };

const NodeRec = struct {
    name: []u8,
    applied: u64 = 0,
    seen_ms: i64 = 0,
    pos: u64 = 0,
    removed: bool = false,
};

/// Trạng thái điều phối giữa relay và các thread node: registry node, cờ removed, control và đánh thức.
/// `mu` bảo vệ: nodes, gen, ctl.
pub const Bus = struct {
    gpa: Allocator,
    mu: sync.Mutex,
    cv: sync.Cond,
    gen: u64 = 0,
    nodes: std.ArrayList(NodeRec) = .empty,
    timeout_ms: i64 = 30_000,
    ctl: control.Control,

    pub fn init(gpa: Allocator) Bus {
        return .{
            .gpa = gpa,
            .mu = sync.Mutex.init(),
            .cv = sync.Cond.init(),
            .ctl = .{ .gpa = gpa },
        };
    }

    pub fn deinit(self: *Bus) void {
        for (self.nodes.items) |n| self.gpa.free(n.name);
        self.nodes.deinit(self.gpa);
        self.ctl.deinit();
        self.cv.deinit();
        self.mu.deinit();
    }

    pub fn attachControl(self: *Bus, conninfo: [:0]const u8) Error!void {
        self.mu.lock();
        defer self.mu.unlock();
        try self.ctl.attach(conninfo);
    }

    pub fn errorMessage(self: *const Bus) []const u8 {
        return self.ctl.errorMessage();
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

    /// Đánh thức mọi thread node đang chờ. Relay gọi khi có việc mới cho node.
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
        try self.ctl.setFlag(name, true);
    }

    pub fn syncControl(self: *Bus) Error!void {
        const Snap = struct { name: []u8, applied: u64, seen_ms: i64, pos: u64 };
        var snaps: std.ArrayList(Snap) = .empty;
        defer {
            for (snaps.items) |sn| self.gpa.free(sn.name);
            snaps.deinit(self.gpa);
        }
        {
            self.mu.lock();
            defer self.mu.unlock();
            for (self.nodes.items) |n| {
                const name = try self.gpa.dupe(u8, n.name);
                errdefer self.gpa.free(name);
                try snaps.append(self.gpa, .{ .name = name, .applied = n.applied, .seen_ms = n.seen_ms, .pos = n.pos });
            }
        }
        for (snaps.items) |sn| try self.ctl.writeStatus(sn.name, sn.applied, sn.seen_ms, sn.pos);
        self.mu.lock();
        defer self.mu.unlock();
        const names = try self.ctl.removedNames(self.gpa);
        defer {
            for (names) |nm| self.gpa.free(nm);
            self.gpa.free(names);
        }
        for (names) |nm| {
            if (self.findNode(nm)) |n| n.removed = true;
        }
    }

    fn seqOf(self: *const Bus, id: []const u8) u64 {
        _ = self;
        const dash = std.mem.lastIndexOfScalar(u8, id, '-') orelse return 0;
        return std.fmt.parseInt(u64, id[dash + 1 ..], 10) catch 0;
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
        try self.ctl.setFlag(name, false);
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

test "bus cờ removed" {
    const a = std.testing.allocator;
    var b = Bus.init(a);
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
}

fn wallMs() i64 {
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
    return @as(i64, ts.tv_sec) * 1000 + @divTrunc(@as(i64, ts.tv_nsec), 1_000_000);
}

test "heartbeat từ thread riêng: node ngừng báo thì hết hạn, node còn báo thì không" {
    const a = std.testing.allocator;
    var b = Bus.init(a);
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
