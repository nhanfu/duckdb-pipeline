const std = @import("std");
const queue = @import("queue.zig");
const bus_mod = @import("bus.zig");
const txbatch = @import("txbatch.zig");
const append_mod = @import("append.zig");
const sqlgen = @import("sqlgen.zig");
const node_mod = @import("client/node.zig");
const Allocator = std.mem.Allocator;

pub const max_id = 96;

pub fn Worker(comptime Bus: type, comptime Sink: type) type {
    return struct {
        const Self = @This();

        gpa: Allocator,
        name: []const u8,
        bus: *Bus,
        sink: *Sink,
        asm_: txbatch.Assembler,
        batch_size: usize = 500,
        started: bool = false,
        commit_buf: [max_id]u8 = undefined,
        commit_len: usize = 0,
        read_buf: [max_id]u8 = undefined,
        read_len: usize = 0,
        lsn: u64 = 0,
        chunk_open: bool = false,
        last_report_ms: i64 = 0,
        heartbeat_ms: i64 = 1000,
        last_safe_write_ms: i64 = 0,
        safe_write_every_ms: i64 = 100,
        clock: ?*const fn () i64 = null,

        fn beat(self: *Self) void {
            const now = (self.clock orelse return)();
            self.bus.report(self.name, self.lsn, self.commitId(), now) catch {};
            self.last_report_ms = now;
        }

        fn loadRel(ctx: ?*anyopaque, oid: u32) ?[]const u8 {
            const bus: *Bus = @ptrCast(@alignCast(ctx.?));
            return bus.loadRel(oid);
        }

        pub fn init(gpa: Allocator, name: []const u8, bus: *Bus, sink: *Sink, catalog: []const u8) Self {
            return .{
                .gpa = gpa,
                .name = name,
                .bus = bus,
                .sink = sink,
                .asm_ = txbatch.Assembler.init(gpa, .{ .catalog = catalog }, .{ .ctx = bus, .load = loadRel }),
            };
        }

        pub fn deinit(self: *Self) void {
            self.asm_.deinit();
        }

        fn setId(buf: *[max_id]u8, len: *usize, id: []const u8) void {
            const n = @min(id.len, max_id);
            @memcpy(buf[0..n], id[0..n]);
            len.* = n;
        }

        pub fn commitId(self: *const Self) []const u8 {
            return self.commit_buf[0..self.commit_len];
        }

        fn commitPending(self: *Self, stmts: []const []const u8, apps: []const append_mod.Append, new_lsn: u64, id: []const u8) !void {
            self.sink.applyPart(stmts, apps, !self.chunk_open, true, new_lsn, id) catch |err| {
                self.discard();
                return err;
            };
            self.chunk_open = false;
            setId(&self.commit_buf, &self.commit_len, id);
            self.lsn = new_lsn;
            self.beat();
        }

        pub fn resync(self: *Self) !void {
            const off = try self.sink.readOffset();
            self.lsn = off.lsn;
            self.chunk_open = false;
            const id = if (off.streamId().len == 0) "0-0" else off.streamId();
            setId(&self.commit_buf, &self.commit_len, id);
            setId(&self.read_buf, &self.read_len, id);
            self.asm_.in_tx = false;
            self.started = true;
        }

        const Batch = struct {
            arena: Allocator,
            stmts: std.ArrayList([]const u8) = .empty,
            apps: std.ArrayList(append_mod.Append) = .empty,
            new_lsn: u64,
            last_commit: ?[]const u8 = null,
        };

        pub fn step(self: *Self, now_ms: i64) !usize {
            if (!self.started) try self.resync();
            const safe = self.bus.safeLsn();
            const entries = try self.bus.readAfter(self.read_buf[0..self.read_len], self.batch_size);
            if (entries.len == 0) return self.idle(safe, now_ms);
            var arena = std.heap.ArenaAllocator.init(self.gpa);
            defer arena.deinit();
            var b = Batch{ .arena = arena.allocator(), .new_lsn = self.lsn };
            self.asm_.skip_before = self.lsn;
            for (entries) |e| {
                const maybe = self.asm_.feed(e.msg) catch |err| {
                    self.discard();
                    return err;
                };
                const tx = maybe orelse continue;
                if (!tx.final) {
                    try self.applyChunk(&b, tx);
                    continue;
                }
                if (tx.end_lsn > b.new_lsn) try absorbFinal(&b, tx);
                b.last_commit = e.id;
            }
            if (b.last_commit) |id| try self.commitPending(b.stmts.items, b.apps.items, b.new_lsn, id);
            setId(&self.read_buf, &self.read_len, entries[entries.len - 1].id);
            try self.bus.report(self.name, self.lsn, self.commitId(), now_ms);
            self.last_report_ms = now_ms;
            return entries.len;
        }

        fn idle(self: *Self, safe: u64, now_ms: i64) !usize {
            if (safe > self.lsn and !self.asm_.in_tx and now_ms - self.last_safe_write_ms >= self.safe_write_every_ms) {
                try self.sink.setOffset(safe, self.commitId());
                self.lsn = safe;
                self.last_safe_write_ms = now_ms;
                try self.bus.report(self.name, self.lsn, self.commitId(), now_ms);
                self.last_report_ms = now_ms;
                return 0;
            }
            if (now_ms - self.last_report_ms >= self.heartbeat_ms) {
                try self.bus.report(self.name, self.lsn, self.commitId(), now_ms);
                self.last_report_ms = now_ms;
            }
            return 0;
        }

        fn applyChunk(self: *Self, b: *Batch, tx: anytype) !void {
            if (b.last_commit) |id| {
                try self.commitPending(b.stmts.items, b.apps.items, b.new_lsn, id);
                b.last_commit = null;
            }
            b.stmts = .empty;
            b.apps = .empty;
            self.sink.applyPart(tx.stmts, tx.apps, !self.chunk_open, false, 0, "") catch |err| {
                self.discard();
                return err;
            };
            self.chunk_open = true;
            self.beat();
        }

        fn absorbFinal(b: *Batch, tx: anytype) !void {
            const base = b.stmts.items.len;
            for (tx.stmts) |s2| try b.stmts.append(b.arena, try b.arena.dupe(u8, s2));
            for (tx.apps) |ap| {
                const cells = try b.arena.alloc([]const ?[]const u8, ap.cells.len);
                for (ap.cells, cells) |row, *out| {
                    const line = try b.arena.alloc(?[]const u8, row.len);
                    for (row, line) |cell, *dst| dst.* = if (cell) |t| try b.arena.dupe(u8, t) else null;
                    out.* = line;
                }
                const kinds = try b.arena.dupe(u8, ap.kinds);
                try b.apps.append(b.arena, .{ .at = ap.at + base, .schema = ap.schema, .table = ap.table, .ncols = ap.ncols, .cells = cells, .kinds = kinds, .upsert = ap.upsert });
            }
            b.new_lsn = tx.end_lsn;
        }

        fn discard(self: *Self) void {
            self.chunk_open = false;
            self.read_len = self.commit_len;
            @memcpy(self.read_buf[0..self.commit_len], self.commit_buf[0..self.commit_len]);
            self.asm_.in_tx = false;
        }
    };
}

const tu = @import("testutil.zig");
const user_cols = [_]tu.Col{ .{ .name = "id", .oid = 23, .key = true }, .{ .name = "name", .oid = 25, .key = false } };

const FakeBus = struct {
    gpa: Allocator,
    msgs: std.ArrayList([]u8) = .empty,
    lsns: std.ArrayList(u64) = .empty,
    out: std.ArrayList(queue.Entry) = .empty,
    ids: std.ArrayList([]u8) = .empty,
    rel_raw: ?[]u8 = null,
    reported_lsn: u64 = 0,
    reports: usize = 0,
    safe: u64 = 0,
    fn push(self: *FakeBus, lsn: u64, m: []u8) !void {
        try self.msgs.append(self.gpa, m);
        try self.lsns.append(self.gpa, lsn);
    }
    fn deinit(self: *FakeBus) void {
        for (self.msgs.items) |m| self.gpa.free(m);
        for (self.ids.items) |m| self.gpa.free(m);
        self.msgs.deinit(self.gpa);
        self.lsns.deinit(self.gpa);
        self.out.deinit(self.gpa);
        self.ids.deinit(self.gpa);
        if (self.rel_raw) |r| self.gpa.free(r);
    }
    pub fn readAfter(self: *FakeBus, id: []const u8, count: usize) ![]queue.Entry {
        self.out.clearRetainingCapacity();
        for (self.ids.items) |m| self.gpa.free(m);
        self.ids.clearRetainingCapacity();
        const after = (std.fmt.parseInt(usize, id[0 .. std.mem.indexOfScalar(u8, id, '-').?], 10) catch 0);
        var i = after;
        while (i < self.msgs.items.len and self.out.items.len < count) : (i += 1) {
            const sid = try std.fmt.allocPrint(self.gpa, "{d}-0", .{i + 1});
            try self.ids.append(self.gpa, sid);
            try self.out.append(self.gpa, .{ .id = sid, .lsn = self.lsns.items[i], .msg = self.msgs.items[i] });
        }
        return self.out.items;
    }
    pub fn safeLsn(self: *FakeBus) u64 {
        return self.safe;
    }
    pub fn loadRel(self: *FakeBus, oid: u32) ?[]const u8 {
        _ = oid;
        return self.rel_raw;
    }
    pub fn report(self: *FakeBus, node: []const u8, lsn: u64, pos: []const u8, now_ms: i64) !void {
        _ = node;
        _ = pos;
        _ = now_ms;
        self.reported_lsn = lsn;
        self.reports += 1;
    }
};

const MemSink = struct {
    n: node_mod.Node,
    pub fn readOffset(self: *MemSink) !node_mod.Offset {
        return self.n.readOffset();
    }
    pub fn setOffset(self: *MemSink, lsn: u64, id: []const u8) !void {
        return self.n.setOffset(lsn, id);
    }
    pub fn applyPart(self: *MemSink, stmts: []const []const u8, apps: []const append_mod.Append, begin: bool, commit: bool, lsn: u64, id: []const u8) !void {
        return self.n.applyPart(stmts, apps, begin, commit, lsn, id);
    }

    pub fn applyBatch(self: *MemSink, stmts: []const []const u8, apps: []const append_mod.Append, lsn: u64, id: []const u8) !void {
        return self.n.applyBatch(stmts, apps, lsn, id);
    }
    fn count(self: *MemSink) !u64 {
        var r: node_mod.Node.Result = undefined;
        try self.n.run("SELECT count(*) FROM node.public.users", &r);
        defer r.deinit();
        const t = r.text(0, 0).?;
        defer r.freeText(t);
        return std.fmt.parseInt(u64, t, 10);
    }
    fn nameOf(self: *MemSink, id: []const u8, buf: []u8) ![]const u8 {
        var q: [96]u8 = undefined;
        var r: node_mod.Node.Result = undefined;
        try self.n.run(try std.fmt.bufPrint(&q, "SELECT name FROM node.public.users WHERE id = {s}", .{id}), &r);
        defer r.deinit();
        const t = r.text(0, 0) orelse return "";
        defer r.freeText(t);
        @memcpy(buf[0..t.len], t);
        return buf[0..t.len];
    }
};

fn newSink() !MemSink {
    var n = try node_mod.Node.open(.{ .name = "t", .uri = ":memory:", .token = null });
    try n.ensureOffsetTable();
    try n.exec("CREATE SCHEMA IF NOT EXISTS node.public");
    try n.exec("CREATE TABLE node.public.users(id INTEGER PRIMARY KEY, name VARCHAR)");
    return .{ .n = n };
}

fn pushTx(a: Allocator, bus: *FakeBus, lsn: u64, with_rel: bool, id: []const u8, name: []const u8) !void {
    try bus.push(lsn, try tu.begin(a, lsn));
    if (with_rel) try bus.push(lsn, try tu.relation(a, 7, "public", "users", 'd', &user_cols));
    try bus.push(lsn, try tu.insert(a, 7, &.{ .{ .text = id }, .{ .text = name } }));
    try bus.push(lsn, try tu.commit(a, lsn));
}

const TestWorker = Worker(FakeBus, MemSink);

test "áp transaction, vị trí và offset tiến cùng nhau" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var sink = try newSink();
    defer sink.n.close();
    try pushTx(a, &bus, 100, true, "1", "an");
    try pushTx(a, &bus, 200, false, "2", "binh");
    var w = TestWorker.init(a, "n1", &bus, &sink, "node");
    defer w.deinit();
    try std.testing.expectEqual(@as(usize, 7), try w.step(1000));
    try std.testing.expectEqual(@as(u64, 2), try sink.count());
    try std.testing.expectEqual(@as(u64, 200), w.lsn);
    try std.testing.expectEqual(@as(u64, 200), bus.reported_lsn);
    const off = try sink.n.readOffset();
    try std.testing.expectEqual(@as(u64, 200), off.lsn);
    try std.testing.expectEqualStrings("7-0", off.streamId());
    try std.testing.expectEqual(@as(usize, 0), try w.step(2000));
}

test "replay (relay ghi lại event cũ) bị bỏ qua theo LSN" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var sink = try newSink();
    defer sink.n.close();
    try pushTx(a, &bus, 100, true, "1", "goc");
    var w = TestWorker.init(a, "n1", &bus, &sink, "node");
    defer w.deinit();
    _ = try w.step(1);
    try sink.n.exec("UPDATE node.public.users SET name = 'moi' WHERE id = 1");
    try pushTx(a, &bus, 100, true, "1", "goc");
    try pushTx(a, &bus, 300, false, "3", "ba");
    _ = try w.step(2);
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("moi", try sink.nameOf("1", &buf));
    try std.testing.expectEqual(@as(u64, 2), try sink.count());
    try std.testing.expectEqual(@as(u64, 300), w.lsn);
}

test "khởi động lại tiếp tục từ _sync_offset, relation nạp qua loader" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var sink = try newSink();
    defer sink.n.close();
    try pushTx(a, &bus, 100, true, "1", "a");
    {
        var w = TestWorker.init(a, "n1", &bus, &sink, "node");
        defer w.deinit();
        _ = try w.step(1);
    }
    bus.rel_raw = try tu.relation(a, 7, "public", "users", 'd', &user_cols);
    try pushTx(a, &bus, 200, false, "2", "b");
    var w2 = TestWorker.init(a, "n1", &bus, &sink, "node");
    defer w2.deinit();
    _ = try w2.step(2);
    try std.testing.expectEqual(@as(u64, 2), try sink.count());
    try std.testing.expectEqual(@as(u64, 200), w2.lsn);
}

test "transaction dở dang qua nhiều lô không mất dữ liệu" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var sink = try newSink();
    defer sink.n.close();
    try pushTx(a, &bus, 100, true, "1", "a");
    var w = TestWorker.init(a, "n1", &bus, &sink, "node");
    defer w.deinit();
    w.batch_size = 3;
    _ = try w.step(1);
    try std.testing.expectEqual(@as(u64, 0), try sink.count());
    try std.testing.expectEqual(@as(u64, 0), w.lsn);
    _ = try w.step(2);
    try std.testing.expectEqual(@as(u64, 1), try sink.count());
    try std.testing.expectEqual(@as(u64, 100), w.lsn);
}

test "lỗi áp dụng: không tiến vị trí, thử lại thành công khi sửa được" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var sink = try newSink();
    defer sink.n.close();
    try pushTx(a, &bus, 100, true, "1", "a");
    try sink.n.exec("DROP TABLE node.public.users");
    var w = TestWorker.init(a, "n1", &bus, &sink, "node");
    defer w.deinit();
    try std.testing.expectError(error.QueryFailed, w.step(1));
    try std.testing.expectEqual(@as(u64, 0), w.lsn);
    try std.testing.expectEqual(@as(u64, 0), (try sink.n.readOffset()).lsn);
    try sink.n.exec("CREATE TABLE node.public.users(id INTEGER PRIMARY KEY, name VARCHAR)");
    _ = try w.step(2);
    try std.testing.expectEqual(@as(u64, 1), try sink.count());
}

test "điểm an toàn: stream cạn thì offset nhảy tới đó, replay cũ vẫn bị bỏ qua" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var sink = try newSink();
    defer sink.n.close();
    try pushTx(a, &bus, 100, true, "1", "a");
    var w = TestWorker.init(a, "n1", &bus, &sink, "node");
    defer w.deinit();
    _ = try w.step(1000);
    try std.testing.expectEqual(@as(u64, 100), w.lsn);
    bus.safe = 500;
    _ = try w.step(2000);
    try std.testing.expectEqual(@as(u64, 500), w.lsn);
    try std.testing.expectEqual(@as(u64, 500), (try sink.n.readOffset()).lsn);
    try std.testing.expectEqual(@as(u64, 500), bus.reported_lsn);
    try sink.n.exec("UPDATE node.public.users SET name = 'sua_tay' WHERE id = 1");
    try pushTx(a, &bus, 300, true, "1", "a_cu");
    _ = try w.step(3000);
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("sua_tay", try sink.nameOf("1", &buf));
    bus.safe = 900;
    try pushTx(a, &bus, 400, true, "2", "b");
    _ = try w.step(4000);
    try std.testing.expect(w.lsn < 900);
}

test "Bus file + worker: áp transaction, báo cáo vị trí, cắt hàng đợi khi node đã áp hết" {
    const a = std.testing.allocator;
    queue.removeTree(a, "/tmp/duck_dispatch_bus");
    var bus = try bus_mod.Bus.init(a, "/tmp/duck_dispatch_bus");
    defer bus.deinit();
    const rel = try tu.relation(a, 7, "public", "users", 'd', &user_cols);
    defer a.free(rel);
    try bus.setRel(7, rel);
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "bus" } }),
        try tu.commit(a, 100),
    };
    defer for (msgs) |m| a.free(m);
    for (msgs) |m| try bus.push(100, m);
    try bus.flush();

    var sink = try newSink();
    defer sink.n.close();
    const W = Worker(bus_mod.NodeBus, MemSink);
    var nb = bus_mod.NodeBus.init(&bus);
    defer nb.deinit();
    var w = W.init(a, "n1", &nb, &sink, "node");
    defer w.deinit();
    try std.testing.expectEqual(@as(usize, 3), try w.step(5000));
    try std.testing.expectEqual(@as(u64, 1), try sink.count());
    const nodes = try bus.readNodes(a);
    defer {
        bus_mod.Bus.freeNodes(a, nodes);
        a.free(nodes);
    }
    try std.testing.expectEqual(@as(u64, 100), nodes[0].applied);
    try std.testing.expectEqual(@as(i64, 5000), nodes[0].last_seen_ms);
    try bus.trim(5000);
    try std.testing.expectEqual(@as(usize, 0), bus.q.backlog());
}
