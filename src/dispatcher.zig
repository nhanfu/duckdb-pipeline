//! Dispatcher: đọc stream theo vị trí riêng của từng node, sinh câu lệnh, áp theo lô trong một
//! transaction cùng `_sync_offset` (ADR 0002 mục 4). Vị trí chỉ tiến sau khi node commit.
const std = @import("std");
const event = @import("event.zig");
const txbatch = @import("txbatch.zig");
const sqlgen = @import("sqlgen.zig");
const node_mod = @import("node.zig");
const redis_mod = @import("redis.zig");
const Allocator = std.mem.Allocator;

pub const max_id = 48;

/// Worker cho một node. `Bus` và `Sink` là kiểu cấu trúc (duck typing):
///   Bus:  readAfter(id, count) ![]event.Entry, loadRel(oid) ?[]const u8,
///         report(node, lsn, pos, now_ms) !void
///   Sink: readOffset() !node.Offset, applyBatch(stmts, lsn, id) !void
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
        // vị trí đã commit trên node
        commit_buf: [max_id]u8 = undefined,
        commit_len: usize = 0,
        // vị trí đã đọc (có thể đi trước commit khi transaction dở dang)
        read_buf: [max_id]u8 = undefined,
        read_len: usize = 0,
        lsn: u64 = 0,
        last_report_ms: i64 = 0,
        heartbeat_ms: i64 = 1000,
        last_safe_write_ms: i64 = 0,
        safe_write_every_ms: i64 = 100,

        fn loadRel(ctx: ?*anyopaque, oid: u32) ?[]const u8 {
            const bus: *Bus = @ptrCast(@alignCast(ctx.?));
            return bus.loadRel(oid);
        }

        /// `catalog`: tiền tố catalog của câu lệnh sinh ra (rỗng với node từ xa).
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

        /// Đọc lại trạng thái từ node (lần đầu, hoặc sau lỗi).
        pub fn resync(self: *Self) !void {
            const off = try self.sink.readOffset();
            self.lsn = off.lsn;
            const id = if (off.streamId().len == 0) "0-0" else off.streamId();
            setId(&self.commit_buf, &self.commit_len, id);
            setId(&self.read_buf, &self.read_len, id);
            // bỏ transaction dở dang
            self.asm_.in_tx = false;
            self.started = true;
        }

        /// Xử lý một lô. Trả về số entry đã đọc. Lỗi áp dụng giữ nguyên vị trí commit.
        pub fn step(self: *Self, now_ms: i64) !usize {
            if (!self.started) try self.resync();
            // Đọc điểm an toàn TRƯỚC khi đọc stream: nếu stream đã cạn thì mọi commit <= điểm đó đã được áp.
            const safe = self.bus.safeLsn();
            const entries = try self.bus.readAfter(self.read_buf[0..self.read_len], self.batch_size);
            if (entries.len == 0) {
                if (safe > self.lsn and !self.asm_.in_tx and now_ms - self.last_safe_write_ms >= self.safe_write_every_ms) {
                    // WAL không thuộc publication (hoặc idle) vẫn cần được tính để read-after-write không chờ vô ích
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
            var arena = std.heap.ArenaAllocator.init(self.gpa);
            defer arena.deinit();
            const aa = arena.allocator();
            var stmts: std.ArrayList([]const u8) = .empty;
            var new_lsn = self.lsn;
            var last_commit: ?[]const u8 = null;
            for (entries) |e| {
                const maybe = self.asm_.feed(e.msg) catch |err| {
                    self.discard();
                    return err;
                };
                if (maybe) |tx| {
                    // đã áp rồi (replay sau khi relay đọc lại slot): bỏ qua
                    if (tx.end_lsn > new_lsn) {
                        for (tx.stmts) |s| try stmts.append(aa, try aa.dupe(u8, s));
                        new_lsn = tx.end_lsn;
                    }
                    last_commit = e.id;
                }
            }
            const last_read = entries[entries.len - 1].id;
            if (last_commit) |id| {
                self.sink.applyBatch(stmts.items, new_lsn, id) catch |err| {
                    self.discard();
                    return err;
                };
                setId(&self.commit_buf, &self.commit_len, id);
                self.lsn = new_lsn;
            }
            setId(&self.read_buf, &self.read_len, last_read);
            try self.bus.report(self.name, self.lsn, self.commitId(), now_ms);
            self.last_report_ms = now_ms;
            return entries.len;
        }

        /// Quay về vị trí commit, bỏ trạng thái dở dang: lần step sau đọc lại từ đó.
        fn discard(self: *Self) void {
            self.read_len = self.commit_len;
            @memcpy(self.read_buf[0..self.commit_len], self.commit_buf[0..self.commit_len]);
            self.asm_.in_tx = false;
        }
    };
}

// ---------------- Bus Redis thật ----------------
pub const RedisBus = struct {
    main: redis_mod.Redis,
    aux: redis_mod.Redis,
    gpa: Allocator,
    entries: []event.Entry = &.{},

    pub fn init(gpa: Allocator, host: [:0]const u8, port: u16, timeout_ms: u32, db: u8) !RedisBus {
        var m = try redis_mod.Redis.connectDb(gpa, host, port, timeout_ms, db);
        errdefer m.close();
        const x = try redis_mod.Redis.connectDb(gpa, host, port, timeout_ms, db);
        return .{ .main = m, .aux = x, .gpa = gpa };
    }

    pub fn deinit(self: *RedisBus) void {
        if (self.entries.len > 0) self.gpa.free(self.entries);
        self.main.close();
        self.aux.close();
    }

    pub fn readAfter(self: *RedisBus, id: []const u8, count: usize) ![]event.Entry {
        if (self.entries.len > 0) self.gpa.free(self.entries);
        self.entries = &.{};
        var buf: [16]u8 = undefined;
        const cnt = std.fmt.bufPrint(&buf, "{d}", .{count}) catch unreachable;
        const reply = try self.main.command(&.{ "XREAD", "COUNT", cnt, "STREAMS", event.stream_key, id });
        self.entries = try event.parseXread(self.gpa, reply);
        return self.entries;
    }

    pub fn loadRel(self: *RedisBus, oid: u32) ?[]const u8 {
        var buf: [16]u8 = undefined;
        const k = std.fmt.bufPrint(&buf, "{d}", .{oid}) catch return null;
        const reply = self.aux.command(&.{ "HGET", event.rel_hash, k }) catch return null;
        return switch (reply) {
            .bulk => |b| b,
            else => null,
        };
    }

    pub fn safeLsn(self: *RedisBus) u64 {
        const r = self.aux.command(&.{ "GET", event.safe_key }) catch return 0;
        return switch (r) {
            .bulk => |b| if (b) |v| std.fmt.parseInt(u64, v, 10) catch 0 else 0,
            else => 0,
        };
    }

    pub fn isRemoved(self: *RedisBus, name: []const u8) bool {
        const r = self.aux.command(&.{ "SISMEMBER", event.removed_set, name }) catch return false;
        return r == .int and r.int == 1;
    }

    pub fn clearRemoved(self: *RedisBus, name: []const u8) !void {
        _ = try self.aux.command(&.{ "SREM", event.removed_set, name });
    }

    pub fn report(self: *RedisBus, node: []const u8, lsn: u64, pos: []const u8, now_ms: i64) !void {
        var l: [24]u8 = undefined;
        var t: [24]u8 = undefined;
        const ls = std.fmt.bufPrint(&l, "{d}", .{lsn}) catch unreachable;
        const ts = std.fmt.bufPrint(&t, "{d}", .{now_ms}) catch unreachable;
        try self.aux.queue(&.{ "HSET", event.applied_hash, node, ls });
        try self.aux.queue(&.{ "HSET", event.seen_hash, node, ts });
        try self.aux.queue(&.{ "HSET", event.pos_hash, node, pos });
        _ = try self.aux.exec();
    }
};

// ---------------- tests ----------------
const tu = @import("testutil.zig");
const user_cols = [_]tu.Col{ .{ .name = "id", .oid = 23, .key = true }, .{ .name = "name", .oid = 25, .key = false } };

const FakeBus = struct {
    gpa: Allocator,
    msgs: std.ArrayList([]u8) = .empty, // entry i có id "{i+1}-0"
    lsns: std.ArrayList(u64) = .empty,
    out: std.ArrayList(event.Entry) = .empty,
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
    pub fn readAfter(self: *FakeBus, id: []const u8, count: usize) ![]event.Entry {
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
    pub fn applyBatch(self: *MemSink, stmts: []const []const u8, lsn: u64, id: []const u8) !void {
        return self.n.applyBatch(stmts, lsn, id);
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
    var n = try node_mod.Node.open(.{ .name = "t", .uri = ":memory:", .token = null }, null);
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
    // hết dữ liệu: chỉ heartbeat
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
    // node sửa tay để thấy replay không ghi đè
    try sink.n.exec("UPDATE node.public.users SET name = 'moi' WHERE id = 1");
    try pushTx(a, &bus, 100, true, "1", "goc"); // cùng LSN: trùng lặp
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
    try pushTx(a, &bus, 200, false, "2", "b"); // không có Relation trong stream
    var w2 = TestWorker.init(a, "n1", &bus, &sink, "node"); // "restart": assembler mới, không có cache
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
    w.batch_size = 3; // cắt giữa transaction (B, R, I | C)
    _ = try w.step(1);
    try std.testing.expectEqual(@as(u64, 0), try sink.count()); // chưa commit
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
    try sink.n.exec("DROP TABLE node.public.users"); // làm node hỏng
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
    // WAL không thuộc publication: relay công bố điểm an toàn 500, stream đã cạn
    bus.safe = 500;
    _ = try w.step(2000);
    try std.testing.expectEqual(@as(u64, 500), w.lsn);
    try std.testing.expectEqual(@as(u64, 500), (try sink.n.readOffset()).lsn);
    try std.testing.expectEqual(@as(u64, 500), bus.reported_lsn);
    // relay đọc lại slot và ghi trùng một transaction cũ: bị bỏ qua vì LSN <= 500
    try sink.n.exec("UPDATE node.public.users SET name = 'sua_tay' WHERE id = 1");
    try pushTx(a, &bus, 300, true, "1", "a_cu");
    _ = try w.step(3000);
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("sua_tay", try sink.nameOf("1", &buf));
    // chưa cạn stream (còn entry) thì không nhảy
    bus.safe = 900;
    try pushTx(a, &bus, 400, true, "2", "b");
    _ = try w.step(4000);
    try std.testing.expect(w.lsn < 900);
}

test "RedisBus: stream thật, relation qua hash, report" {
    const a = std.testing.allocator;
    var bus = RedisBus.init(a, "127.0.0.1", 6379, 2000, 15) catch return error.SkipZigTest;
    defer bus.deinit();
    var r = try redis_mod.Redis.connectDb(a, "127.0.0.1", 6379, 2000, 15);
    defer r.close();
    _ = try r.command(&.{ "DEL", event.stream_key, event.rel_hash, event.applied_hash, event.seen_hash, event.pos_hash });
    defer _ = r.command(&.{ "DEL", event.stream_key, event.rel_hash, event.applied_hash, event.seen_hash, event.pos_hash }) catch {};

    const rel = try tu.relation(a, 7, "public", "users", 'd', &user_cols);
    defer a.free(rel);
    _ = try r.command(&.{ "HSET", event.rel_hash, "7", rel });
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "redis" } }),
        try tu.commit(a, 100),
    };
    defer for (msgs) |m| a.free(m);
    for (msgs) |m| {
        var aw = std.Io.Writer.Allocating.init(a);
        defer aw.deinit();
        try event.encodeXadd(&aw.writer, 100, m);
        try r.queueRaw(aw.written());
    }
    _ = try r.exec();

    var sink = try newSink();
    defer sink.n.close();
    const W = Worker(RedisBus, MemSink);
    var w = W.init(a, "n1", &bus, &sink, "node");
    defer w.deinit();
    try std.testing.expectEqual(@as(usize, 3), try w.step(5000));
    try std.testing.expectEqual(@as(u64, 1), try sink.count());
    const ap = try r.command(&.{ "HGET", event.applied_hash, "n1" });
    try std.testing.expectEqualStrings("100", ap.bulk.?);
    const seen = try r.command(&.{ "HGET", event.seen_hash, "n1" });
    try std.testing.expectEqualStrings("5000", seen.bulk.?);
}
