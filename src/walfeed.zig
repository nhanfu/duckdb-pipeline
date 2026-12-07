const std = @import("std");
const c = @import("c");
const relay = @import("relay.zig");
const bus_mod = @import("bus.zig");
const Allocator = std.mem.Allocator;

const max_pump = 1000;

const Stored = struct { seq: u64, lsn: u64, msg: []u8 };

const Sink = struct {
    gpa: Allocator,
    items: std.ArrayList(Stored) = .empty,
    head: usize = 0,
    seq: u64 = 0,
    rels: std.AutoHashMapUnmanaged(u32, []u8) = .empty,

    fn deinit(self: *Sink) void {
        for (self.items.items[self.head..]) |s| self.gpa.free(s.msg);
        self.items.deinit(self.gpa);
        var it = self.rels.valueIterator();
        while (it.next()) |v| self.gpa.free(v.*);
        self.rels.deinit(self.gpa);
    }

    pub fn push(self: *Sink, lsn: u64, msg: []const u8) !void {
        const copy = try self.gpa.dupe(u8, msg);
        errdefer self.gpa.free(copy);
        self.seq += 1;
        try self.items.append(self.gpa, .{ .seq = self.seq, .lsn = lsn, .msg = copy });
    }

    pub fn setRel(self: *Sink, oid: u32, raw: []const u8) !void {
        const copy = try self.gpa.dupe(u8, raw);
        errdefer self.gpa.free(copy);
        const gop = try self.rels.getOrPut(self.gpa, oid);
        if (gop.found_existing) self.gpa.free(gop.value_ptr.*);
        gop.value_ptr.* = copy;
    }

    pub fn flush(self: *Sink) !void {
        _ = self;
    }

    pub fn flushIfFull(self: *Sink) !void {
        _ = self;
    }

    pub fn unflushed(self: *const Sink) usize {
        _ = self;
        return 0;
    }

    pub fn loadRel(self: *const Sink, oid: u32) ?[]const u8 {
        return self.rels.get(oid);
    }

    fn drop(self: *Sink, after: u64) void {
        while (self.head < self.items.items.len and self.items.items[self.head].seq <= after) : (self.head += 1) {
            self.gpa.free(self.items.items[self.head].msg);
        }
        if (self.head == 0) return;
        if (self.head < 1024 and self.head != self.items.items.len) return;
        const rest = self.items.items.len - self.head;
        std.mem.copyForwards(Stored, self.items.items[0..rest], self.items.items[self.head..]);
        self.items.shrinkRetainingCapacity(rest);
        self.head = 0;
    }
};

pub fn slotName(buf: []u8, base: []const u8, node: []const u8) ![]u8 {
    const s = std.fmt.bufPrint(buf, "{s}_{s}", .{ base, node }) catch return error.BadName;
    for (s) |*ch| ch.* = if (ch.* == '-') '_' else std.ascii.toLower(ch.*);
    if (!relay.Session.validName(s)) return error.BadName;
    return s;
}

pub const Feed = struct {
    gpa: Allocator,
    slot: []u8,
    sess: relay.Session,
    sink: Sink,
    r: relay.Relay(Sink),
    epoch: [32]u8,
    applied: u64 = 0,
    reply: bool = false,
    scratch: std.heap.ArenaAllocator,
    bus: ?*bus_mod.Bus = null,

    pub fn open(gpa: Allocator, conninfo: [:0]const u8, base: []const u8, node: []const u8) !*Feed {
        var nbuf: [128]u8 = undefined;
        const slot_name = try slotName(&nbuf, base, node);
        const self = try gpa.create(Feed);
        errdefer gpa.destroy(self);
        self.gpa = gpa;
        self.slot = try gpa.dupe(u8, slot_name);
        errdefer gpa.free(self.slot);
        var rbuf: [600]u8 = undefined;
        const repl = std.fmt.bufPrint(&rbuf, "{s} replication=database\x00", .{conninfo}) catch return error.NoSpaceLeft;
        self.sess = try relay.Session.connect(repl[0 .. repl.len - 1 :0]);
        errdefer self.sess.close();
        try self.sess.ensureSlot(self.slot);
        self.sink = .{ .gpa = gpa };
        self.r = relay.Relay(Sink).init(&self.sink);
        var raw: [16]u8 = undefined;
        _ = std.os.linux.getrandom(&raw, raw.len, 0);
        self.epoch = std.fmt.bytesToHex(raw, .lower);
        self.applied = 0;
        self.reply = false;
        self.bus = null;
        self.scratch = std.heap.ArenaAllocator.init(gpa);
        return self;
    }

    pub fn start(self: *Feed, publication: []const u8) !void {
        try self.sess.start(self.slot, publication);
    }

    pub fn close(self: *Feed) void {
        self.sess.close();
        self.sink.deinit();
        self.scratch.deinit();
        self.gpa.free(self.slot);
        self.gpa.destroy(self);
    }

    fn pump(self: *Feed) !void {
        var i: usize = 0;
        while (i < max_pump) : (i += 1) {
            switch (try self.sess.next()) {
                .data => |d| {
                    if (try self.r.handle(d)) self.reply = true;
                },
                .none => break,
                .ended => return error.StreamEnded,
            }
        }
        if (self.reply) {
            self.reply = false;
            try self.sess.sendStatus(self.applied, false);
        }
    }

    fn seqOf(self: *const Feed, id: []const u8) u64 {
        const dash = std.mem.lastIndexOfScalar(u8, id, '-') orelse return 0;
        if (!std.mem.eql(u8, id[0..dash], &self.epoch)) return 0;
        return std.fmt.parseInt(u64, id[dash + 1 ..], 10) catch 0;
    }

    pub fn safeLsn(self: *Feed) u64 {
        return self.r.safePoint() orelse 0;
    }

    pub fn readAfter(self: *Feed, after_id: []const u8, count: usize) ![]bus_mod.Entry {
        try self.pump();
        self.sink.drop(self.seqOf(after_id));
        _ = self.scratch.reset(.retain_capacity);
        const a = self.scratch.allocator();
        var out: std.ArrayList(bus_mod.Entry) = .empty;
        var i = self.sink.head;
        while (i < self.sink.items.items.len and out.items.len < count) : (i += 1) {
            const st = self.sink.items.items[i];
            const id = try std.fmt.allocPrint(a, "{s}-{d}", .{ self.epoch[0..], st.seq });
            try out.append(a, .{ .id = id, .lsn = st.lsn, .msg = try a.dupe(u8, st.msg) });
        }
        return out.items;
    }

    pub fn loadRel(self: *Feed, oid: u32) ?[]const u8 {
        return self.sink.loadRel(oid);
    }

    pub fn report(self: *Feed, name: []const u8, lsn: u64, pos_id: []const u8, now_ms: i64) !void {
        self.applied = lsn;
        try self.sess.sendStatus(lsn, false);
        if (self.bus) |b| try b.report(name, lsn, pos_id, now_ms);
    }
};

test "slotName: đổi tên node sang dạng slot hợp lệ" {
    var buf: [128]u8 = undefined;
    try std.testing.expectEqualStrings("duck_slot_node_a", try slotName(&buf, "duck_slot", "node-a"));
    try std.testing.expectError(error.BadName, slotName(&buf, "duck_slot", "Node.A"));
    var small: [8]u8 = undefined;
    try std.testing.expectError(error.BadName, slotName(&small, "duck_slot", "n1"));
}

test "Sink: giữ thứ tự, nạp lại relation theo oid" {
    const a = std.testing.allocator;
    var s = Sink{ .gpa = a };
    defer s.deinit();
    try s.push(10, "Bxx");
    try s.push(20, "Cyy");
    try s.setRel(7, "R1");
    try s.setRel(7, "R2");
    try std.testing.expectEqualStrings("R2", s.loadRel(7).?);
    try std.testing.expect(s.loadRel(8) == null);
    try std.testing.expectEqual(@as(usize, 0), s.unflushed());
    s.drop(1);
    try std.testing.expectEqual(@as(usize, 1), s.head);
    s.drop(2);
    try std.testing.expectEqual(@as(usize, 0), s.head);
    try std.testing.expectEqual(@as(usize, 0), s.items.items.len);
}

test "Feed: slot riêng theo node, đọc thay đổi thật, xác nhận LSN" {
    const a = std.testing.allocator;
    var sql = relay.Session.connect("dbname=duck_test") catch return error.SkipZigTest;
    defer sql.close();
    try sql.exec("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'duck_feed_unit_n1'");
    try sql.exec("DROP PUBLICATION IF EXISTS duck_feed_pub");
    try sql.exec("DROP TABLE IF EXISTS feed_t");
    try sql.exec("CREATE TABLE feed_t(id int primary key, v text)");
    try sql.exec("CREATE PUBLICATION duck_feed_pub FOR TABLE feed_t");
    defer {
        sql.exec("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'duck_feed_unit_n1'") catch {};
        sql.exec("DROP PUBLICATION IF EXISTS duck_feed_pub") catch {};
        sql.exec("DROP TABLE IF EXISTS feed_t") catch {};
    }
    var feed = try Feed.open(a, "dbname=duck_test", "duck_feed_unit", "n1");
    defer feed.close();
    try std.testing.expectEqualStrings("duck_feed_unit_n1", feed.slot);
    try sql.exec("INSERT INTO feed_t VALUES (1,'một'),(2,'hai')");
    try sql.exec("UPDATE feed_t SET v='sửa' WHERE id=1");
    try sql.exec("DELETE FROM feed_t WHERE id=2");
    try feed.start("duck_feed_pub");

    var cursor_buf: [96]u8 = undefined;
    var cursor: []const u8 = "0-0";
    var commits: usize = 0;
    var inserts: usize = 0;
    var updates: usize = 0;
    var deletes: usize = 0;
    var spins: usize = 0;
    while (commits < 3) : (spins += 1) {
        if (spins > 400) return error.Timeout;
        const ents = try feed.readAfter(cursor, 500);
        for (ents) |e| switch (e.msg[0]) {
            'C' => commits += 1,
            'I' => inserts += 1,
            'U' => updates += 1,
            'D' => deletes += 1,
            else => {},
        };
        if (ents.len > 0) {
            const id = ents[ents.len - 1].id;
            @memcpy(cursor_buf[0..id.len], id);
            cursor = cursor_buf[0..id.len];
        } else _ = c.usleep(20 * 1000);
    }
    try std.testing.expectEqual(@as(usize, 2), inserts);
    try std.testing.expectEqual(@as(usize, 1), updates);
    try std.testing.expectEqual(@as(usize, 1), deletes);
    try std.testing.expectEqual(@as(usize, 0), (try feed.readAfter(cursor, 500)).len);
    try std.testing.expect(feed.safeLsn() > 0);
    try feed.report("n1", feed.safeLsn(), "0-0", 0);
}
