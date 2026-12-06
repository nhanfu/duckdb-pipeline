const std = @import("std");
const c = @import("c");
const ack = @import("ack.zig");
const Allocator = std.mem.Allocator;

pub const Copy = union(enum) {
    xlog: struct { wal_start: u64, wal_end: u64, payload: []const u8 },
    keepalive: struct { wal_end: u64, reply_requested: bool },
};

pub const ProtoError = error{ Truncated, UnknownCopyMessage };

pub fn parseCopy(buf: []const u8) ProtoError!Copy {
    if (buf.len < 1) return error.Truncated;
    switch (buf[0]) {
        'w' => {
            if (buf.len < 25) return error.Truncated;
            return .{ .xlog = .{
                .wal_start = std.mem.readInt(u64, buf[1..9], .big),
                .wal_end = std.mem.readInt(u64, buf[9..17], .big),
                .payload = buf[25..],
            } };
        },
        'k' => {
            if (buf.len < 18) return error.Truncated;
            return .{ .keepalive = .{
                .wal_end = std.mem.readInt(u64, buf[1..9], .big),
                .reply_requested = buf[17] != 0,
            } };
        },
        else => return error.UnknownCopyMessage,
    }
}

pub fn encodeStatus(out: *[34]u8, written: u64, flushed: u64, applied: u64, pg_now_us: i64, reply: bool) []u8 {
    out[0] = 'r';
    std.mem.writeInt(u64, out[1..9], written, .big);
    std.mem.writeInt(u64, out[9..17], flushed, .big);
    std.mem.writeInt(u64, out[17..25], applied, .big);
    std.mem.writeInt(i64, out[25..33], pg_now_us, .big);
    out[33] = @intFromBool(reply);
    return out[0..34];
}

const pg_epoch_offset_us: i64 = 946_684_800 * 1_000_000;

pub fn pgNowUs() i64 {
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
    return @as(i64, ts.tv_sec) * 1_000_000 + @divTrunc(@as(i64, ts.tv_nsec), 1000) - pg_epoch_offset_us;
}

pub fn nowMs() i64 {
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
    return @as(i64, ts.tv_sec) * 1000 + @divTrunc(@as(i64, ts.tv_nsec), 1_000_000);
}

fn isCtlRelation(payload: []const u8) bool {
    if (payload.len < 6) return false;
    const rest = payload[5..];
    const end = std.mem.indexOfScalar(u8, rest, 0) orelse return false;
    return std.mem.eql(u8, rest[0..end], "duck_ctl");
}

pub fn Relay(comptime Bus: type) type {
    return struct {
        const Self = @This();
        bus: *Bus,
        in_tx: bool = false,
        last_commit: u64 = 0,
        wal_end: u64 = 0,
        confirmed: u64 = 0,
        pending: usize = 0,
        ctl_oids: [max_ctl_oids]u32 = undefined,
        ctl_len: usize = 0,

        const max_ctl_oids = 16;
        const ctl_schema = "duck_ctl";

        pub fn init(bus: *Bus) Self {
            return .{ .bus = bus };
        }

        fn isCtl(self: *const Self, oid: u32) bool {
            for (self.ctl_oids[0..self.ctl_len]) |o| if (o == oid) return true;
            return false;
        }

        fn addCtl(self: *Self, oid: u32) void {
            if (self.isCtl(oid) or self.ctl_len == max_ctl_oids) return;
            self.ctl_oids[self.ctl_len] = oid;
            self.ctl_len += 1;
        }

        pub fn handle(self: *Self, buf: []const u8) !bool {
            const m = try parseCopy(buf);
            switch (m) {
                .keepalive => |k| {
                    self.wal_end = @max(self.wal_end, k.wal_end);
                    return k.reply_requested;
                },
                .xlog => |x| {
                    self.wal_end = @max(self.wal_end, x.wal_end);
                    if (x.payload.len == 0) return false;
                    const tag = x.payload[0];
                    if (x.payload.len >= 5) {
                        const oid = std.mem.readInt(u32, x.payload[1..5], .big);
                        if (tag == 'R') {
                            if (isCtlRelation(x.payload)) {
                                self.addCtl(oid);
                                return false;
                            }
                        } else if ((tag == 'I' or tag == 'U' or tag == 'D') and self.isCtl(oid)) {
                            return false;
                        }
                    }
                    switch (tag) {
                        'B' => self.in_tx = true,
                        'C' => {
                            self.in_tx = false;
                            if (x.payload.len >= 18) self.last_commit = @max(self.last_commit, std.mem.readInt(u64, x.payload[10..18], .big));
                        },
                        'R' => {
                            if (x.payload.len >= 5) try self.bus.setRel(std.mem.readInt(u32, x.payload[1..5], .big), x.payload);
                        },
                        'I', 'U', 'D', 'T' => {},
                        else => return false,
                    }
                    const lsn = if (tag == 'C') self.last_commit else x.wal_start;
                    try self.bus.push(lsn, x.payload);
                    try self.bus.flushIfFull();
                    self.pending = self.bus.unflushed();
                    return false;
                },
            }
        }

        pub fn flushBus(self: *Self) !void {
            if (self.bus.unflushed() == 0) {
                self.pending = 0;
                return;
            }
            try self.bus.flush();
            self.pending = self.bus.unflushed();
        }

        pub fn safePoint(self: *const Self) ?u64 {
            if (self.pending != 0 or self.in_tx) return null;
            return @max(self.wal_end, self.last_commit);
        }

        pub fn confirmable(self: *Self, nodes: []const ack.NodeState, now_ms: i64, timeout_ms: i64) u64 {
            if (self.pending == 0) {
                if (ack.confirmLsn(nodes, now_ms, timeout_ms, self.last_commit)) |cl| {
                    var v = cl;
                    if (cl >= self.last_commit and !self.in_tx) v = @max(cl, self.wal_end);
                    self.confirmed = @max(self.confirmed, v);
                }
            }
            return self.confirmed;
        }
    };
}

fn bufZ(buf: []u8, comptime fmt: []const u8, args: anytype) error{NoSpaceLeft}![:0]const u8 {
    const s = try std.fmt.bufPrint(buf, fmt ++ "\x00", args);
    return s[0 .. s.len - 1 :0];
}

pub const SessionError = error{ ConnectFailed, QueryFailed, StreamEnded, StreamError, BadName } || Allocator.Error;

pub const Session = struct {
    conn: ?*c.PGconn = null,
    cur: ?[*]u8 = null,

    pub fn connect(conninfo: [:0]const u8) SessionError!Session {
        const conn = c.PQconnectdb(conninfo.ptr) orelse return error.ConnectFailed;
        if (c.PQstatus(conn) != c.CONNECTION_OK) {
            c.PQfinish(conn);
            return error.ConnectFailed;
        }
        return .{ .conn = conn };
    }

    pub fn close(self: *Session) void {
        self.freeCur();
        if (self.conn) |cn| c.PQfinish(cn);
        self.conn = null;
    }

    pub fn errorMessage(self: *const Session) []const u8 {
        return std.mem.span(c.PQerrorMessage(self.conn));
    }

    fn freeCur(self: *Session) void {
        if (self.cur) |p| c.PQfreemem(p);
        self.cur = null;
    }

    pub fn exec(self: *Session, sql: [:0]const u8) SessionError!void {
        const res = c.PQexec(self.conn, sql.ptr) orelse return error.QueryFailed;
        defer c.PQclear(res);
        switch (c.PQresultStatus(res)) {
            c.PGRES_COMMAND_OK, c.PGRES_TUPLES_OK, c.PGRES_COPY_BOTH => {},
            else => return error.QueryFailed,
        }
    }

    pub fn validName(n: []const u8) bool {
        if (n.len == 0 or n.len > 63) return false;
        for (n) |ch| if (!std.ascii.isLower(ch) and !std.ascii.isDigit(ch) and ch != '_') return false;
        return true;
    }

    pub fn slotExists(self: *Session, name: []const u8) SessionError!bool {
        if (!validName(name)) return error.BadName;
        var buf: [200]u8 = undefined;
        const q = bufZ(&buf, "SELECT 1 FROM pg_replication_slots WHERE slot_name = '{s}'", .{name}) catch return error.BadName;
        const res = c.PQexec(self.conn, q.ptr) orelse return error.QueryFailed;
        defer c.PQclear(res);
        if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) return error.QueryFailed;
        return c.PQntuples(res) > 0;
    }

    pub fn ensureSlot(self: *Session, name: []const u8) SessionError!void {
        if (try self.slotExists(name)) return;
        var buf: [200]u8 = undefined;
        const q = bufZ(&buf, "CREATE_REPLICATION_SLOT \"{s}\" LOGICAL pgoutput NOEXPORT_SNAPSHOT", .{name}) catch return error.BadName;
        try self.exec(q);
    }

    pub fn dropSlot(self: *Session, name: []const u8) SessionError!void {
        if (!validName(name)) return error.BadName;
        var buf: [200]u8 = undefined;
        const q = bufZ(&buf, "SELECT pg_drop_replication_slot('{s}')", .{name}) catch return error.BadName;
        try self.exec(q);
    }

    pub fn start(self: *Session, slot: []const u8, publication: []const u8) SessionError!void {
        if (!validName(slot) or !validName(publication)) return error.BadName;
        var buf: [300]u8 = undefined;
        const q = bufZ(&buf, "START_REPLICATION SLOT \"{s}\" LOGICAL 0/0 (proto_version '1', publication_names '{s}')", .{ slot, publication }) catch return error.BadName;
        try self.exec(q);
    }

    pub fn socket(self: *const Session) c_int {
        return c.PQsocket(self.conn);
    }

    pub const Next = union(enum) { data: []const u8, none, ended };

    pub fn next(self: *Session) SessionError!Next {
        self.freeCur();
        var p: [*c]u8 = null;
        const n = c.PQgetCopyData(self.conn, &p, 1);
        if (n > 0) {
            self.cur = p;
            return .{ .data = p[0..@intCast(n)] };
        }
        if (n == 0) {
            if (c.PQconsumeInput(self.conn) == 0) return error.StreamError;
            return .none;
        }
        if (n == -1) return .ended;
        return error.StreamError;
    }

    pub fn sendStatus(self: *Session, flushed: u64, reply: bool) SessionError!void {
        var buf: [34]u8 = undefined;
        const m = encodeStatus(&buf, flushed, flushed, flushed, pgNowUs(), reply);
        if (c.PQputCopyData(self.conn, m.ptr, @intCast(m.len)) != 1) return error.StreamError;
        if (c.PQflush(self.conn) < 0) return error.StreamError;
    }
};

const tu = @import("testutil.zig");

fn xlog(a: Allocator, start: u64, payload: []const u8) ![]u8 {
    const buf = try a.alloc(u8, 25 + payload.len);
    buf[0] = 'w';
    std.mem.writeInt(u64, buf[1..9], start, .big);
    std.mem.writeInt(u64, buf[9..17], start + payload.len, .big);
    std.mem.writeInt(i64, buf[17..25], 0, .big);
    @memcpy(buf[25..], payload);
    return buf;
}

test "parseCopy xlog, keepalive, lỗi" {
    const a = std.testing.allocator;
    const x = try xlog(a, 0x100, "Bxyz");
    defer a.free(x);
    const p = try parseCopy(x);
    try std.testing.expectEqual(@as(u64, 0x100), p.xlog.wal_start);
    try std.testing.expectEqualStrings("Bxyz", p.xlog.payload);

    var k: [18]u8 = undefined;
    k[0] = 'k';
    std.mem.writeInt(u64, k[1..9], 777, .big);
    std.mem.writeInt(i64, k[9..17], 0, .big);
    k[17] = 1;
    const kp = try parseCopy(&k);
    try std.testing.expectEqual(@as(u64, 777), kp.keepalive.wal_end);
    try std.testing.expect(kp.keepalive.reply_requested);

    try std.testing.expectError(error.Truncated, parseCopy("w123"));
    try std.testing.expectError(error.UnknownCopyMessage, parseCopy("q"));
    try std.testing.expectError(error.Truncated, parseCopy(""));
}

test "encodeStatus" {
    var b: [34]u8 = undefined;
    const m = encodeStatus(&b, 1, 2, 3, 4, true);
    try std.testing.expectEqual(@as(u8, 'r'), m[0]);
    try std.testing.expectEqual(@as(u64, 2), std.mem.readInt(u64, m[9..17], .big));
    try std.testing.expectEqual(@as(u8, 1), m[33]);
}

const FakeBus = struct {
    gpa: Allocator,
    pushed: std.ArrayList(u64) = .empty,
    tags: std.ArrayList(u8) = .empty,
    rels: usize = 0,
    flushes: usize = 0,
    flushed: usize = 0,
    fail_flush: bool = false,
    fn deinit(self: *FakeBus) void {
        self.pushed.deinit(self.gpa);
        self.tags.deinit(self.gpa);
    }
    pub fn push(self: *FakeBus, lsn: u64, msg: []const u8) !void {
        try self.pushed.append(self.gpa, lsn);
        try self.tags.append(self.gpa, msg[0]);
    }
    pub fn setRel(self: *FakeBus, oid: u32, raw: []const u8) !void {
        _ = oid;
        _ = raw;
        self.rels += 1;
    }
    pub fn flush(self: *FakeBus) !void {
        if (self.fail_flush) return error.QueueDown;
        self.flushes += 1;
        self.flushed = self.pushed.items.len;
    }
    pub fn flushIfFull(self: *FakeBus) !void {
        _ = self;
    }
    pub fn unflushed(self: *const FakeBus) usize {
        return self.pushed.items.len - self.flushed;
    }
};

const user_cols = [_]tu.Col{.{ .name = "id", .oid = 23, .key = true }};

test "relay đẩy B R I C vào bus, lưu Relation, commit dùng end_lsn" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var r = Relay(FakeBus).init(&bus);
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.relation(a, 7, "public", "t", 'd', &user_cols),
        try tu.insert(a, 7, &.{.{ .text = "1" }}),
        try tu.commit(a, 120),
    };
    defer for (msgs) |m| a.free(m);
    var lsn: u64 = 50;
    for (msgs) |m| {
        const x = try xlog(a, lsn, m);
        defer a.free(x);
        _ = try r.handle(x);
        lsn += 10;
    }
    try std.testing.expectEqualStrings("BRIC", bus.tags.items);
    try std.testing.expectEqual(@as(usize, 1), bus.rels);
    try std.testing.expectEqual(@as(u64, 120), bus.pushed.items[3]);
    try std.testing.expectEqual(@as(u64, 120), r.last_commit);
    try std.testing.expect(!r.in_tx);
    try std.testing.expect(r.pending == 4);
    try r.flushBus();
    try std.testing.expectEqual(@as(usize, 0), r.pending);
    try std.testing.expectEqual(@as(usize, 1), bus.flushes);
}

test "relay bỏ qua message lạ và báo yêu cầu phản hồi từ keepalive" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var r = Relay(FakeBus).init(&bus);
    const x = try xlog(a, 1, "Ymeta");
    defer a.free(x);
    try std.testing.expect(!try r.handle(x));
    try std.testing.expectEqual(@as(usize, 0), bus.pushed.items.len);
    var k: [18]u8 = undefined;
    k[0] = 'k';
    std.mem.writeInt(u64, k[1..9], 999, .big);
    std.mem.writeInt(i64, k[9..17], 0, .big);
    k[17] = 1;
    try std.testing.expect(try r.handle(&k));
    try std.testing.expectEqual(@as(u64, 999), r.wal_end);
}

test "lỗi hàng đợi được báo, không coi là đã đẩy" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a, .fail_flush = true };
    defer bus.deinit();
    var r = Relay(FakeBus).init(&bus);
    const cm = try tu.commit(a, 40);
    defer a.free(cm);
    const bg = try tu.begin(a, 40);
    defer a.free(bg);
    const x1 = try xlog(a, 1, bg);
    defer a.free(x1);
    _ = try r.handle(x1);
    const x2 = try xlog(a, 2, cm);
    defer a.free(x2);
    _ = try r.handle(x2);
    try std.testing.expectError(error.QueueDown, r.flushBus());
    try std.testing.expect(r.pending > 0);
    const nodes = [_]ack.NodeState{.{ .name = "a", .applied = 40, .last_seen_ms = 1 }};
    try std.testing.expectEqual(@as(u64, 0), r.confirmable(&nodes, 1, 100));
}

test "safePoint chỉ có khi không còn dữ liệu chờ và không giữa transaction" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var r = Relay(FakeBus).init(&bus);
    r.wal_end = 900;
    r.last_commit = 800;
    try std.testing.expectEqual(@as(?u64, 900), r.safePoint());
    r.pending = 3;
    try std.testing.expectEqual(@as(?u64, null), r.safePoint());
    r.pending = 0;
    r.in_tx = true;
    try std.testing.expectEqual(@as(?u64, null), r.safePoint());
}

test "confirmable: chỉ xác nhận tới min applied, nhảy tới wal_end khi đã bắt kịp" {
    const a = std.testing.allocator;
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var r = Relay(FakeBus).init(&bus);
    r.last_commit = 100;
    r.wal_end = 150;
    const nodes_behind = [_]ack.NodeState{
        .{ .name = "a", .applied = 100, .last_seen_ms = 1000 },
        .{ .name = "b", .applied = 60, .last_seen_ms = 1000 },
    };
    try std.testing.expectEqual(@as(u64, 60), r.confirmable(&nodes_behind, 1000, 500));
    const caught_up = [_]ack.NodeState{
        .{ .name = "a", .applied = 100, .last_seen_ms = 1000 },
        .{ .name = "b", .applied = 100, .last_seen_ms = 1000 },
    };
    try std.testing.expectEqual(@as(u64, 150), r.confirmable(&caught_up, 1000, 500));
    try std.testing.expectEqual(@as(u64, 150), r.confirmable(&nodes_behind, 1000, 500));
    var r2 = Relay(FakeBus).init(&bus);
    r2.last_commit = 100;
    r2.wal_end = 150;
    r2.in_tx = true;
    try std.testing.expectEqual(@as(u64, 100), r2.confirmable(&caught_up, 1000, 500));
    var r3 = Relay(FakeBus).init(&bus);
    r3.last_commit = 100;
    try std.testing.expectEqual(@as(u64, 0), r3.confirmable(&.{}, 1000, 500));
}

const pg_conninfo = "dbname=duck_test replication=database";

fn pgAvailable() ?Session {
    return Session.connect(pg_conninfo) catch null;
}

test "Session: tạo slot, đọc thay đổi thật bằng Relay, xác nhận" {
    var s = pgAvailable() orelse return error.SkipZigTest;
    defer s.close();
    const a = std.testing.allocator;
    const slot = "duck_unit_slot";
    if (try s.slotExists(slot)) try s.dropSlot(slot);

    var sql = Session.connect("dbname=duck_test") catch return error.SkipZigTest;
    defer sql.close();
    try sql.exec("DROP TABLE IF EXISTS relay_t");
    try sql.exec("DROP PUBLICATION IF EXISTS duck_unit_pub");
    try sql.exec("CREATE TABLE relay_t(id int primary key, v text)");
    try sql.exec("CREATE PUBLICATION duck_unit_pub FOR TABLE relay_t");
    defer {
        sql.exec("DROP PUBLICATION IF EXISTS duck_unit_pub") catch {};
        sql.exec("DROP TABLE IF EXISTS relay_t") catch {};
    }
    try s.ensureSlot(slot);
    try sql.exec("INSERT INTO relay_t VALUES (1,'một'),(2,'hai')");
    try sql.exec("UPDATE relay_t SET v='sửa' WHERE id=1");
    try sql.exec("DELETE FROM relay_t WHERE id=2");

    try s.start(slot, "duck_unit_pub");
    var bus = FakeBus{ .gpa = a };
    defer bus.deinit();
    var r = Relay(FakeBus).init(&bus);
    var spins: usize = 0;
    while (r.last_commit == 0 or bus.tags.items.len < 14) : (spins += 1) {
        if (spins > 400) return error.Timeout;
        switch (try s.next()) {
            .data => |d| _ = try r.handle(d),
            .none => {
                var pfd = c.struct_pollfd{ .fd = s.socket(), .events = c.POLLIN, .revents = 0 };
                _ = c.poll(&pfd, 1, 50);
            },
            .ended => return error.StreamEnded,
        }
        var commits: usize = 0;
        for (bus.tags.items) |t| if (t == 'C') {
            commits += 1;
        };
        if (commits >= 3) break;
    }
    var commits: usize = 0;
    var inserts: usize = 0;
    var updates: usize = 0;
    var deletes: usize = 0;
    for (bus.tags.items) |t| switch (t) {
        'C' => commits += 1,
        'I' => inserts += 1,
        'U' => updates += 1,
        'D' => deletes += 1,
        else => {},
    };
    try std.testing.expectEqual(@as(usize, 3), commits);
    try std.testing.expectEqual(@as(usize, 2), inserts);
    try std.testing.expectEqual(@as(usize, 1), updates);
    try std.testing.expectEqual(@as(usize, 1), deletes);
    try std.testing.expectEqual(@as(usize, 1), bus.rels);
    try s.sendStatus(r.last_commit, false);
    s.close();
    var s2 = Session.connect(pg_conninfo) catch return;
    defer s2.close();
    try s2.dropSlot(slot);
}

test "isCtlRelation nhận diện quan hệ thuộc duck_ctl" {
    const ctl = "R\x00\x00\x00\x07duck_ctl\x00node_flag\x00";
    const usr = "R\x00\x00\x00\x08rw\x00big1\x00";
    try std.testing.expect(isCtlRelation(ctl));
    try std.testing.expect(!isCtlRelation(usr));
    try std.testing.expect(!isCtlRelation("R\x00\x00\x00\x07duck_ctl"));
}
