//! Relay: nhận thay đổi từ replication slot (pgoutput), đẩy vào stream `events` của Redis,
//! và chỉ xác nhận LSN về Postgres khi mọi node hoạt động đã áp xong (ADR 0002 mục 2).
const std = @import("std");
const c = @import("c");
const ack = @import("ack.zig");
const event = @import("event.zig");
const redis_mod = @import("redis.zig");
const Allocator = std.mem.Allocator;

// ---------------- giao thức streaming replication ----------------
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

/// Standby status update ('r'): written, flushed, applied, thời gian (µs từ 2000-01-01), reply.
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

// ---------------- logic relay ----------------
/// `Bus` cần: push(lsn, msg) !void, setRel(oid, raw) !void, flush() !void.
pub fn Relay(comptime Bus: type) type {
    return struct {
        const Self = @This();
        bus: *Bus,
        in_tx: bool = false,
        /// end_lsn của commit cuối cùng đã đưa vào Redis.
        last_commit: u64 = 0,
        /// LSN lớn nhất mà server báo đã gửi tới.
        wal_end: u64 = 0,
        /// LSN đã xác nhận về Postgres (đơn điệu tăng).
        confirmed: u64 = 0,
        pending: usize = 0,
        flush_every: usize = 256,

        pub fn init(bus: *Bus) Self {
            return .{ .bus = bus };
        }

        /// Xử lý một CopyData. Trả về true nếu server yêu cầu phản hồi ngay.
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
                        else => return false, // Origin, Type, Message: không cần
                    }
                    const lsn = if (tag == 'C') self.last_commit else x.wal_start;
                    try self.bus.push(lsn, x.payload);
                    self.pending += 1;
                    if (self.pending >= self.flush_every) try self.flushBus();
                    return false;
                },
            }
        }

        pub fn flushBus(self: *Self) !void {
            if (self.pending == 0) return;
            try self.bus.flush();
            self.pending = 0;
        }

        /// Điểm an toàn: mọi commit có LSN <= kết quả đã nằm trong Redis (không còn dữ liệu chờ, không giữa transaction).
        /// Node đã rút cạn stream có thể coi mình đã áp tới đó, kể cả khi phần WAL đó không thuộc publication.
        pub fn safePoint(self: *const Self) ?u64 {
            if (self.pending != 0 or self.in_tx) return null;
            return @max(self.wal_end, self.last_commit);
        }

        /// LSN được phép báo `flushed` cho Postgres. Không xác nhận khi còn dữ liệu chưa vào Redis.
        pub fn confirmable(self: *Self, nodes: []const ack.NodeState, now_ms: i64, timeout_ms: i64) u64 {
            if (self.pending == 0) {
                if (ack.confirmLsn(nodes, now_ms, timeout_ms, self.last_commit)) |cl| {
                    var v = cl;
                    // mọi commit đã được áp và không có transaction dở dang: WAL không thuộc publication cũng được bỏ
                    if (cl >= self.last_commit and !self.in_tx) v = @max(cl, self.wal_end);
                    self.confirmed = @max(self.confirmed, v);
                }
            }
            return self.confirmed;
        }
    };
}

// ---------------- bus Redis ----------------
pub const RedisRelayBus = struct {
    r: redis_mod.Redis,
    gpa: Allocator,
    trim_margin_ms: i64 = 60_000,

    pub fn init(gpa: Allocator, host: [:0]const u8, port: u16, timeout_ms: u32, db: u8) !RedisRelayBus {
        return .{ .r = try redis_mod.Redis.connectDb(gpa, host, port, timeout_ms, db), .gpa = gpa };
    }
    pub fn deinit(self: *RedisRelayBus) void {
        self.r.close();
    }

    pub fn push(self: *RedisRelayBus, lsn: u64, msg: []const u8) !void {
        var aw = std.Io.Writer.Allocating.init(self.gpa);
        defer aw.deinit();
        try event.encodeXadd(&aw.writer, lsn, msg);
        try self.r.queueRaw(aw.written());
    }

    pub fn setRel(self: *RedisRelayBus, oid: u32, raw: []const u8) !void {
        var b: [16]u8 = undefined;
        const k = std.fmt.bufPrint(&b, "{d}", .{oid}) catch unreachable;
        try self.r.queue(&.{ "HSET", event.rel_hash, k, raw });
    }

    pub fn flush(self: *RedisRelayBus) !void {
        if (self.r.queued == 0) return;
        _ = try self.r.exec();
    }

    /// Đọc trạng thái mọi node từ Redis. Giải phóng bằng `freeNodes`.
    pub fn readNodes(self: *RedisRelayBus, a: Allocator) ![]ack.NodeState {
        try self.flush();
        const applied = try self.r.command(&.{ "HGETALL", event.applied_hash });
        var list: std.ArrayList(ack.NodeState) = .empty;
        errdefer freeNodes(a, list.items);
        errdefer list.deinit(a);
        const items = switch (applied) {
            .array => |x| x orelse &[_]redis_mod.resp.Reply{},
            else => return error.RedisError,
        };
        var i: usize = 0;
        while (i + 1 < items.len) : (i += 2) {
            const name = switch (items[i]) {
                .bulk => |b| b orelse continue,
                else => continue,
            };
            const lsn = switch (items[i + 1]) {
                .bulk => |b| std.fmt.parseInt(u64, b orelse "0", 10) catch 0,
                else => 0,
            };
            try list.append(a, .{ .name = try a.dupe(u8, name), .applied = lsn, .last_seen_ms = 0 });
        }
        for (list.items) |*n| {
            const s = try self.r.command(&.{ "HGET", event.seen_hash, n.name });
            if (s == .bulk) if (s.bulk) |b| {
                n.last_seen_ms = std.fmt.parseInt(i64, b, 10) catch 0;
            };
            const rm = try self.r.command(&.{ "SISMEMBER", event.removed_set, n.name });
            n.removed = rm == .int and rm.int == 1;
        }
        return list.toOwnedSlice(a);
    }

    pub fn freeNodes(a: Allocator, nodes: []ack.NodeState) void {
        for (nodes) |n| a.free(n.name);
    }

    pub fn markRemoved(self: *RedisRelayBus, name: []const u8) !void {
        _ = try self.r.command(&.{ "SADD", event.removed_set, name });
    }

    pub fn setSafe(self: *RedisRelayBus, lsn: u64) !void {
        var b: [24]u8 = undefined;
        const s = std.fmt.bufPrint(&b, "{d}", .{lsn}) catch unreachable;
        _ = try self.r.command(&.{ "SET", event.safe_key, s });
    }

    pub fn setConfirmed(self: *RedisRelayBus, lsn: u64) !void {
        var b: [24]u8 = undefined;
        const s = std.fmt.bufPrint(&b, "{d}", .{lsn}) catch unreachable;
        _ = try self.r.command(&.{ "SET", event.confirmed_key, s });
    }

    /// Cắt stream: bỏ entry cũ hơn vị trí nhỏ nhất của node hoạt động, trừ biên an toàn thời gian.
    pub fn trim(self: *RedisRelayBus, a: Allocator, nodes: []const ack.NodeState, now_ms: i64, timeout_ms: i64) !void {
        var ids: std.ArrayList(?[]const u8) = .empty;
        defer ids.deinit(a);
        var any = false;
        for (nodes) |n| {
            if (!ack.isActive(n, now_ms, timeout_ms)) continue;
            any = true;
            const p = try self.r.command(&.{ "HGET", event.pos_hash, n.name });
            try ids.append(a, if (p == .bulk) (if (p.bulk) |b| try a.dupe(u8, b) else null) else null);
        }
        defer for (ids.items) |m| if (m) |s| a.free(s);
        if (!any) return;
        const min = ack.trimBefore(ids.items) orelse return;
        if (min.ms <= @as(u64, @intCast(self.trim_margin_ms))) return;
        var b: [48]u8 = undefined;
        const id = std.fmt.bufPrint(&b, "{d}-0", .{min.ms - @as(u64, @intCast(self.trim_margin_ms))}) catch unreachable;
        _ = try self.r.command(&.{ "XTRIM", event.stream_key, "MINID", "~", id });
    }
};

// ---------------- phiên replication qua libpq ----------------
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

    fn validName(n: []const u8) bool {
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

    /// Lấy một CopyData nếu có. Dữ liệu hợp lệ đến lần gọi `next` kế tiếp.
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

// ---------------- tests ----------------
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
        if (self.fail_flush) return error.RedisDown;
        self.flushes += 1;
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
    try std.testing.expect(r.pending == 4); // chưa flush: vòng lặp flush lúc rảnh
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

test "lỗi Redis được báo, không coi là đã đẩy" {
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
    try std.testing.expectError(error.RedisDown, r.flushBus());
    try std.testing.expect(r.pending > 0);
    // không được xác nhận khi còn dữ liệu chưa vào Redis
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
    // không bao giờ lùi
    try std.testing.expectEqual(@as(u64, 150), r.confirmable(&nodes_behind, 1000, 500));
    // đang giữa transaction thì không nhảy tới wal_end
    var r2 = Relay(FakeBus).init(&bus);
    r2.last_commit = 100;
    r2.wal_end = 150;
    r2.in_tx = true;
    try std.testing.expectEqual(@as(u64, 100), r2.confirmable(&caught_up, 1000, 500));
    // không có node hoạt động: không xác nhận
    var r3 = Relay(FakeBus).init(&bus);
    r3.last_commit = 100;
    try std.testing.expectEqual(@as(u64, 0), r3.confirmable(&.{}, 1000, 500));
}

test "RedisRelayBus: XADD pipeline, nodes, removed, trim" {
    const a = std.testing.allocator;
    var bus = RedisRelayBus.init(a, "127.0.0.1", 6379, 2000, 15) catch return error.SkipZigTest;
    defer bus.deinit();
    const keys = [_][]const u8{ event.stream_key, event.rel_hash, event.applied_hash, event.seen_hash, event.removed_set, event.pos_hash, event.confirmed_key, event.safe_key };
    for (keys) |k| _ = try bus.r.command(&.{ "DEL", k });
    defer for (keys) |k| {
        _ = bus.r.command(&.{ "DEL", k }) catch {};
    };

    try bus.push(10, "m1");
    try bus.push(20, "m2");
    try bus.setRel(7, "relraw");
    try bus.flush();
    const len = try bus.r.command(&.{ "XLEN", event.stream_key });
    try std.testing.expectEqual(@as(i64, 2), len.int);
    const rel = try bus.r.command(&.{ "HGET", event.rel_hash, "7" });
    try std.testing.expectEqualStrings("relraw", rel.bulk.?);

    _ = try bus.r.command(&.{ "HSET", event.applied_hash, "n1", "100", "n2", "50" });
    _ = try bus.r.command(&.{ "HSET", event.seen_hash, "n1", "1000", "n2", "900" });
    try bus.markRemoved("n2");
    const nodes = try bus.readNodes(a);
    defer {
        RedisRelayBus.freeNodes(a, nodes);
        a.free(nodes);
    }
    try std.testing.expectEqual(@as(usize, 2), nodes.len);
    for (nodes) |n| {
        if (std.mem.eql(u8, n.name, "n1")) {
            try std.testing.expectEqual(@as(u64, 100), n.applied);
            try std.testing.expect(!n.removed);
        } else {
            try std.testing.expect(n.removed);
        }
    }
    try bus.setSafe(777);
    const sf = try bus.r.command(&.{ "GET", event.safe_key });
    try std.testing.expectEqualStrings("777", sf.bulk.?);
    try bus.setConfirmed(100);
    const cf = try bus.r.command(&.{ "GET", event.confirmed_key });
    try std.testing.expectEqualStrings("100", cf.bulk.?);

    // trim: n1 ở vị trí 5000-0, biên 1000ms -> MINID 4000-0; entry id thật (~hiện tại) không bị xóa
    _ = try bus.r.command(&.{ "HSET", event.pos_hash, "n1", "5000-0" });
    bus.trim_margin_ms = 1000;
    try bus.trim(a, nodes, 1000, 500);
    const len2 = try bus.r.command(&.{ "XLEN", event.stream_key });
    try std.testing.expectEqual(@as(i64, 2), len2.int);
}

// ---- thử nghiệm với Postgres thật (bỏ qua nếu không kết nối được) ----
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
        // dừng khi đã thấy 3 commit
        var commits: usize = 0;
        for (bus.tags.items) |t| if (t == 'C') {
            commits += 1;
        };
        if (commits >= 3) break;
    }
    // INSERT 2 dòng trong 1 tx, UPDATE, DELETE: B R I I C | B U C | B D C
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
