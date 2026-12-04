//! Client Redis blocking tối thiểu qua socket libc, hỗ trợ pipeline.
//! Reply hợp lệ đến lần gọi `exec`/`command` kế tiếp.
const std = @import("std");
const c = @import("c");
pub const resp = @import("resp.zig");
const Allocator = std.mem.Allocator;

pub const Error = error{ ConnectFailed, Timeout, Closed, IoError, RedisError } || resp.ParseError;

pub const Redis = struct {
    gpa: Allocator,
    fd: c_int,
    wbuf: std.ArrayList(u8) = .empty,
    rbuf: std.ArrayList(u8) = .empty,
    arena: std.heap.ArenaAllocator,
    queued: usize = 0,
    /// Nội dung lỗi Redis gần nhất (nếu `error.RedisError`).
    last_error: [160]u8 = undefined,
    last_error_len: usize = 0,
    pending_consume: usize = 0,

    /// Kết nối và chọn database logic `db` (0 = mặc định, không gửi SELECT).
    pub fn connectDb(gpa: Allocator, host: [:0]const u8, port: u16, timeout_ms: u32, db: u8) Error!Redis {
        var r = try connect(gpa, host, port, timeout_ms);
        errdefer r.close();
        if (db != 0) {
            var b: [8]u8 = undefined;
            _ = try r.command(&.{ "SELECT", std.fmt.bufPrint(&b, "{d}", .{db}) catch unreachable });
        }
        return r;
    }

    pub fn connect(gpa: Allocator, host: [:0]const u8, port: u16, timeout_ms: u32) Error!Redis {
        var hints = std.mem.zeroes(c.struct_addrinfo);
        hints.ai_family = c.AF_UNSPEC;
        hints.ai_socktype = c.SOCK_STREAM;
        var res: ?*c.struct_addrinfo = null;
        var portbuf: [8]u8 = @splat(0);
        _ = std.fmt.bufPrint(portbuf[0..7], "{d}", .{port}) catch unreachable;
        if (c.getaddrinfo(host.ptr, @ptrCast(&portbuf), &hints, &res) != 0) return error.ConnectFailed;
        defer c.freeaddrinfo(res);
        var p = res;
        while (p) |ai| : (p = ai.ai_next) {
            const fd = c.socket(ai.ai_family, ai.ai_socktype, ai.ai_protocol);
            if (fd < 0) continue;
            var tv = c.struct_timeval{ .tv_sec = @intCast(timeout_ms / 1000), .tv_usec = @intCast((timeout_ms % 1000) * 1000) };
            _ = c.setsockopt(fd, c.SOL_SOCKET, c.SO_RCVTIMEO, &tv, @sizeOf(c.struct_timeval));
            _ = c.setsockopt(fd, c.SOL_SOCKET, c.SO_SNDTIMEO, &tv, @sizeOf(c.struct_timeval));
            var one: c_int = 1;
            _ = c.setsockopt(fd, c.IPPROTO_TCP, c.TCP_NODELAY, &one, @sizeOf(c_int));
            if (c.connect(fd, ai.ai_addr, ai.ai_addrlen) == 0) {
                return .{ .gpa = gpa, .fd = fd, .arena = std.heap.ArenaAllocator.init(gpa) };
            }
            _ = c.close(fd);
        }
        return error.ConnectFailed;
    }

    pub fn close(self: *Redis) void {
        if (self.fd >= 0) _ = c.close(self.fd);
        self.fd = -1;
        self.wbuf.deinit(self.gpa);
        self.rbuf.deinit(self.gpa);
        self.arena.deinit();
    }

    /// Xếp lệnh vào hàng đợi pipeline.
    pub fn queue(self: *Redis, args: []const []const u8) Error!void {
        var aw = std.Io.Writer.Allocating.fromArrayList(self.gpa, &self.wbuf);
        defer self.wbuf = aw.toArrayList();
        resp.encodeCommand(&aw.writer, args) catch return error.OutOfMemory;
        self.queued += 1;
    }

    /// Xếp sẵn dữ liệu đã mã hóa (ví dụ từ `event.encodeXadd`).
    pub fn queueRaw(self: *Redis, bytes: []const u8) Error!void {
        try self.wbuf.appendSlice(self.gpa, bytes);
        self.queued += 1;
    }

    fn sendAll(self: *Redis) Error!void {
        var off: usize = 0;
        while (off < self.wbuf.items.len) {
            const n = c.send(self.fd, self.wbuf.items.ptr + off, self.wbuf.items.len - off, c.MSG_NOSIGNAL);
            if (n < 0) {
                const e = std.c._errno().*;
                if (e == @intFromEnum(std.c.E.INTR)) continue;
                if (e == @intFromEnum(std.c.E.AGAIN)) return error.Timeout;
                return error.IoError;
            }
            off += @intCast(n);
        }
        self.wbuf.clearRetainingCapacity();
    }

    fn fill(self: *Redis) Error!void {
        try self.rbuf.ensureUnusedCapacity(self.gpa, 4096);
        const spare = self.rbuf.unusedCapacitySlice();
        const n = c.recv(self.fd, spare.ptr, spare.len, 0);
        if (n < 0) {
            const e = std.c._errno().*;
            if (e == @intFromEnum(std.c.E.INTR)) return self.fill();
            if (e == @intFromEnum(std.c.E.AGAIN)) return error.Timeout;
            return error.IoError;
        }
        if (n == 0) return error.Closed;
        self.rbuf.items.len += @intCast(n);
    }

    /// Gửi mọi lệnh đã xếp, đọc đủ phản hồi. Trả về phản hồi của lệnh cuối.
    /// Nếu lệnh nào trả lỗi Redis thì `error.RedisError` (vẫn đọc hết các phản hồi còn lại).
    pub fn exec(self: *Redis) Error!resp.Reply {
        try self.dropConsumed();
        _ = self.arena.reset(.retain_capacity);
        const n = self.queued;
        self.queued = 0;
        try self.sendAll();
        var last: resp.Reply = .{ .simple = "" };
        var failed = false;
        var read_total: usize = 0;
        var i: usize = 0;
        while (i < n) : (i += 1) {
            while (true) {
                const parsed = resp.parse(self.arena.allocator(), self.rbuf.items[read_total..]) catch |e| switch (e) {
                    error.Incomplete => {
                        try self.fill();
                        continue;
                    },
                    else => return e,
                };
                read_total += parsed.consumed;
                last = parsed.reply;
                if (parsed.reply == .err) {
                    failed = true;
                    const m = parsed.reply.err;
                    const k = @min(m.len, self.last_error.len);
                    @memcpy(self.last_error[0..k], m[0..k]);
                    self.last_error_len = k;
                }
                break;
            }
        }
        // Bulk/simple trỏ vào rbuf: giữ nguyên dữ liệu, chỉ dời vào đầu ở lần exec kế tiếp.
        self.pending_consume = read_total;
        if (failed) return error.RedisError;
        return last;
    }

    pub fn command(self: *Redis, args: []const []const u8) Error!resp.Reply {
        try self.queue(args);
        return self.exec();
    }

    /// Bỏ phần phản hồi đã dùng của lần exec trước.
    pub fn dropConsumed(self: *Redis) Error!void {
        if (self.pending_consume > 0) {
            const rest = self.rbuf.items.len - self.pending_consume;
            std.mem.copyForwards(u8, self.rbuf.items[0..rest], self.rbuf.items[self.pending_consume..]);
            self.rbuf.items.len = rest;
            self.pending_consume = 0;
        }
    }

    pub fn lastError(self: *const Redis) []const u8 {
        return self.last_error[0..self.last_error_len];
    }
};

// ---- test (cần Redis ở 127.0.0.1:6379, bỏ qua nếu không có) ----
fn testConn() !Redis {
    return Redis.connectDb(std.testing.allocator, "127.0.0.1", 6379, 2000, 15) catch return error.SkipZigTest;
}

test "ping, set/get, pipeline" {
    var r = try testConn();
    defer r.close();
    const p = try r.command(&.{"PING"});
    try std.testing.expectEqualStrings("PONG", p.simple);
    _ = try r.command(&.{ "SET", "duck:test:k", "giá trị" });
    const g = try r.command(&.{ "GET", "duck:test:k" });
    try std.testing.expectEqualStrings("giá trị", g.bulk.?);

    try r.dropConsumed();
    try r.queue(&.{ "INCR", "duck:test:n" });
    try r.queue(&.{ "INCR", "duck:test:n" });
    try r.queue(&.{ "INCR", "duck:test:n" });
    const last = try r.exec();
    try std.testing.expect(last.int >= 3);
    _ = try r.command(&.{ "DEL", "duck:test:k", "duck:test:n" });
}

test "lỗi Redis được báo, kết nối vẫn dùng được" {
    var r = try testConn();
    defer r.close();
    try std.testing.expectError(error.RedisError, r.command(&.{ "NOSUCHCMD", "x" }));
    try std.testing.expect(std.mem.indexOf(u8, r.lastError(), "unknown command") != null);
    const p = try r.command(&.{"PING"});
    try std.testing.expectEqualStrings("PONG", p.simple);
}

test "stream: XADD rồi XREAD qua event.zig" {
    const event = @import("event.zig");
    const a = std.testing.allocator;
    var r = try testConn();
    defer r.close();
    // dùng key riêng để không đụng stream thật
    _ = try r.command(&.{ "DEL", "duck:test:stream" });
    _ = try r.command(&.{ "XADD", "duck:test:stream", "*", "l", "77", "m", "\x00\x01bin" });
    const reply = try r.command(&.{ "XREAD", "COUNT", "10", "STREAMS", "duck:test:stream", "0-0" });
    const es = try event.parseXread(a, reply);
    defer a.free(es);
    try std.testing.expectEqual(@as(usize, 1), es.len);
    try std.testing.expectEqual(@as(u64, 77), es[0].lsn);
    try std.testing.expectEqualStrings("\x00\x01bin", es[0].msg);
    _ = try r.command(&.{ "DEL", "duck:test:stream" });
}
