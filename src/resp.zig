//! RESP2 tối thiểu: mã hóa lệnh (dùng cho XADD/XREAD) và phân tích phản hồi.
//! Dùng để thử nghiệm; bản chạy thật có thể thay bằng hiredis qua C ABI.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub fn encodeCommand(w: anytype, args: []const []const u8) !void {
    try w.print("*{d}\r\n", .{args.len});
    for (args) |arg| {
        try w.print("${d}\r\n", .{arg.len});
        try w.writeAll(arg);
        try w.writeAll("\r\n");
    }
}

pub const Reply = union(enum) {
    simple: []const u8,
    err: []const u8,
    int: i64,
    bulk: ?[]const u8,
    array: ?[]Reply,

    pub fn deinit(self: Reply, a: Allocator) void {
        if (self == .array) if (self.array) |items| {
            for (items) |it| it.deinit(a);
            a.free(items);
        };
    }
};

pub const ParseError = error{ Incomplete, Invalid } || Allocator.Error;

pub const Parsed = struct { reply: Reply, consumed: usize };

/// Trả về `error.Incomplete` khi buffer chưa đủ, người gọi đọc thêm rồi thử lại.
pub fn parse(a: Allocator, buf: []const u8) ParseError!Parsed {
    if (buf.len == 0) return error.Incomplete;
    const eol = std.mem.indexOf(u8, buf, "\r\n") orelse return error.Incomplete;
    const line = buf[1..eol];
    const after = eol + 2;
    switch (buf[0]) {
        '+' => return .{ .reply = .{ .simple = line }, .consumed = after },
        '-' => return .{ .reply = .{ .err = line }, .consumed = after },
        ':' => return .{ .reply = .{ .int = std.fmt.parseInt(i64, line, 10) catch return error.Invalid }, .consumed = after },
        '$' => {
            const n = std.fmt.parseInt(i64, line, 10) catch return error.Invalid;
            if (n < 0) return .{ .reply = .{ .bulk = null }, .consumed = after };
            const len: usize = @intCast(n);
            if (buf.len < after + len + 2) return error.Incomplete;
            return .{ .reply = .{ .bulk = buf[after..][0..len] }, .consumed = after + len + 2 };
        },
        '*' => {
            const n = std.fmt.parseInt(i64, line, 10) catch return error.Invalid;
            if (n < 0) return .{ .reply = .{ .array = null }, .consumed = after };
            const count: usize = @intCast(n);
            const items = try a.alloc(Reply, count);
            var done: usize = 0;
            errdefer {
                for (items[0..done]) |it| it.deinit(a);
                a.free(items);
            }
            var pos = after;
            while (done < count) : (done += 1) {
                const p = try parse(a, buf[pos..]);
                items[done] = p.reply;
                pos += p.consumed;
            }
            return .{ .reply = .{ .array = items }, .consumed = pos };
        },
        else => return error.Invalid,
    }
}

test "encode XADD" {
    var aw = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer aw.deinit();
    try encodeCommand(&aw.writer, &.{ "XADD", "events", "*", "lsn", "16/B" });
    try std.testing.expectEqualStrings("*5\r\n$4\r\nXADD\r\n$6\r\nevents\r\n$1\r\n*\r\n$3\r\nlsn\r\n$4\r\n16/B\r\n", aw.written());
}

test "parse mảng lồng và incomplete" {
    const a = std.testing.allocator;
    const ok = "*2\r\n$3\r\n1-0\r\n*2\r\n$3\r\nlsn\r\n:5\r\n";
    const p = try parse(a, ok);
    defer p.reply.deinit(a);
    try std.testing.expectEqual(ok.len, p.consumed);
    try std.testing.expectEqualStrings("1-0", p.reply.array.?[0].bulk.?);
    try std.testing.expectEqual(@as(i64, 5), p.reply.array.?[1].array.?[1].int);
    try std.testing.expectError(error.Incomplete, parse(a, ok[0 .. ok.len - 3]));
}

test "parse lỗi và null bulk" {
    const a = std.testing.allocator;
    const e = try parse(a, "-ERR boom\r\n");
    try std.testing.expectEqualStrings("ERR boom", e.reply.err);
    const n = try parse(a, "$-1\r\n");
    try std.testing.expect(n.reply.bulk == null);
}
