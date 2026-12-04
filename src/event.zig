//! Định dạng entry trong stream `events` và mã hóa/giải mã lệnh Redis liên quan.
//! Mỗi entry: field `l` = LSN (thập phân), `m` = thông điệp pgoutput thô.
const std = @import("std");
const resp = @import("resp.zig");
const Allocator = std.mem.Allocator;

pub const stream_key = "events";
pub const rel_hash = "duck:rel"; // oid -> thông điệp Relation thô, để dispatcher bắt đầu giữa chừng
pub const applied_hash = "duck:applied"; // node -> LSN đã áp
pub const seen_hash = "duck:seen"; // node -> thời điểm (ms) dispatcher cập nhật lần cuối
pub const removed_set = "duck:removed"; // node bị loại khỏi nhóm
pub const pos_hash = "duck:pos"; // node -> stream id đã áp
pub const confirmed_key = "duck:confirmed"; // LSN relay đã xác nhận về Postgres
pub const safe_key = "duck:safe"; // mọi commit có LSN <= giá trị này đã nằm trong stream (điểm an toàn cho offset)
pub const scope_key = "duck:scope"; // băm phạm vi replicate mà các node đã được dựng theo

pub const Entry = struct {
    id: []const u8,
    lsn: u64,
    msg: []const u8,
};

pub fn encodeXadd(w: *std.Io.Writer, lsn: u64, msg: []const u8) !void {
    var buf: [24]u8 = undefined;
    const l = std.fmt.bufPrint(&buf, "{d}", .{lsn}) catch unreachable;
    try resp.encodeCommand(w, &.{ "XADD", stream_key, "*", "l", l, "m", msg });
}

pub fn encodeXread(w: *std.Io.Writer, after_id: []const u8, count: usize) !void {
    var buf: [16]u8 = undefined;
    const c = std.fmt.bufPrint(&buf, "{d}", .{count}) catch unreachable;
    try resp.encodeCommand(w, &.{ "XREAD", "COUNT", c, "STREAMS", stream_key, after_id });
}

pub const ParseError = error{BadShape} || Allocator.Error;

fn asArray(r: resp.Reply) ParseError![]resp.Reply {
    return switch (r) {
        .array => |a| a orelse error.BadShape,
        else => error.BadShape,
    };
}
fn asBulk(r: resp.Reply) ParseError![]const u8 {
    return switch (r) {
        .bulk => |b| b orelse error.BadShape,
        else => error.BadShape,
    };
}

/// Phân tích phản hồi XREAD. Entry trỏ vào bộ nhớ của `reply`, nên `reply` phải sống lâu hơn kết quả.
pub fn parseXread(a: Allocator, reply: resp.Reply) ParseError![]Entry {
    if (reply == .array and reply.array == null) return a.alloc(Entry, 0);
    const streams = try asArray(reply);
    if (streams.len == 0) return a.alloc(Entry, 0);
    const first = try asArray(streams[0]);
    if (first.len != 2) return error.BadShape;
    const entries = try asArray(first[1]);
    const out = try a.alloc(Entry, entries.len);
    errdefer a.free(out);
    for (entries, 0..) |e, i| {
        const pair = try asArray(e);
        if (pair.len != 2) return error.BadShape;
        const fields = try asArray(pair[1]);
        var lsn: ?u64 = null;
        var msg: ?[]const u8 = null;
        var j: usize = 0;
        while (j + 1 < fields.len) : (j += 2) {
            const k = try asBulk(fields[j]);
            const v = try asBulk(fields[j + 1]);
            if (std.mem.eql(u8, k, "l")) lsn = std.fmt.parseInt(u64, v, 10) catch return error.BadShape;
            if (std.mem.eql(u8, k, "m")) msg = v;
        }
        out[i] = .{ .id = try asBulk(pair[0]), .lsn = lsn orelse return error.BadShape, .msg = msg orelse return error.BadShape };
    }
    return out;
}

test "encode XADD/XREAD" {
    var aw = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer aw.deinit();
    try encodeXadd(&aw.writer, 42, "abc");
    try std.testing.expectEqualStrings("*7\r\n$4\r\nXADD\r\n$6\r\nevents\r\n$1\r\n*\r\n$1\r\nl\r\n$2\r\n42\r\n$1\r\nm\r\n$3\r\nabc\r\n", aw.written());
    aw.clearRetainingCapacity();
    try encodeXread(&aw.writer, "0-0", 100);
    try std.testing.expect(std.mem.indexOf(u8, aw.written(), "COUNT") != null);
}

test "parse XREAD nhiều entry, nil, và hình dạng sai" {
    const a = std.testing.allocator;
    const raw = "*1\r\n*2\r\n$6\r\nevents\r\n*2\r\n*2\r\n$3\r\n1-0\r\n*4\r\n$1\r\nl\r\n$1\r\n7\r\n$1\r\nm\r\n$2\r\nhi\r\n*2\r\n$3\r\n2-0\r\n*4\r\n$1\r\nl\r\n$1\r\n9\r\n$1\r\nm\r\n$1\r\nz\r\n";
    const p = try resp.parse(a, raw);
    defer p.reply.deinit(a);
    const es = try parseXread(a, p.reply);
    defer a.free(es);
    try std.testing.expectEqual(@as(usize, 2), es.len);
    try std.testing.expectEqualStrings("1-0", es[0].id);
    try std.testing.expectEqual(@as(u64, 9), es[1].lsn);
    try std.testing.expectEqualStrings("hi", es[0].msg);

    const nil = try resp.parse(a, "*-1\r\n");
    const none = try parseXread(a, nil.reply);
    defer a.free(none);
    try std.testing.expectEqual(@as(usize, 0), none.len);

    const bad = try resp.parse(a, ":5\r\n");
    try std.testing.expectError(error.BadShape, parseXread(a, bad.reply));
}
