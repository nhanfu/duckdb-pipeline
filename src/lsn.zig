//! LSN của Postgres: dạng text "X/Y" (hex) <-> số nguyên 64 bit để so sánh.
const std = @import("std");

pub const Lsn = u64;

pub const ParseError = error{InvalidLsn};

pub fn parse(s: []const u8) ParseError!Lsn {
    const slash = std.mem.indexOfScalar(u8, s, '/') orelse return error.InvalidLsn;
    const hi = std.fmt.parseInt(u32, s[0..slash], 16) catch return error.InvalidLsn;
    const lo = std.fmt.parseInt(u32, s[slash + 1 ..], 16) catch return error.InvalidLsn;
    return (@as(u64, hi) << 32) | lo;
}

pub fn format(buf: []u8, v: Lsn) []u8 {
    return std.fmt.bufPrint(buf, "{X}/{X}", .{ @as(u32, @truncate(v >> 32)), @as(u32, @truncate(v)) }) catch unreachable;
}

/// Dispatcher bỏ qua event đã có trên node: event áp dụng khi LSN lớn hơn `_sync_offset`.
pub fn needsApply(event_lsn: Lsn, node_offset: Lsn) bool {
    return event_lsn > node_offset;
}

test "parse và format hai chiều" {
    const v = try parse("16/B374D848");
    try std.testing.expectEqual(@as(u64, 0x16B374D848), v);
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("16/B374D848", format(&buf, v));
    try std.testing.expectEqual(@as(u64, 0), try parse("0/0"));
}

test "parse lỗi" {
    try std.testing.expectError(error.InvalidLsn, parse("abc"));
    try std.testing.expectError(error.InvalidLsn, parse("1/zz"));
}

test "needsApply" {
    try std.testing.expect(needsApply(10, 9));
    try std.testing.expect(!needsApply(9, 9));
}
