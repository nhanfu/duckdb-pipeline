//! Cấu hình node: `name=uri#token,name2=uri2#token2`.
//! uri: `node:host:port` (tiến trình duck-node từ xa) hoặc đường dẫn/`:memory:` (DuckDB cục bộ, dùng để thử).
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Node = struct {
    name: []const u8,
    uri: []const u8,
    token: ?[]const u8,
    appender: bool = false,
};

pub const ParseError = error{ BadNode, DuplicateNode, InvalidName } || Allocator.Error;

pub fn validName(n: []const u8) bool {
    if (n.len == 0 or n.len > 63) return false;
    for (n) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return false;
    return true;
}

/// Kết quả trỏ vào `text`; chỉ slice trả về cần giải phóng.
pub fn parseNodes(a: Allocator, text: []const u8) ParseError![]Node {
    var list: std.ArrayList(Node) = .empty;
    errdefer list.deinit(a);
    var it = std.mem.tokenizeScalar(u8, text, ',');
    while (it.next()) |raw| {
        const item = std.mem.trim(u8, raw, " \t\r\n");
        if (item.len == 0) continue;
        const eq = std.mem.indexOfScalar(u8, item, '=') orelse return error.BadNode;
        const name = std.mem.trim(u8, item[0..eq], " ");
        if (!validName(name)) return error.InvalidName;
        var uri = item[eq + 1 ..];
        var token: ?[]const u8 = null;
        if (std.mem.lastIndexOfScalar(u8, uri, '#')) |h| {
            token = uri[h + 1 ..];
            uri = uri[0..h];
        }
        if (uri.len == 0) return error.BadNode;
        for (list.items) |n| if (std.mem.eql(u8, n.name, name)) return error.DuplicateNode;
        try list.append(a, .{ .name = name, .uri = uri, .token = token });
    }
    return list.toOwnedSlice(a);
}

pub fn isRemote(uri: []const u8) bool {
    return std.mem.startsWith(u8, uri, "node:");
}

test "parse nhiều node, có token" {
    const a = std.testing.allocator;
    const ns = try parseNodes(a, "n1=node:host1:9494#s3cret, n2=/tmp/x.duckdb");
    defer a.free(ns);
    try std.testing.expectEqual(@as(usize, 2), ns.len);
    try std.testing.expectEqualStrings("n1", ns[0].name);
    try std.testing.expectEqualStrings("node:host1:9494", ns[0].uri);
    try std.testing.expectEqualStrings("s3cret", ns[0].token.?);
    try std.testing.expect(ns[1].token == null);
    try std.testing.expect(isRemote(ns[0].uri) and !isRemote(ns[1].uri));
}

test "parse rỗng, lỗi, trùng tên" {
    const a = std.testing.allocator;
    const e = try parseNodes(a, "");
    defer a.free(e);
    try std.testing.expectEqual(@as(usize, 0), e.len);
    try std.testing.expectError(error.BadNode, parseNodes(a, "noequals"));
    try std.testing.expectError(error.BadNode, parseNodes(a, "a="));
    try std.testing.expectError(error.InvalidName, parseNodes(a, "a b=x"));
    try std.testing.expectError(error.DuplicateNode, parseNodes(a, "a=x,a=y"));
}
