const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Error = error{ InvalidArray, OutOfMemory };

pub fn parseText(a: Allocator, text: []const u8, out: *std.ArrayList(?[]const u8)) Error!void {
    out.clearRetainingCapacity();
    if (text.len < 2 or text[0] != '{' or text[text.len - 1] != '}') return error.InvalidArray;
    if (text.len == 2) return;
    var pos: usize = 1;
    while (true) {
        if (pos >= text.len) return error.InvalidArray;
        if (text[pos] == '"') {
            pos += 1;
            var buf: std.ArrayList(u8) = .empty;
            while (true) {
                if (pos >= text.len) return error.InvalidArray;
                const ch = text[pos];
                if (ch == '\\') {
                    if (pos + 1 >= text.len) return error.InvalidArray;
                    try buf.append(a, text[pos + 1]);
                    pos += 2;
                    continue;
                }
                if (ch == '"') {
                    pos += 1;
                    break;
                }
                try buf.append(a, ch);
                pos += 1;
            }
            try out.append(a, try a.dupe(u8, buf.items));
            buf.deinit(a);
        } else {
            const start = pos;
            while (pos < text.len - 1 and text[pos] != ',') : (pos += 1) {
                if (text[pos] == '{' or text[pos] == '"' or text[pos] == '\\') return error.InvalidArray;
            }
            const tok = text[start..pos];
            if (std.ascii.eqlIgnoreCase(tok, "NULL")) {
                try out.append(a, null);
            } else {
                try out.append(a, try a.dupe(u8, tok));
            }
        }
        if (pos >= text.len - 1) break;
        if (text[pos] != ',') return error.InvalidArray;
        pos += 1;
    }
    if (pos != text.len - 1) return error.InvalidArray;
}

test "mảng text Postgres: phần tử, NULL, dấu nháy và escape" {
    const gpa = std.testing.allocator;
    var out: std.ArrayList(?[]const u8) = .empty;
    defer {
        for (out.items) |e| if (e) |s| gpa.free(s);
        out.deinit(gpa);
    }
    try parseText(gpa, "{t1,\"b c\",\"x\\\"y\",NULL}", &out);
    try std.testing.expectEqual(@as(usize, 4), out.items.len);
    try std.testing.expectEqualStrings("t1", out.items[0].?);
    try std.testing.expectEqualStrings("b c", out.items[1].?);
    try std.testing.expectEqualStrings("x\"y", out.items[2].?);
    try std.testing.expect(out.items[3] == null);
    for (out.items) |e| if (e) |sl| gpa.free(sl);
    out.clearRetainingCapacity();
    try parseText(gpa, "{}", &out);
    try std.testing.expectEqual(@as(usize, 0), out.items.len);
    try std.testing.expectError(error.InvalidArray, parseText(gpa, "{{1,2},{3,4}}", &out));
}
