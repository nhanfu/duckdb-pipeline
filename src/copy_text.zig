//! Giải mã một dòng của `COPY ... TO STDOUT` định dạng text (mặc định của Postgres):
//! các trường cách nhau bằng tab, NULL là `\N`, và các ký tự đặc biệt được escape bằng backslash.
const std = @import("std");

pub const Error = error{BadRow} || std.Io.Writer.Error;

/// Tách một dòng theo tab. Không giải mã ở đây: `next` trả về trường thô.
pub const Splitter = struct {
    line: []const u8,
    pos: usize = 0,
    done: bool = false,

    pub fn next(self: *Splitter) ?[]const u8 {
        if (self.done) return null;
        const rest = self.line[self.pos..];
        if (std.mem.indexOfScalar(u8, rest, '\t')) |i| {
            self.pos += i + 1;
            return rest[0..i];
        }
        self.done = true;
        return rest;
    }
};

/// Trường thô là NULL khi đúng bằng `\N` (chuỗi hai ký tự). `\\N` là chuỗi có backslash, không phải NULL.
pub fn isNull(raw: []const u8) bool {
    return raw.len == 2 and raw[0] == '\\' and raw[1] == 'N';
}

fn hexVal(ch: u8) ?u8 {
    return switch (ch) {
        '0'...'9' => ch - '0',
        'a'...'f' => ch - 'a' + 10,
        'A'...'F' => ch - 'A' + 10,
        else => null,
    };
}

/// Ghi giá trị đã giải mã của một trường không NULL. Các escape: `\b \f \n \r \t \v \\`,
/// `\ooo` (bát phân, 1-3 chữ số), `\xh[h]` (thập lục, 1-2 chữ số); escape lạ thì lấy ký tự sau backslash.
pub fn unescapeTo(w: *std.Io.Writer, raw: []const u8) Error!void {
    var i: usize = 0;
    while (i < raw.len) {
        const start = i;
        while (i < raw.len and raw[i] != '\\') i += 1;
        if (i > start) try w.writeAll(raw[start..i]);
        if (i >= raw.len) break;
        i += 1;
        if (i >= raw.len) return error.BadRow;
        const e = raw[i];
        switch (e) {
            'b' => try w.writeByte(8),
            'f' => try w.writeByte(12),
            'n' => try w.writeByte('\n'),
            'r' => try w.writeByte('\r'),
            't' => try w.writeByte('\t'),
            'v' => try w.writeByte(11),
            '0'...'7' => {
                var v: u32 = 0;
                var k: usize = 0;
                while (k < 3 and i < raw.len and raw[i] >= '0' and raw[i] <= '7') : (k += 1) {
                    v = v * 8 + (raw[i] - '0');
                    i += 1;
                }
                try w.writeByte(@truncate(v));
                continue;
            },
            'x' => {
                if (i + 1 < raw.len and hexVal(raw[i + 1]) != null) {
                    var v: u8 = 0;
                    i += 1;
                    var k: usize = 0;
                    while (k < 2 and i < raw.len) : (k += 1) {
                        const h = hexVal(raw[i]) orelse break;
                        v = v * 16 + h;
                        i += 1;
                    }
                    try w.writeByte(v);
                    continue;
                }
                try w.writeByte('x');
            },
            else => try w.writeByte(e),
        }
        i += 1;
    }
}

test "tách trường: tab là dấu phân cách, trường rỗng giữ nguyên" {
    var s = Splitter{ .line = "a\tb\t\\N\t" };
    try std.testing.expectEqualStrings("a", s.next().?);
    try std.testing.expectEqualStrings("b", s.next().?);
    try std.testing.expectEqualStrings("\\N", s.next().?);
    try std.testing.expectEqualStrings("", s.next().?);
    try std.testing.expect(s.next() == null);

    var one = Splitter{ .line = "" };
    try std.testing.expectEqualStrings("", one.next().?);
    try std.testing.expect(one.next() == null);
}

test "NULL chỉ là \\N đúng hai ký tự" {
    try std.testing.expect(isNull("\\N"));
    try std.testing.expect(!isNull("\\\\N"));
    try std.testing.expect(!isNull("N"));
    try std.testing.expect(!isNull(""));
}

fn decode(raw: []const u8, buf: []u8) ![]const u8 {
    var w = std.Io.Writer.fixed(buf);
    try unescapeTo(&w, raw);
    return w.buffered();
}

test "giải mã escape của COPY text" {
    var buf: [256]u8 = undefined;
    try std.testing.expectEqualStrings("abc", try decode("abc", &buf));
    try std.testing.expectEqualStrings("a\tb\nc\\d", try decode("a\\tb\\nc\\\\d", &buf));
    try std.testing.expectEqualStrings("\\N", try decode("\\\\N", &buf));
    try std.testing.expectEqualStrings("\r\x08\x0c\x0b", try decode("\\r\\b\\f\\v", &buf));
    try std.testing.expectEqualStrings("A", try decode("\\101", &buf));
    try std.testing.expectEqualStrings("\x01x", try decode("\\1x", &buf));
    try std.testing.expectEqualStrings("\xff", try decode("\\xff", &buf));
    try std.testing.expectEqualStrings("x", try decode("\\x", &buf));
    try std.testing.expectEqualStrings("q\"s'", try decode("q\"s'", &buf));
    try std.testing.expectEqualStrings("Dòng 13\t\\tab", try decode("Dòng 13\\t\\\\tab", &buf));
    try std.testing.expectError(error.BadRow, decode("abc\\", &buf));
}
