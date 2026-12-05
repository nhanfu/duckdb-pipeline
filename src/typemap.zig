//! Ánh xạ kiểu Postgres -> DuckDB và biểu diễn literal theo OID.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Kind = enum { text, boolean, bytea, array };

pub fn kindOf(oid: u32) Kind {
    return switch (oid) {
        16 => .boolean,
        17 => .bytea,
        199, 1000, 1001, 1005, 1007, 1009, 1014, 1015, 1016, 1021, 1022, 1028, 1115, 1182, 1183, 1185, 1231, 2951, 3807 => .array,
        else => .text,
    };
}

const Pair = struct { []const u8, []const u8 };
const scalar_map = [_]Pair{
    .{ "integer", "INTEGER" },        .{ "int", "INTEGER" },             .{ "int4", "INTEGER" },
    .{ "bigint", "BIGINT" },          .{ "int8", "BIGINT" },             .{ "smallint", "SMALLINT" },
    .{ "int2", "SMALLINT" },          .{ "text", "VARCHAR" },            .{ "boolean", "BOOLEAN" },
    .{ "bool", "BOOLEAN" },           .{ "real", "FLOAT" },              .{ "float4", "FLOAT" },
    .{ "double precision", "DOUBLE" }, .{ "float8", "DOUBLE" },          .{ "date", "DATE" },
    .{ "uuid", "UUID" },              .{ "json", "JSON" },               .{ "jsonb", "JSON" },
    .{ "bytea", "BLOB" },             .{ "money", "VARCHAR" },           .{ "oid", "UINTEGER" },
    .{ "timestamp without time zone", "TIMESTAMP" },
    .{ "timestamp with time zone", "TIMESTAMPTZ" },
    .{ "time without time zone", "TIME" },
    .{ "time with time zone", "TIMETZ" },
    .{ "interval", "INTERVAL" },
    .{ "character varying", "VARCHAR" }, .{ "character", "VARCHAR" }, .{ "bpchar", "VARCHAR" },
    .{ "name", "VARCHAR" },           .{ "inet", "VARCHAR" },            .{ "cidr", "VARCHAR" },
};

/// Chuyển tên kiểu từ `format_type()` sang DuckDB. Kiểu lạ (enum, domain, ...) thành VARCHAR.
pub fn duckType(a: Allocator, pg: []const u8) Allocator.Error![]u8 {
    var t = std.mem.trim(u8, pg, " ");
    if (std.mem.endsWith(u8, t, "[]")) {
        const inner = try duckType(a, t[0 .. t.len - 2]);
        defer a.free(inner);
        return std.fmt.allocPrint(a, "{s}[]", .{inner});
    }
    // tách phần tham số: varchar(20), numeric(10,2)
    var base = t;
    var params: []const u8 = "";
    if (std.mem.indexOfScalar(u8, t, '(')) |i| {
        base = std.mem.trim(u8, t[0..i], " ");
        const close = std.mem.indexOfScalarPos(u8, t, i, ')') orelse t.len;
        params = t[i .. @min(close + 1, t.len)];
        // "timestamp(3) with time zone": phần sau dấu đóng ngoặc thuộc về tên kiểu
        const tail = std.mem.trim(u8, t[@min(close + 1, t.len)..], " ");
        if (tail.len > 0) {
            const joined = try std.fmt.allocPrint(a, "{s} {s}", .{ base, tail });
            defer a.free(joined);
            return duckType(a, joined);
        }
    }
    t = base;
    if (std.mem.eql(u8, t, "numeric") or std.mem.eql(u8, t, "decimal")) {
        if (params.len == 0) return a.dupe(u8, "DOUBLE");
        // DuckDB giới hạn độ chính xác 38
        var it = std.mem.tokenizeAny(u8, params, "(), ");
        const p = std.fmt.parseInt(u32, it.next() orelse "0", 10) catch 0;
        if (p == 0 or p > 38) return a.dupe(u8, "DOUBLE");
        return std.fmt.allocPrint(a, "DECIMAL{s}", .{params});
    }
    if (std.mem.eql(u8, t, "character varying") or std.mem.eql(u8, t, "varchar") or std.mem.eql(u8, t, "character") or std.mem.eql(u8, t, "char"))
        return a.dupe(u8, "VARCHAR");
    if (std.mem.eql(u8, t, "timestamp")) return a.dupe(u8, "TIMESTAMP");
    if (std.mem.eql(u8, t, "timestamptz")) return a.dupe(u8, "TIMESTAMPTZ");
    for (scalar_map) |p| if (std.mem.eql(u8, t, p[0])) return a.dupe(u8, p[1]);
    return a.dupe(u8, "VARCHAR");
}

fn quoteStr(w: *std.Io.Writer, s: []const u8) !void {
    try w.writeByte('\'');
    for (s) |c| {
        if (c == '\'') try w.writeByte('\'');
        try w.writeByte(c);
    }
    try w.writeByte('\'');
}

/// Chuỗi trong list text của DuckDB: `\` và `'` được escape bằng backslash (parser list của DuckDB coi `\` là escape).
fn quoteList(w: *std.Io.Writer, s: []const u8) !void {
    try w.writeByte('\'');
    for (s) |c| {
        if (c == '\'' or c == '\\') try w.writeByte('\\');
        try w.writeByte(c);
    }
    try w.writeByte('\'');
}

/// `.sql`: literal trong câu lệnh SQL (nhân đôi nháy). `.list`: chuỗi list text của DuckDB đưa vào appender.
const Style = enum { sql, list };

fn quoteStyled(w: *std.Io.Writer, s: []const u8, style: Style) !void {
    switch (style) {
        .sql => try quoteStr(w, s),
        .list => try quoteList(w, s),
    }
}

/// Phân tích mảng text của Postgres `{a,"b c",NULL,{x,y}}` thành list literal DuckDB.
fn arrayLiteral(w: *std.Io.Writer, s: []const u8, pos: *usize, style: Style) !void {
    if (pos.* >= s.len or s[pos.*] != '{') return error.InvalidArray;
    pos.* += 1;
    try w.writeByte('[');
    var first = true;
    while (pos.* < s.len) {
        const c = s[pos.*];
        if (c == '}') {
            pos.* += 1;
            try w.writeByte(']');
            return;
        }
        if (c == ',') {
            pos.* += 1;
            continue;
        }
        if (!first) try w.writeAll(", ");
        first = false;
        if (c == '{') {
            try arrayLiteral(w, s, pos, style);
        } else if (c == '"') {
            pos.* += 1;
            var buf: [4096]u8 = undefined;
            var n: usize = 0;
            while (pos.* < s.len and s[pos.*] != '"') : (pos.* += 1) {
                if (s[pos.*] == '\\' and pos.* + 1 < s.len) pos.* += 1;
                if (n >= buf.len) return error.InvalidArray;
                buf[n] = s[pos.*];
                n += 1;
            }
            pos.* += 1;
            try quoteStyled(w, buf[0..n], style);
        } else {
            const start = pos.*;
            while (pos.* < s.len and s[pos.*] != ',' and s[pos.*] != '}') pos.* += 1;
            const tok = s[start..pos.*];
            if (std.ascii.eqlIgnoreCase(tok, "NULL")) try w.writeAll("NULL") else try quoteStyled(w, tok, style);
        }
    }
    return error.InvalidArray;
}

pub const LiteralError = error{ InvalidArray, WriteFailed, InvalidBytea };

/// Chuỗi list DuckDB (không kèm SQL) cho một mảng text của Postgres; dùng làm giá trị varchar cho appender.
pub fn arrayCell(a: Allocator, text: []const u8) (LiteralError || Allocator.Error)![]u8 {
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    var pos: usize = 0;
    try arrayLiteral(&aw.writer, text, &pos, .list);
    return aw.toOwnedSlice();
}

/// Ghi literal DuckDB cho giá trị text của Postgres, theo OID kiểu cột.
pub fn writeLiteral(w: *std.Io.Writer, oid: u32, text: []const u8) LiteralError!void {
    switch (kindOf(oid)) {
        .text => try quoteStr(w, text),
        .boolean => try w.writeAll(if (text.len > 0 and (text[0] == 't' or text[0] == 'T')) "true" else "false"),
        .bytea => {
            if (!std.mem.startsWith(u8, text, "\\x")) return error.InvalidBytea;
            try w.writeAll("from_hex(");
            try quoteStr(w, text[2..]);
            try w.writeByte(')');
        },
        .array => {
            var pos: usize = 0;
            try arrayLiteral(w, text, &pos, .sql);
        },
    }
}

fn hexNibble(ch: u8) ?u8 {
    return switch (ch) {
        '0'...'9' => ch - '0',
        'a'...'f' => ch - 'a' + 10,
        'A'...'F' => ch - 'A' + 10,
        else => null,
    };
}

/// Chuỗi giá trị cho appender (node ép varchar sang kiểu cột): mảng thành list DuckDB, bytea thành
/// escape BLOB `\xHH` (DuckDB không hiểu `\x` kiểu hex của Postgres), còn lại giữ nguyên chuỗi Postgres
/// (boolean `t`/`f`, số, timestamp, text đều được DuckDB ép đúng).
pub fn writeCell(w: *std.Io.Writer, oid: u32, text: []const u8) LiteralError!void {
    switch (kindOf(oid)) {
        .text, .boolean => try w.writeAll(text),
        .bytea => {
            if (!std.mem.startsWith(u8, text, "\\x") or (text.len - 2) % 2 != 0) return error.InvalidBytea;
            var i: usize = 2;
            while (i < text.len) : (i += 2) {
                const hi = hexNibble(text[i]) orelse return error.InvalidBytea;
                const lo = hexNibble(text[i + 1]) orelse return error.InvalidBytea;
                try w.print("\\x{X:0>2}", .{hi * 16 + lo});
            }
        },
        .array => {
            var pos: usize = 0;
            try arrayLiteral(w, text, &pos, .list);
        },
    }
}

fn render(oid: u32, text: []const u8, buf: []u8) ![]const u8 {
    var w = std.Io.Writer.fixed(buf);
    try writeLiteral(&w, oid, text);
    return w.buffered();
}

test "duckType cơ bản" {
    const a = std.testing.allocator;
    const cases = [_][2][]const u8{
        .{ "integer", "INTEGER" },
        .{ "character varying(20)", "VARCHAR" },
        .{ "numeric(10,2)", "DECIMAL(10,2)" },
        .{ "numeric", "DOUBLE" },
        .{ "numeric(60,2)", "DOUBLE" },
        .{ "timestamp with time zone", "TIMESTAMPTZ" },
        .{ "timestamp(3) with time zone", "TIMESTAMPTZ" },
        .{ "jsonb", "JSON" },
        .{ "integer[]", "INTEGER[]" },
        .{ "text[]", "VARCHAR[]" },
        .{ "my_enum", "VARCHAR" },
        .{ "bytea", "BLOB" },
    };
    for (cases) |c| {
        const r = try duckType(a, c[0]);
        defer a.free(r);
        try std.testing.expectEqualStrings(c[1], r);
    }
}

test "literal: text, bool, bytea" {
    var buf: [128]u8 = undefined;
    try std.testing.expectEqualStrings("'it''s'", try render(25, "it's", &buf));
    try std.testing.expectEqualStrings("true", try render(16, "t", &buf));
    try std.testing.expectEqualStrings("false", try render(16, "f", &buf));
    try std.testing.expectEqualStrings("from_hex('0aff')", try render(17, "\\x0aff", &buf));
    try std.testing.expectError(error.InvalidBytea, render(17, "zz", &buf));
}

test "literal: mảng" {
    var buf: [128]u8 = undefined;
    try std.testing.expectEqualStrings("['1', '2', NULL]", try render(1007, "{1,2,NULL}", &buf));
    try std.testing.expectEqualStrings("['a b', 'x\"y']", try render(1009, "{\"a b\",\"x\\\"y\"}", &buf));
    try std.testing.expectEqualStrings("[['1', '2'], ['3', '4']]", try render(1007, "{{1,2},{3,4}}", &buf));
    try std.testing.expectEqualStrings("[]", try render(1007, "{}", &buf));
    try std.testing.expectError(error.InvalidArray, render(1007, "{1,2", &buf));
}

fn cellOf(oid: u32, text: []const u8, buf: []u8) ![]const u8 {
    var w = std.Io.Writer.fixed(buf);
    try writeCell(&w, oid, text);
    return w.buffered();
}

test "cell cho appender: bytea thành escape BLOB, mảng thành list, text và bool giữ nguyên" {
    var buf: [256]u8 = undefined;
    try std.testing.expectEqualStrings("\\x0A\\xFF\\x00", try cellOf(17, "\\x0aff00", &buf));
    try std.testing.expectEqualStrings("", try cellOf(17, "\\x", &buf));
    try std.testing.expectError(error.InvalidBytea, cellOf(17, "\\x0", &buf));
    try std.testing.expectError(error.InvalidBytea, cellOf(17, "\\xzz", &buf));
    try std.testing.expectEqualStrings("['1', '2', NULL]", try cellOf(1007, "{1,2,NULL}", &buf));
    try std.testing.expectEqualStrings("['x\"y\\\\z', 'it\\'s']", try cellOf(1009, "{\"x\\\"y\\\\z\",\"it's\"}", &buf));
    try std.testing.expectEqualStrings("t", try cellOf(16, "t", &buf));
    try std.testing.expectEqualStrings("it's\ttab", try cellOf(25, "it's\ttab", &buf));
    try std.testing.expectEqualStrings("12.50", try cellOf(1700, "12.50", &buf));
}
