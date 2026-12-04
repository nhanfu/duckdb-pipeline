//! Bộ phân tích YAML tối thiểu cho file cấu hình: map, danh sách ("- "), danh sách dòng đơn `[a, b]`,
//! chuỗi có/không dấu nháy, chú thích `#`. Không hỗ trợ anchor, block scalar (`|`, `>`), nhiều dòng, tab.
//! Mọi giá trị là chuỗi; kiểu (số, bool) do nơi dùng quyết định.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Pair = struct { key: []const u8, value: Value };

pub const Value = union(enum) {
    scalar: []const u8,
    seq: []Value,
    map: []Pair,

    pub fn get(self: Value, key: []const u8) ?Value {
        const m = switch (self) {
            .map => |m| m,
            else => return null,
        };
        for (m) |p| if (std.mem.eql(u8, p.key, key)) return p.value;
        return null;
    }
};

pub const Diag = struct {
    line: usize = 0,
    msg: []const u8 = "",
};

pub const Error = error{BadYaml} || Allocator.Error;

const Line = struct { indent: usize, text: []const u8, no: usize };

const Parser = struct {
    a: Allocator,
    lines: []Line,
    pos: usize = 0,
    diag: *Diag,

    fn fail(self: *Parser, no: usize, msg: []const u8) Error {
        self.diag.line = no;
        self.diag.msg = msg;
        return error.BadYaml;
    }

    fn isDash(t: []const u8) bool {
        return t.len >= 1 and t[0] == '-' and (t.len == 1 or t[1] == ' ');
    }

    fn parseBlock(self: *Parser, indent: usize) Error!Value {
        const l = self.lines[self.pos];
        if (isDash(l.text)) return self.parseSeq(indent);
        if (l.text[0] == '[' or l.text[0] == '{') {
            self.pos += 1;
            return self.flow(l, l.text);
        }
        if (findColon(l.text) != null) return self.parseMap(indent);
        self.pos += 1;
        return .{ .scalar = try self.scalar(l, l.text) };
    }

    fn parseSeq(self: *Parser, indent: usize) Error!Value {
        var items: std.ArrayList(Value) = .empty;
        while (self.pos < self.lines.len) {
            const l = &self.lines[self.pos];
            if (l.indent < indent) break;
            if (l.indent > indent) return self.fail(l.no, "thụt lề không hợp lệ");
            if (!isDash(l.text)) break;
            const rest = std.mem.trimStart(u8, l.text[1..], " ");
            if (rest.len == 0) {
                self.pos += 1;
                if (self.pos < self.lines.len and self.lines[self.pos].indent > indent) {
                    try items.append(self.a, try self.parseBlock(self.lines[self.pos].indent));
                } else try items.append(self.a, .{ .scalar = "" });
                continue;
            }
            // phần sau "- " coi như một dòng mới thụt sâu hơn (cho phép "- name: x" kèm các dòng tiếp theo)
            l.indent = indent + (l.text.len - rest.len);
            l.text = rest;
            try items.append(self.a, try self.parseBlock(l.indent));
        }
        return .{ .seq = try items.toOwnedSlice(self.a) };
    }

    fn parseMap(self: *Parser, indent: usize) Error!Value {
        var pairs: std.ArrayList(Pair) = .empty;
        while (self.pos < self.lines.len) {
            const l = self.lines[self.pos];
            if (l.indent < indent) break;
            if (l.indent > indent) return self.fail(l.no, "thụt lề không hợp lệ");
            if (isDash(l.text)) break;
            const colon = findColon(l.text) orelse return self.fail(l.no, "thiếu dấu ':'");
            const key = try self.scalar(l, std.mem.trim(u8, l.text[0..colon], " "));
            if (key.len == 0) return self.fail(l.no, "khóa rỗng");
            for (pairs.items) |p| if (std.mem.eql(u8, p.key, key)) return self.fail(l.no, "khóa bị trùng");
            const val = std.mem.trim(u8, l.text[colon + 1 ..], " ");
            self.pos += 1;
            if (val.len == 0) {
                // giá trị lồng nhau; danh sách được phép ngang hàng với khóa cha
                if (self.pos < self.lines.len) {
                    const n = self.lines[self.pos];
                    if (n.indent > indent or (n.indent == indent and isDash(n.text))) {
                        try pairs.append(self.a, .{ .key = key, .value = try self.parseBlock(n.indent) });
                        continue;
                    }
                }
                try pairs.append(self.a, .{ .key = key, .value = .{ .scalar = "" } });
            } else if (val[0] == '[' or val[0] == '{') {
                try pairs.append(self.a, .{ .key = key, .value = try self.flow(l, val) });
            } else {
                try pairs.append(self.a, .{ .key = key, .value = .{ .scalar = try self.scalar(l, val) } });
            }
        }
        return .{ .map = try pairs.toOwnedSlice(self.a) };
    }

    /// `[a, b]` hoặc `{k: v, k2: v2}` trên một dòng (không lồng nhau).
    fn flow(self: *Parser, l: Line, text: []const u8) Error!Value {
        const is_map = text[0] == '{';
        const close: u8 = if (is_map) '}' else ']';
        if (text[text.len - 1] != close) return self.fail(l.no, "giá trị [..] hoặc {..} phải kết thúc trên cùng một dòng");
        const inner = text[1 .. text.len - 1];
        var items: std.ArrayList(Value) = .empty;
        var pairs: std.ArrayList(Pair) = .empty;
        var start: usize = 0;
        var quote: u8 = 0;
        var i: usize = 0;
        while (i <= inner.len) : (i += 1) {
            const at_end = i == inner.len;
            if (!at_end) {
                const ch = inner[i];
                if (quote != 0) {
                    if (ch == quote) quote = 0;
                    continue;
                }
                if (ch == '"' or ch == '\'') {
                    quote = ch;
                    continue;
                }
                if (ch != ',') continue;
            }
            const piece = std.mem.trim(u8, inner[start..i], " ");
            start = i + 1;
            if (piece.len == 0) {
                if (at_end) break;
                return self.fail(l.no, "phần tử rỗng");
            }
            if (is_map) {
                const colon = findColon(piece) orelse return self.fail(l.no, "thiếu dấu ':' trong {..}");
                const key = try self.scalar(l, std.mem.trim(u8, piece[0..colon], " "));
                const val = std.mem.trim(u8, piece[colon + 1 ..], " ");
                for (pairs.items) |p| if (std.mem.eql(u8, p.key, key)) return self.fail(l.no, "khóa bị trùng");
                try pairs.append(self.a, .{ .key = key, .value = .{ .scalar = try self.scalar(l, val) } });
            } else try items.append(self.a, .{ .scalar = try self.scalar(l, piece) });
        }
        if (quote != 0) return self.fail(l.no, "thiếu dấu nháy đóng");
        if (is_map) return .{ .map = try pairs.toOwnedSlice(self.a) };
        return .{ .seq = try items.toOwnedSlice(self.a) };
    }

    fn scalar(self: *Parser, l: Line, s: []const u8) Error![]const u8 {
        if (s.len == 0) return s;
        if (s[0] == '"' or s[0] == '\'') {
            if (s.len < 2 or s[s.len - 1] != s[0]) return self.fail(l.no, "thiếu dấu nháy đóng");
            const body = s[1 .. s.len - 1];
            if (s[0] == '\'') return self.a.dupe(u8, body);
            var out: std.ArrayList(u8) = .empty;
            var i: usize = 0;
            while (i < body.len) : (i += 1) {
                if (body[i] == '\\' and i + 1 < body.len) {
                    i += 1;
                    try out.append(self.a, switch (body[i]) {
                        'n' => '\n',
                        't' => '\t',
                        else => body[i],
                    });
                } else try out.append(self.a, body[i]);
            }
            return out.toOwnedSlice(self.a);
        }
        return s;
    }
};

/// Vị trí dấu ':' ngăn khóa và giá trị (ngoài dấu nháy, theo sau bởi khoảng trắng hoặc hết dòng).
fn findColon(t: []const u8) ?usize {
    var quote: u8 = 0;
    for (t, 0..) |ch, i| {
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        if (ch == '"' or ch == '\'') {
            quote = ch;
            continue;
        }
        if (ch == ':' and (i + 1 == t.len or t[i + 1] == ' ')) return i;
    }
    return null;
}

/// Bỏ chú thích `#` (đầu dòng hoặc sau khoảng trắng, ngoài dấu nháy).
fn stripComment(t: []const u8) []const u8 {
    var quote: u8 = 0;
    for (t, 0..) |ch, i| {
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        if (ch == '"' or ch == '\'') {
            quote = ch;
            continue;
        }
        if (ch == '#' and (i == 0 or t[i - 1] == ' ')) return t[0..i];
    }
    return t;
}

/// Phân tích `text`. Mọi chuỗi trả về nằm trong `arena` (hoặc trỏ vào `text`): cấp `arena` là ArenaAllocator.
pub fn parse(arena: Allocator, text: []const u8, diag: *Diag) Error!Value {
    var lines: std.ArrayList(Line) = .empty;
    var it = std.mem.splitScalar(u8, text, '\n');
    var no: usize = 0;
    while (it.next()) |raw0| {
        no += 1;
        const raw = std.mem.trimEnd(u8, raw0, "\r");
        var indent: usize = 0;
        while (indent < raw.len and raw[indent] == ' ') indent += 1;
        if (indent < raw.len and raw[indent] == '\t') {
            diag.line = no;
            diag.msg = "không dùng tab để thụt lề";
            return error.BadYaml;
        }
        const body = std.mem.trimEnd(u8, stripComment(raw[indent..]), " ");
        if (body.len == 0) continue;
        if (std.mem.eql(u8, body, "---")) continue;
        try lines.append(arena, .{ .indent = indent, .text = body, .no = no });
    }
    var p = Parser{ .a = arena, .lines = lines.items, .diag = diag };
    if (p.lines.len == 0) return .{ .map = &.{} };
    const v = try p.parseBlock(p.lines[0].indent);
    if (p.pos < p.lines.len) {
        diag.line = p.lines[p.pos].no;
        diag.msg = "thụt lề không hợp lệ";
        return error.BadYaml;
    }
    return v;
}

// ---------------- tests ----------------
fn parseT(arena: Allocator, text: []const u8) !Value {
    var d: Diag = .{};
    return parse(arena, text, &d);
}

test "map lồng, danh sách, chú thích, dấu nháy" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const v = try parseT(arena.allocator(),
        \\# cấu hình
        \\postgres:
        \\  host: localhost   # máy chủ
        \\  password: "a#b: c"
        \\replicate:
        \\  schemas:
        \\    - public
        \\    - name: sales
        \\      tables: [orders, "line items"]
        \\nodes:
        \\- name: n1
        \\  uri: quack:h:9494
    );
    try std.testing.expectEqualStrings("localhost", v.get("postgres").?.get("host").?.scalar);
    try std.testing.expectEqualStrings("a#b: c", v.get("postgres").?.get("password").?.scalar);
    const sch = v.get("replicate").?.get("schemas").?.seq;
    try std.testing.expectEqual(@as(usize, 2), sch.len);
    try std.testing.expectEqualStrings("public", sch[0].scalar);
    try std.testing.expectEqualStrings("sales", sch[1].get("name").?.scalar);
    const tb = sch[1].get("tables").?.seq;
    try std.testing.expectEqualStrings("line items", tb[1].scalar);
    // danh sách ngang hàng với khóa cha
    const nodes = v.get("nodes").?.seq;
    try std.testing.expectEqualStrings("quack:h:9494", nodes[0].get("uri").?.scalar);
}

test "map dòng đơn {..} và trong danh sách" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const v = try parseT(arena.allocator(),
        \\redis: { host: 10.0.0.5, port: 6380 }
        \\nodes:
        \\  - { name: n1, uri: "quack:h:1", token: "a,b" }
        \\  - name: n2
        \\    uri: x
    );
    try std.testing.expectEqualStrings("6380", v.get("redis").?.get("port").?.scalar);
    const n = v.get("nodes").?.seq;
    try std.testing.expectEqualStrings("a,b", n[0].get("token").?.scalar);
    try std.testing.expectEqualStrings("x", n[1].get("uri").?.scalar);
}

test "rỗng và lỗi" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqual(@as(usize, 0), (try parseT(a, "\n# chỉ chú thích\n")).map.len);
    var d: Diag = .{};
    try std.testing.expectError(error.BadYaml, parse(a, "a: 1\n\tb: 2", &d));
    try std.testing.expectEqual(@as(usize, 2), d.line);
    try std.testing.expectError(error.BadYaml, parse(a, "a: 1\na: 2", &d)); // trùng khóa
    try std.testing.expectError(error.BadYaml, parse(a, "a:\n  b: 1\n c: 2", &d)); // thụt lề sai
    try std.testing.expectError(error.BadYaml, parse(a, "a: [x, y", &d));
    try std.testing.expectError(error.BadYaml, parse(a, "a: \"x", &d));
}
