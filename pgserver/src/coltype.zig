const std = @import("std");
const c = @import("duckc");
const common = @import("common.zig");

pub fn record(conn: c.duckdb_connection, a: std.mem.Allocator, sql: []const u8) void {
    var stmts: std.ArrayList([]const u8) = .empty;
    collectCreate(a, &stmts, sql) catch return;
    for (stmts.items) |st| {
        _ = common.execMessage(a, conn, st) catch null;
    }
}

fn collectCreate(a: std.mem.Allocator, out: *std.ArrayList([]const u8), sql: []const u8) !void {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE ")) return;
    const open = std.mem.indexOfScalar(u8, sql, '(') orelse return;
    const table = std.mem.trim(u8, sql["CREATE TABLE ".len..open], " \"");
    if (table.len == 0) return;
    const close = std.mem.lastIndexOfScalar(u8, sql, ')') orelse return;
    try out.append(a, try std.fmt.allocPrint(a, "DELETE FROM _pg_coltype WHERE child = '{s}'", .{table}));
    var it = TopSplit{ .s = sql[open + 1 .. close] };
    while (it.next()) |def| {
        var w = std.mem.tokenizeAny(u8, def, " \t\r\n");
        const name = std.mem.trim(u8, w.next() orelse continue, "\"");
        const ty = w.next() orelse continue;
        if (std.ascii.eqlIgnoreCase(ty, "TEXT")) try insertText(out, a, table, name);
    }
}

fn insertText(out: *std.ArrayList([]const u8), a: std.mem.Allocator, table: []const u8, col: []const u8) !void {
    try out.append(a, try std.fmt.allocPrint(a, "DELETE FROM _pg_coltype WHERE child = '{s}' AND col = '{s}'; INSERT INTO _pg_coltype VALUES ('{s}', '{s}', 'text')", .{ table, col, table, col }));
}

const TopSplit = struct {
    s: []const u8,
    pos: usize = 0,

    fn next(self: *TopSplit) ?[]const u8 {
        if (self.pos > self.s.len) return null;
        var depth: usize = 0;
        var quote: u8 = 0;
        var i = self.pos;
        while (i < self.s.len) : (i += 1) {
            const ch = self.s[i];
            if (quote != 0) {
                if (ch == quote) quote = 0;
                continue;
            }
            switch (ch) {
                '\'', '"' => quote = ch,
                '(' => depth += 1,
                ')' => if (depth > 0) {
                    depth -= 1;
                },
                ',' => if (depth == 0) {
                    const part = self.s[self.pos..i];
                    self.pos = i + 1;
                    return std.mem.trim(u8, part, " \t\r\n");
                },
                else => {},
            }
        }
        const part = self.s[self.pos..];
        self.pos = self.s.len + 1;
        return std.mem.trim(u8, part, " \t\r\n");
    }
};
