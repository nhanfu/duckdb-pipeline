const std = @import("std");
const c = @import("duckc");
const common = @import("common.zig");
const db = @import("db.zig");

pub fn rewriteSerial(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![]const u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE")) return sql;
    if (std.ascii.findIgnoreCase(sql, "SERIAL") == null) return sql;
    var words = std.mem.tokenizeAny(u8, sql, " \t\r\n(");
    _ = words.next();
    _ = words.next();
    var tw = words.next() orelse return sql;
    if (std.ascii.eqlIgnoreCase(tw, "IF")) {
        _ = words.next();
        _ = words.next();
        tw = words.next() orelse return sql;
    }
    const table = std.mem.trim(u8, tw, "\"");

    var out: std.ArrayList(u8) = .empty;
    var prev_start: usize = 0;
    var prev_end: usize = 0;
    var quote_start: usize = 0;
    var in_quote: u8 = 0;
    var changed = false;
    var i: usize = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (in_quote != 0) {
            try out.append(a, ch);
            i += 1;
            if (ch == in_quote) {
                if (in_quote == '"') {
                    prev_start = quote_start;
                    prev_end = i;
                }
                in_quote = 0;
            }
            continue;
        }
        if (ch == '\'' or ch == '"') {
            in_quote = ch;
            quote_start = i;
            try out.append(a, ch);
            i += 1;
            continue;
        }
        if (common.isIdentChar(ch)) {
            const start = i;
            while (i < sql.len and common.isIdentChar(sql[i])) i += 1;
            const word = sql[start..i];
            const serial = std.ascii.eqlIgnoreCase(word, "SERIAL");
            const big = std.ascii.eqlIgnoreCase(word, "BIGSERIAL");
            if ((serial or big) and prev_end > prev_start) {
                const col = std.mem.trim(u8, sql[prev_start..prev_end], "\"");
                const seq = try std.fmt.allocPrint(a, "{s}_{s}_seq", .{ table, col });
                try db.execOk(conn, try std.fmt.allocPrint(a, "CREATE SEQUENCE IF NOT EXISTS \"{s}\"", .{seq}));
                try out.appendSlice(a, if (big) "BIGINT" else "INTEGER");
                try out.appendSlice(a, " DEFAULT nextval('");
                try out.appendSlice(a, seq);
                try out.appendSlice(a, "')");
                changed = true;
            } else {
                try out.appendSlice(a, word);
                prev_start = start;
                prev_end = i;
            }
            continue;
        }
        try out.append(a, ch);
        i += 1;
    }
    if (!changed) return sql;
    return out.items;
}

pub const type_names = [_][2][]const u8{
    .{ "jsonb", "JSON" },
    .{ "bytea", "BLOB" },
    .{ "float8", "DOUBLE" },
    .{ "float4", "REAL" },
    .{ "int2", "SMALLINT" },
};

pub fn rewriteTypes(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    if (!(std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE") or std.ascii.startsWithIgnoreCase(sql, "ALTER TABLE"))) return sql;
    var out: std.ArrayList(u8) = .empty;
    var changed = false;
    var i: usize = 0;
    var in_quote: u8 = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (in_quote != 0) {
            try out.append(a, ch);
            if (ch == in_quote) in_quote = 0;
            i += 1;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            in_quote = ch;
            try out.append(a, ch);
            i += 1;
            continue;
        }
        if (common.isIdentChar(ch)) {
            const start = i;
            while (i < sql.len and common.isIdentChar(sql[i])) i += 1;
            const word = sql[start..i];
            var replaced = false;
            for (type_names) |pair| {
                if (std.ascii.eqlIgnoreCase(word, pair[0])) {
                    try out.appendSlice(a, pair[1]);
                    replaced = true;
                    changed = true;
                    break;
                }
            }
            if (!replaced) try out.appendSlice(a, word);
            continue;
        }
        try out.append(a, ch);
        i += 1;
    }
    if (!changed) return sql;
    return out.items;
}

pub fn nameUnnamedIndex(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const at = std.ascii.findIgnoreCase(sql, " INDEX ON ") orelse return sql;
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE")) return sql;
    const after = sql[at + " INDEX ON ".len ..];
    const open = std.mem.indexOfScalar(u8, after, '(') orelse return sql;
    const close = std.mem.indexOfScalarPos(u8, after, open, ')') orelse return sql;
    const table = std.mem.trim(u8, after[0..open], " \t\r\n\"");
    var cols: std.ArrayList(u8) = .empty;
    for (after[open + 1 .. close]) |ch| {
        if (std.ascii.isAlphanumeric(ch) or ch == '_') {
            try cols.append(a, ch);
        } else if (ch == ',') {
            try cols.append(a, '_');
        }
    }
    const name = try std.fmt.allocPrint(a, "{s}_{s}_idx", .{ table, cols.items });
    return std.fmt.allocPrint(a, "{s} INDEX \"{s}\" ON {s}", .{ sql[0..at], name, after });
}

pub fn replaceWordOutsideQuotes(a: std.mem.Allocator, sql: []const u8, word: []const u8, repl: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    var quote: u8 = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (quote != 0) {
            try out.append(a, ch);
            if (ch == quote) quote = 0;
            i += 1;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            quote = ch;
            try out.append(a, ch);
            i += 1;
            continue;
        }
        if (i + word.len <= sql.len and std.ascii.eqlIgnoreCase(sql[i .. i + word.len], word) and
            (i == 0 or !common.isIdentByte(sql[i - 1])) and
            (i + word.len == sql.len or !common.isIdentByte(sql[i + word.len])))
        {
            try out.appendSlice(a, repl);
            i += word.len;
            continue;
        }
        try out.append(a, ch);
        i += 1;
    }
    return out.items;
}

pub fn rewriteJsonMerge(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const op = "'{}'::JSON) || ";
    var cur: []const u8 = sql;
    while (std.ascii.findIgnoreCasePos(cur, 0, op)) |at| {
        const start = std.ascii.findIgnoreCasePos(cur, 0, "COALESCE(") orelse break;
        var last = start;
        while (std.ascii.findIgnoreCasePos(cur, last + 1, "COALESCE(")) |n| {
            if (n > at) break;
            last = n;
        }
        const left_end = at + op.len;
        const left = cur[last .. at + "'{}'::JSON)".len];
        var r = left_end;
        while (r < cur.len and (std.ascii.isAlphanumeric(cur[r]) or cur[r] == '_' or cur[r] == '.' or cur[r] == '"')) r += 1;
        if (r == left_end) break;
        const right = cur[left_end..r];
        const merged = try std.fmt.allocPrint(a, "{s}json_merge_patch({s}, {s}){s}", .{ cur[0..last], left, right, cur[r..] });
        cur = merged;
    }
    return cur;
}

fn unnestArgsEnd(sql: []const u8, open: usize) ?usize {
    var depth: usize = 0;
    var i = open;
    var quote: u8 = 0;
    while (i < sql.len) : (i += 1) {
        const ch = sql[i];
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        switch (ch) {
            '\'', '"' => quote = ch,
            '(', '[' => depth += 1,
            ')', ']' => {
                depth -= 1;
                if (depth == 0) return i;
            },
            else => {},
        }
    }
    return null;
}

fn rewriteUnnestFrom(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var cur: []const u8 = sql;
    while (std.ascii.findIgnoreCasePos(cur, 0, "FROM UNNEST(")) |at| {
        const open = at + "FROM UNNEST".len;
        const close = unnestArgsEnd(cur, open) orelse break;
        var parts: std.ArrayList(u8) = .empty;
        var depth: usize = 0;
        var quote: u8 = 0;
        var arg_start = open + 1;
        var n: usize = 0;
        var i = open + 1;
        while (i <= close) : (i += 1) {
            const ch = cur[i];
            if (quote != 0) {
                if (ch == quote) quote = 0;
                continue;
            }
            if (i == close or (ch == ',' and depth == 0)) {
                const arg = std.mem.trim(u8, cur[arg_start..i], " \t\r\n");
                if (n > 0) try parts.appendSlice(a, ", ");
                try parts.appendSlice(a, try std.fmt.allocPrint(a, "unnest({s}) AS c{d}", .{ arg, n + 1 }));
                n += 1;
                arg_start = i + 1;
                continue;
            }
            switch (ch) {
                '\'', '"' => quote = ch,
                '(', '[' => depth += 1,
                ')', ']' => depth -= 1,
                else => {},
            }
        }
        const replaced = try std.fmt.allocPrint(a, "FROM (SELECT {s}) AS u{s}", .{ parts.items, cur[close + 1 ..] });
        cur = try std.fmt.allocPrint(a, "{s}{s}", .{ cur[0..at], replaced });
    }
    return cur;
}

fn dropBtreeUsing(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE") or std.ascii.findIgnoreCase(sql, " INDEX ") == null) return sql;
    var cur: []const u8 = sql;
    for ([_][]const u8{ " USING btree", " USING \"btree\"" }) |word| {
        while (std.ascii.findIgnoreCasePos(cur, 0, word)) |at| {
            const end = at + word.len;
            if (end < cur.len and common.isIdentChar(cur[end])) break;
            cur = try std.fmt.allocPrint(a, "{s}{s}", .{ cur[0..at], cur[end..] });
        }
    }
    return cur;
}

pub fn rewriteStatement(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![]const u8 {
    const serial = try rewriteSerial(a, conn, sql);
    const typed = try rewriteTypes(a, serial);
    const json = try replaceWordOutsideQuotes(a, typed, "jsonb", "JSON");
    const merged = try rewriteJsonMerge(a, json);
    const unnest = try rewriteUnnestFrom(a, merged);
    const btree = try dropBtreeUsing(a, unnest);
    return nameUnnamedIndex(a, btree);
}
