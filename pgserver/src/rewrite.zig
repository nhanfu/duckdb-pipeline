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
            if (std.ascii.eqlIgnoreCase(word, "numeric") and !(i < sql.len and sql[i] == '(')) {
                try out.appendSlice(a, "DECIMAL(38,18)");
                changed = true;
                continue;
            }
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
        const alias = try unnestAlias(a, cur[close + 1 ..]);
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
                const name = if (alias.cols) |names| (if (n < names.len) names[n] else try std.fmt.allocPrint(a, "c{d}", .{n + 1})) else try std.fmt.allocPrint(a, "c{d}", .{n + 1});
                try parts.appendSlice(a, try std.fmt.allocPrint(a, "unnest({s}) AS {s}", .{ arg, name }));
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
        const replaced = if (alias.cols != null)
            try std.fmt.allocPrint(a, "FROM (SELECT {s}) AS {s}{s}", .{ parts.items, alias.name, alias.after })
        else
            try std.fmt.allocPrint(a, "FROM (SELECT {s}) AS u{s}", .{ parts.items, cur[close + 1 ..] });
        cur = try std.fmt.allocPrint(a, "{s}{s}", .{ cur[0..at], replaced });
    }
    return cur;
}

const UnnestAlias = struct {
    name: []const u8 = "",
    cols: ?[]const []const u8 = null,
    after: []const u8 = "",
};

fn unnestAlias(a: std.mem.Allocator, tail: []const u8) !UnnestAlias {
    var t = std.mem.trimStart(u8, tail, " \t\r\n");
    if (std.ascii.startsWithIgnoreCase(t, "AS ")) t = std.mem.trimStart(u8, t[3..], " \t\r\n");
    const id_end = std.mem.indexOfAny(u8, t, "( \t\r\n") orelse t.len;
    if (id_end == 0 or id_end >= t.len or t[id_end] != '(') return .{};
    const close = std.mem.indexOfScalarPos(u8, t, id_end, ')') orelse return .{};
    var names: std.ArrayList([]const u8) = .empty;
    var it = std.mem.splitScalar(u8, t[id_end + 1 .. close], ',');
    while (it.next()) |raw| {
        const nm = std.mem.trim(u8, raw, " \t\r\n\"");
        if (nm.len == 0) return .{};
        try names.append(a, nm);
    }
    return .{ .name = t[0..id_end], .cols = try names.toOwnedSlice(a), .after = t[close + 1 ..] };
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

fn regnamespaceOfCurrent(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var cur: []const u8 = sql;
    const repl = "(SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = current_schema())";
    while (std.ascii.findIgnoreCasePos(cur, 0, "current_schema::regnamespace")) |at| {
        cur = try std.fmt.allocPrint(a, "{s}{s}{s}", .{ cur[0..at], repl, cur[at + "current_schema::regnamespace".len ..] });
    }
    return cur;
}

fn anyLiteralList(a: std.mem.Allocator, body: []const u8) ![]const u8 {
    const trimmed = std.mem.trim(u8, body, " \t\r\n");
    if (trimmed.len == 0) return "[]";
    var elements: std.ArrayList([]const u8) = .empty;
    var it = std.mem.splitScalar(u8, trimmed, ',');
    var all_int = true;
    while (it.next()) |raw| {
        const el = std.mem.trim(u8, std.mem.trim(u8, raw, " \t\r\n"), "\"");
        if (el.len == 0) all_int = false;
        for (el, 0..) |ch, i| {
            if (!(std.ascii.isDigit(ch) or (i == 0 and ch == '-' and el.len > 1))) all_int = false;
        }
        try elements.append(a, el);
    }
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, "[");
    for (elements.items, 0..) |el, i| {
        if (i > 0) try out.appendSlice(a, ", ");
        if (all_int) {
            try out.appendSlice(a, el);
        } else {
            try out.append(a, '\'');
            for (el) |ch| {
                if (ch == '\'') try out.append(a, '\'');
                try out.append(a, ch);
            }
            try out.append(a, '\'');
        }
    }
    if (all_int) {
        try out.appendSlice(a, "]");
    } else {
        try out.appendSlice(a, "]::VARCHAR[]");
    }
    return out.items;
}

fn rewriteAnyLiteral(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var cur: []const u8 = sql;
    var from: usize = 0;
    while (std.ascii.findIgnoreCasePos(cur, from, "ANY")) |at| {
        var p = at + 3;
        while (p < cur.len and cur[p] == ' ') p += 1;
        if (p >= cur.len or cur[p] != '(') {
            from = at + 3;
            continue;
        }
        p += 1;
        while (p < cur.len and cur[p] == ' ') p += 1;
        if (!std.mem.startsWith(u8, cur[p..], "'{")) {
            from = at + 3;
            continue;
        }
        const body_start = p + 2;
        const close = std.mem.indexOfPos(u8, cur, body_start, "}'") orelse break;
        var end = close + 2;
        while (end < cur.len and cur[end] == ' ') end += 1;
        if (end >= cur.len or cur[end] != ')') {
            from = at + 3;
            continue;
        }
        const list = try anyLiteralList(a, cur[body_start..close]);
        cur = try std.fmt.allocPrint(a, "{s}ANY({s}){s}", .{ cur[0..at], list, cur[end + 1 ..] });
        from = at;
    }
    return cur;
}

const charMaxLengthCall = "information_schema._pg_char_max_length(information_schema._pg_truetypid(a.*, t.*), information_schema._pg_truetypmod(a.*, t.*))";

fn replaceAllIgnoreCase(a: std.mem.Allocator, sql: []const u8, needle: []const u8, repl: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (std.ascii.findIgnoreCasePos(sql, i, needle)) |at| {
        try out.appendSlice(a, sql[i..at]);
        try out.appendSlice(a, repl);
        i = at + needle.len;
    }
    try out.appendSlice(a, sql[i..]);
    return out.items;
}

pub fn alterStatements(a: std.mem.Allocator, sql: []const u8) ![]const []const u8 {
    var segments: std.ArrayList([]const u8) = .empty;
    var depth: usize = 0;
    var quote: u8 = 0;
    var start: usize = 0;
    for (sql, 0..) |ch, i| {
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        switch (ch) {
            '\'', '"' => quote = ch,
            '(' => depth += 1,
            ')' => depth -|= 1,
            ';' => if (depth == 0) {
                try segments.append(a, std.mem.trim(u8, sql[start..i], " \t\r\n"));
                start = i + 1;
            },
            else => {},
        }
    }
    try segments.append(a, std.mem.trim(u8, sql[start..], " \t\r\n"));
    var out: std.ArrayList([]const u8) = .empty;
    for (segments.items) |seg| {
        if (seg.len == 0) continue;
        try appendActions(a, &out, seg);
    }
    return out.items;
}

fn appendActions(a: std.mem.Allocator, out: *std.ArrayList([]const u8), sql: []const u8) !void {
    if (!std.ascii.startsWithIgnoreCase(sql, "ALTER TABLE ")) {
        try out.append(a, sql);
        return;
    }
    var words = std.mem.tokenizeScalar(u8, sql["ALTER TABLE ".len..], ' ');
    const table = words.next() orelse {
        try out.append(a, sql);
        return;
    };
    var parts: std.ArrayList([]const u8) = .empty;
    var depth: usize = 0;
    var quote: u8 = 0;
    var start: usize = 0;
    for (sql, 0..) |ch, i| {
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        switch (ch) {
            '\'', '"' => quote = ch,
            '(' => depth += 1,
            ')' => depth -|= 1,
            ',' => if (depth == 0 and std.ascii.startsWithIgnoreCase(std.mem.trimStart(u8, sql[i + 1 ..], " "), "ALTER ")) {
                try parts.append(a, std.mem.trim(u8, sql[start..i], " "));
                start = i + 1;
            },
            else => {},
        }
    }
    if (parts.items.len == 0) {
        try out.append(a, sql);
        return;
    }
    try parts.append(a, std.mem.trim(u8, sql[start..], " "));
    for (parts.items, 0..) |part, i| {
        if (i == 0) try out.append(a, part) else try out.append(a, try std.fmt.allocPrint(a, "ALTER TABLE {s} {s}", .{ table, part }));
    }
}

fn splitAlterActions(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const stmts = try alterStatements(a, sql);
    if (stmts.len == 1) return stmts[0];
    return std.mem.join(a, "; ", stmts);
}


fn isIdentByteOrQuote(ch: u8) bool {
    return std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '"' or ch == '.';
}

fn matchOpen(s: []const u8, close: usize) ?usize {
    var depth: usize = 0;
    var i: usize = close + 1;
    while (i > 0) {
        i -= 1;
        switch (s[i]) {
            ')' => depth += 1,
            '(' => {
                depth -= 1;
                if (depth == 0) return i;
            },
            else => {},
        }
    }
    return null;
}

fn matchClose(s: []const u8, open: usize) ?usize {
    var depth: usize = 0;
    var i: usize = open;
    while (i < s.len) : (i += 1) {
        switch (s[i]) {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if (depth == 0) return i;
            },
            else => {},
        }
    }
    return null;
}

fn castBefore(s: []const u8, end: usize) usize {
    var j = end;
    while (j > 0 and isIdentByteOrQuote(s[j - 1])) j -= 1;
    if (j >= 2 and s[j - 1] == ':' and s[j - 2] == ':') return j - 2;
    return end;
}

fn isSpace(ch: u8) bool {
    return ch == ' ' or ch == '\n' or ch == '\r' or ch == '\t';
}

fn leftAtomStart(s: []const u8, pos: usize) ?usize {
    var end = pos;
    while (end > 0 and isSpace(s[end - 1])) end -= 1;
    if (end == 0) return null;
    end = castBefore(s, end);
    while (end > 0 and isSpace(s[end - 1])) end -= 1;
    if (end == 0) return null;
    if (s[end - 1] == ')') {
        const open = matchOpen(s, end - 1) orelse return null;
        var start = open;
        while (start > 0 and isIdentByteOrQuote(s[start - 1])) start -= 1;
        return start;
    }
    var start = end;
    while (start > 0 and isIdentByteOrQuote(s[start - 1])) start -= 1;
    if (start == end) return null;
    return start;
}

fn rightAtomEnd(s: []const u8, start: usize) ?usize {
    var i = start;
    while (i < s.len and isSpace(s[i])) i += 1;
    if (i >= s.len) return null;
    if (s[i] == '(') {
        i = (matchClose(s, i) orelse return null) + 1;
    } else {
        const from = i;
        while (i < s.len and isIdentByteOrQuote(s[i])) i += 1;
        if (i == from) return null;
        if (i < s.len and s[i] == '(') i = (matchClose(s, i) orelse return null) + 1;
    }
    if (i + 2 < s.len and s[i] == ':' and s[i + 1] == ':') {
        i += 2;
        while (i < s.len and isIdentByteOrQuote(s[i])) i += 1;
    }
    return i;
}

fn concatOutsideQuotes(s: []const u8) ?usize {
    var quote: u8 = 0;
    var i: usize = 0;
    while (i + 1 < s.len) : (i += 1) {
        const ch = s[i];
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            quote = ch;
            continue;
        }
        if (ch == '|' and s[i + 1] == '|') return i;
    }
    return null;
}

fn rewriteJsonConcat(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    if (std.ascii.findIgnoreCasePos(sql, 0, "JSON") == null) return sql;
    var cur: []const u8 = sql;
    var from: usize = 0;
    var guard: usize = 0;
    while (guard < 64) : (guard += 1) {
        const rel = concatOutsideQuotes(cur[from..]) orelse break;
        const pos = from + rel;
        const left_start = leftAtomStart(cur, pos) orelse break;
        const right_end = rightAtomEnd(cur, pos + 2) orelse break;
        const left = std.mem.trim(u8, cur[left_start..pos], " \t\r\n");
        const right = std.mem.trim(u8, cur[pos + 2 .. right_end], " \t\r\n");
        if (isTextOperand(left) or isTextOperand(right)) {
            from = pos + 2;
            continue;
        }
        cur = try std.fmt.allocPrint(a, "{s}json_merge_patch({s}, {s}){s}", .{ cur[0..left_start], left, right, cur[right_end..] });
        from = 0;
    }
    return cur;
}

fn isTextOperand(s: []const u8) bool {
    if (s.len > 0 and s[0] == '\'') return true;
    return std.mem.indexOf(u8, s, "->>") != null or std.ascii.findIgnoreCasePos(s, 0, "substring(") != null;
}


fn rewriteNumNonnulls(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const needle = "num_nonnulls(";
    var cur = sql;
    while (std.ascii.findIgnoreCase(cur, needle)) |at| {
        const open = at + needle.len - 1;
        var pieces: std.ArrayList([]const u8) = .empty;
        try pieces.append(a, "(0");
        var depth: usize = 0;
        var in_str = false;
        var seg = open + 1;
        var close: usize = cur.len;
        var i = open + 1;
        while (i < cur.len) : (i += 1) {
            const ch = cur[i];
            if (in_str) {
                if (ch == '\'') in_str = false;
                continue;
            }
            switch (ch) {
                '\'' => in_str = true,
                '(' => depth += 1,
                ')' => {
                    if (depth == 0) {
                        close = i;
                        break;
                    }
                    depth -= 1;
                },
                ',' => if (depth == 0) {
                    try appendNonnullArg(a, &pieces, cur[seg..i]);
                    seg = i + 1;
                },
                else => {},
            }
        }
        if (close == cur.len) break;
        try appendNonnullArg(a, &pieces, cur[seg..close]);
        try pieces.append(a, ")");
        const repl = try std.mem.join(a, "", pieces.items);
        cur = try std.mem.concat(a, u8, &.{ cur[0..at], repl, cur[close + 1 ..] });
    }
    return cur;
}

fn appendNonnullArg(a: std.mem.Allocator, pieces: *std.ArrayList([]const u8), arg: []const u8) !void {
    const trimmed = std.mem.trim(u8, arg, " \t\r\n");
    if (trimmed.len == 0) return;
    try pieces.append(a, " + CAST((");
    try pieces.append(a, trimmed);
    try pieces.append(a, ") IS NOT NULL AS INTEGER)");
}

fn splitTop(a: std.mem.Allocator, s: []const u8) ![]const []const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    var depth: usize = 0;
    var quote: u8 = 0;
    var start: usize = 0;
    for (s, 0..) |ch, i| {
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        switch (ch) {
            '\'', '"' => quote = ch,
            '(', '[' => depth += 1,
            ')', ']' => depth -= 1,
            ',' => if (depth == 0) {
                try out.append(a, std.mem.trim(u8, s[start..i], " \t\r\n"));
                start = i + 1;
            },
            else => {},
        }
    }
    try out.append(a, std.mem.trim(u8, s[start..], " \t\r\n"));
    return out.toOwnedSlice(a);
}

pub fn orderedUpsertReturning(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const head = "INSERT INTO ";
    if (!std.ascii.startsWithIgnoreCase(sql, head)) return sql;
    const cols_open = std.mem.indexOfScalar(u8, sql, '(') orelse return sql;
    const cols_close = unnestArgsEnd(sql, cols_open) orelse return sql;
    const vals_kw = std.ascii.findIgnoreCasePos(sql, cols_close + 1, "VALUES") orelse return sql;
    if (std.mem.trim(u8, sql[cols_close + 1 .. vals_kw], " \t\r\n").len != 0) return sql;
    const conflict_at = std.ascii.findIgnoreCasePos(sql, vals_kw, " ON CONFLICT (") orelse return sql;
    const ret_at = std.ascii.findIgnoreCasePos(sql, conflict_at, " RETURNING ") orelse return sql;
    const keys_open = conflict_at + " ON CONFLICT ".len;
    const keys_close = unnestArgsEnd(sql, keys_open) orelse return sql;
    const name = std.mem.trim(u8, sql[head.len..cols_open], " ");
    const cols = sql[cols_open + 1 .. cols_close];
    const vals = std.mem.trim(u8, sql[vals_kw + "VALUES".len .. conflict_at], " \t\r\n");
    const tail = sql[conflict_at..ret_at];
    const ret = std.mem.trim(u8, sql[ret_at + " RETURNING ".len ..], " \t\r\n;");

    const col_names = try splitTop(a, cols);
    var key_pos: std.ArrayList(usize) = .empty;
    var key_names: std.ArrayList(u8) = .empty;
    var on: std.ArrayList(u8) = .empty;
    const keys = try splitTop(a, sql[keys_open + 1 .. keys_close]);
    for (keys) |k| {
        var pos: usize = col_names.len;
        for (col_names, 0..) |cn, idx| {
            if (std.mem.eql(u8, cn, k)) {
                pos = idx;
                break;
            }
        }
        if (pos == col_names.len) return sql;
        if (key_pos.items.len > 0) {
            try key_names.appendSlice(a, ", ");
            try on.appendSlice(a, " AND ");
        }
        try key_pos.append(a, pos);
        try key_names.appendSlice(a, k);
        try on.appendSlice(a, try std.fmt.allocPrint(a, "ins.{s} = src.{s}", .{ k, k }));
    }

    var rows: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    var ord: usize = 0;
    while (true) {
        while (i < vals.len and (vals[i] == ' ' or vals[i] == ',' or vals[i] == '\n' or vals[i] == '\t' or vals[i] == '\r')) i += 1;
        if (i >= vals.len) break;
        if (vals[i] != '(') return sql;
        const close = unnestArgsEnd(vals, i) orelse return sql;
        const items = try splitTop(a, vals[i + 1 .. close]);
        if (items.len != col_names.len) return sql;
        ord += 1;
        if (ord > 1) try rows.appendSlice(a, ", ");
        try rows.append(a, '(');
        for (key_pos.items, 0..) |p, n| {
            if (n > 0) try rows.appendSlice(a, ", ");
            try rows.appendSlice(a, items[p]);
        }
        try rows.appendSlice(a, try std.fmt.allocPrint(a, ", {d})", .{ord}));
        i = close + 1;
    }
    if (ord == 0) return sql;
    return std.fmt.allocPrint(a, "WITH src AS (SELECT * FROM (VALUES {s}) AS v({s}, __ord)), ins AS (INSERT INTO {s} ({s}) VALUES {s}{s} RETURNING *) SELECT {s} FROM (SELECT ins.*, src.__ord FROM ins JOIN src ON {s}) AS q ORDER BY q.__ord", .{ rows.items, key_names.items, name, cols, vals, tail, ret, on.items });
}

fn stripRowLock(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, "SELECT")) return sql;
    const lock_words = [_][]const u8{ " FOR UPDATE", " FOR NO KEY UPDATE", " FOR SHARE", " FOR KEY SHARE" };
    var best: ?usize = null;
    for (lock_words) |w| {
        if (std.ascii.findIgnoreCasePos(sql, 0, w)) |at| {
            if (best == null or at < best.?) best = at;
        }
    }
    const at = best orelse return sql;
    return a.dupe(u8, sql[0..at]);
}

fn isSkippableAccessIndex(sql: []const u8) bool {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE INDEX")) return false;
    return std.ascii.findIgnoreCase(sql, " USING GIN") != null or std.ascii.findIgnoreCase(sql, " USING GIST") != null or std.ascii.findIgnoreCase(sql, " USING HASH") != null;
}

fn rewriteLikeEscape(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < sql.len) {
        const rest = sql[i..];
        const kw_len: usize = if (std.ascii.startsWithIgnoreCase(rest, " ILIKE ")) 7 else if (std.ascii.startsWithIgnoreCase(rest, " LIKE ")) 6 else 0;
        if (kw_len == 0) {
            try out.append(a, sql[i]);
            i += 1;
            continue;
        }
        try out.appendSlice(a, sql[i .. i + kw_len]);
        i += kw_len;
        while (i < sql.len and sql[i] == ' ') : (i += 1) try out.append(a, ' ');
        if (i >= sql.len or sql[i] != '\'') continue;
        const lit_start = i;
        var j = i + 1;
        while (j < sql.len) : (j += 1) {
            if (sql[j] != '\'') continue;
            if (j + 1 < sql.len and sql[j + 1] == '\'') {
                j += 1;
                continue;
            }
            break;
        }
        if (j >= sql.len) {
            try out.appendSlice(a, sql[lit_start..]);
            break;
        }
        const lit = sql[lit_start .. j + 1];
        try out.appendSlice(a, lit);
        i = j + 1;
        const has_escape = std.ascii.startsWithIgnoreCase(sql[i..], " ESCAPE");
        if (std.mem.indexOfScalar(u8, lit, '\\') != null and !has_escape) try out.appendSlice(a, " ESCAPE '\\'");
    }
    return out.toOwnedSlice(a);
}

pub fn rewriteStatement(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![]const u8 {
    if (std.ascii.startsWithIgnoreCase(sql, "LOCK ")) return "SELECT 1 WHERE FALSE";
    if (isSkippableAccessIndex(sql)) return "SELECT 1 WHERE FALSE";
    const multi = try splitAlterActions(a, sql);
    const serial = try rewriteSerial(a, conn, multi);
    const typed = try rewriteTypes(a, serial);
    const json_word = try replaceWordOutsideQuotes(a, typed, "jsonb", "JSON");
    const json_names = try replaceAllIgnoreCase(a, json_word, "\"jsonb\"", "JSON");
    const json_fns = try replaceAllIgnoreCase(a, json_names, "jsonb_each(", "json_each(");
    const json = try replaceAllIgnoreCase(a, json_fns, "jsonb_object_agg(", "json_group_object(");
    const merged_concat = try rewriteJsonConcat(a, json);
    const merged = try rewriteJsonMerge(a, merged_concat);
    const unnest = try rewriteUnnestFrom(a, merged);
    const btree = try dropBtreeUsing(a, unnest);
    const ns = try regnamespaceOfCurrent(a, btree);
    const any = try rewriteAnyLiteral(a, ns);
    const nulls = try removeAllIgnoreCase(a, any, " NULLS NOT DISTINCT");
    const counted = try rewriteNumNonnulls(a, try rewriteLikeEscape(a, nulls));
    const empty_list = try replaceAllIgnoreCase(a, try replaceAllIgnoreCase(a, counted, "SELECT  FROM ", "SELECT 1 FROM "), "SELECT FROM ", "SELECT 1 FROM ");
    const nolock = try stripRowLock(a, empty_list);
    const partial = try dropPartialWhere(a, nolock);
    const charlen = try replaceAllIgnoreCase(a, partial, charMaxLengthCall, "CAST(NULL AS INTEGER)");
    const starred = try expandStarOverHidden(a, conn, charlen);
    return nameUnnamedIndex(a, starred);
}

fn expandStarOverHidden(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![]const u8 {
    const prefix = "SELECT * FROM ";
    if (!std.ascii.startsWithIgnoreCase(sql, prefix)) return sql;
    const rest = std.mem.trimStart(u8, sql[prefix.len..], " \t\r\n");
    const name_end = std.mem.indexOfAny(u8, rest, " \t\r\n;") orelse rest.len;
    const name = std.mem.trim(u8, rest[0..name_end], "\"");
    if (name.len == 0) return sql;
    const hidden = (try common.firstCell(a, conn, try std.fmt.allocPrint(a, "SELECT count(*)::varchar FROM duckdb_columns() WHERE table_name = '{s}' AND starts_with(column_name, '__pu_')", .{name}))) orelse return sql;
    if (std.mem.eql(u8, hidden, "0")) return sql;
    const cols = (try common.firstCell(a, conn, try std.fmt.allocPrint(a, "SELECT string_agg('\"' || column_name || '\"', ', ' ORDER BY column_index) FROM duckdb_columns() WHERE table_name = '{s}' AND NOT starts_with(column_name, '__pu_')", .{name}))) orelse return sql;
    return std.fmt.allocPrint(a, "SELECT {s}{s}", .{ cols, sql["SELECT *".len..] });
}

fn removeAllIgnoreCase(a: std.mem.Allocator, sql: []const u8, needle: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (std.ascii.findIgnoreCasePos(sql, i, needle)) |at| {
        try out.appendSlice(a, sql[i..at]);
        i = at + needle.len;
    }
    try out.appendSlice(a, sql[i..]);
    return out.items;
}

fn dropPartialWhere(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    if (std.ascii.startsWithIgnoreCase(sql, "CREATE UNIQUE INDEX ")) {
        if (!notNullOfIndexedColumn(sql)) return sql;
    } else if (!std.ascii.startsWithIgnoreCase(sql, "CREATE INDEX ")) return sql;
    const at = std.ascii.findIgnoreCasePos(sql, 0, " WHERE ") orelse return sql;
    return a.dupe(u8, sql[0..at]);
}

fn notNullOfIndexedColumn(sql: []const u8) bool {
    const where = std.ascii.findIgnoreCasePos(sql, 0, " WHERE ") orelse return false;
    const pred = std.mem.trim(u8, sql[where + " WHERE ".len ..], " ;");
    const suffix = " IS NOT NULL";
    if (pred.len <= suffix.len) return false;
    if (!std.ascii.endsWithIgnoreCase(pred, suffix)) return false;
    const col = std.mem.trim(u8, pred[0 .. pred.len - suffix.len], " ");
    if (col.len == 0 or std.mem.indexOfAny(u8, col, " ()") != null) return false;
    const open = std.mem.indexOfScalar(u8, sql[0..where], '(') orelse return false;
    const close = std.mem.lastIndexOfScalar(u8, sql[0..where], ')') orelse return false;
    if (close <= open) return false;
    var it = std.mem.tokenizeAny(u8, sql[open + 1 .. close], " ,\"");
    while (it.next()) |tok| {
        if (std.ascii.eqlIgnoreCase(tok, col)) return true;
    }
    return false;
}
