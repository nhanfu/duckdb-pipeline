const std = @import("std");

pub const Tok = struct { text: []const u8, quoted: bool, word: bool };

fn lexSql(sql: []const u8, out: []Tok) usize {
    var lx: Lexer = .{ .sql = sql };
    var n: usize = 0;
    while (n < out.len) {
        out[n] = lx.next() orelse break;
        n += 1;
    }
    return n;
}

pub const Lexer = struct {
    sql: []const u8,
    i: usize = 0,

    pub fn next(self: *Lexer) ?Tok {
        const sql = self.sql;
        var i = self.i;
        defer self.i = i;
        while (i < sql.len) {
            const ch = sql[i];
            if (std.ascii.isWhitespace(ch)) {
                i += 1;
            } else if (ch == '-' and i + 1 < sql.len and sql[i + 1] == '-') {
                while (i < sql.len and sql[i] != '\n') i += 1;
            } else if (ch == '/' and i + 1 < sql.len and sql[i + 1] == '*') {
                const e = std.mem.indexOfPos(u8, sql, i + 2, "*/") orelse sql.len;
                i = @min(sql.len, e + 2);
            } else break;
        }
        if (i >= sql.len) return null;
        const ch = sql[i];
        if (ch == '"' or ch == '\'') {
            var j = i + 1;
            while (j < sql.len) : (j += 1) {
                if (sql[j] == ch) {
                    if (j + 1 < sql.len and sql[j + 1] == ch) {
                        j += 1;
                        continue;
                    }
                    break;
                }
            }
            const t: Tok = if (ch == '"')
                .{ .text = sql[i + 1 .. @min(j, sql.len)], .quoted = true, .word = true }
            else
                .{ .text = sql[i..@min(j + 1, sql.len)], .quoted = false, .word = false };
            i = @min(j + 1, sql.len);
            return t;
        }
        if (std.ascii.isAlphanumeric(ch) or ch == '_' or ch >= 0x80) {
            var j = i;
            while (j < sql.len and (std.ascii.isAlphanumeric(sql[j]) or sql[j] == '_' or sql[j] == '$' or sql[j] >= 0x80)) j += 1;
            const t: Tok = .{ .text = sql[i..j], .quoted = false, .word = true };
            i = j;
            return t;
        }
        i += 1;
        return .{ .text = sql[i - 1 .. i], .quoted = false, .word = false };
    }
};

pub fn hasReturning(sql: []const u8) bool {
    var lx: Lexer = .{ .sql = sql };
    var depth: usize = 0;
    while (lx.next()) |t| {
        if (sym(t, "(")) depth += 1;
        if (sym(t, ")") and depth > 0) depth -= 1;
        if (depth == 0 and kw(t, "RETURNING")) return true;
    }
    return false;
}

pub fn kw(t: Tok, word: []const u8) bool {
    return t.word and !t.quoted and std.ascii.eqlIgnoreCase(t.text, word);
}

pub fn identIs(t: Tok, name: []const u8) bool {
    if (!t.word) return false;
    if (t.quoted) return std.mem.eql(u8, t.text, name);
    return std.ascii.eqlIgnoreCase(t.text, name);
}

pub fn qualifiedName(toks: []const Tok, pos: *usize) ?Tok {
    if (pos.* >= toks.len or !toks[pos.*].word) return null;
    var last = toks[pos.*];
    pos.* += 1;
    while (pos.* + 1 < toks.len and std.mem.eql(u8, toks[pos.*].text, ".") and !toks[pos.*].word and toks[pos.* + 1].word) {
        last = toks[pos.* + 1];
        pos.* += 2;
    }
    return last;
}

fn sym(t: Tok, s: []const u8) bool {
    return !t.word and std.mem.eql(u8, t.text, s);
}

fn kwAny(t: Tok, words: []const []const u8) bool {
    for (words) |w| if (kw(t, w)) return true;
    return false;
}

const table_kw = [_][]const u8{ "JOIN", "INTO", "UPDATE", "USING", "TABLE", "COPY" };
const list_kw = [_][]const u8{ "FROM", "TRUNCATE" };
const prefix_kw = [_][]const u8{ "ONLY", "LATERAL", "IF", "EXISTS", "TABLE" };
const end_kw = [_][]const u8{ "WHERE", "GROUP", "ORDER", "HAVING", "LIMIT", "OFFSET", "WINDOW", "QUALIFY", "UNION", "EXCEPT", "INTERSECT", "SET", "RETURNING", "VALUES", "SELECT", "WHEN" };
const max_depth = 64;

pub fn tableRef(sql: []const u8, name: []const u8) bool {
    var lx: Lexer = .{ .sql = sql };
    var in_list: [max_depth]bool = @splat(false);
    var depth: usize = 0;
    var want = false;
    var cand: ?Tok = null;
    var dot = false;
    while (lx.next()) |t| {
        if (cand) |cd| {
            if (dot and t.word) {
                cand = t;
                dot = false;
                continue;
            }
            if (!dot and sym(t, ".")) {
                dot = true;
                continue;
            }
            if (identIs(cd, name)) return true;
            cand = null;
            dot = false;
        }
        if (want) {
            if (kwAny(t, &prefix_kw)) continue;
            want = false;
            if (t.word) {
                cand = t;
                continue;
            }
        }
        if (sym(t, "(")) {
            depth = @min(depth + 1, max_depth - 1);
            in_list[depth] = false;
        } else if (sym(t, ")")) {
            in_list[depth] = false;
            if (depth > 0) depth -= 1;
        } else if (sym(t, ",")) {
            if (in_list[depth]) want = true;
        } else if (kwAny(t, &list_kw)) {
            want = true;
            in_list[depth] = true;
        } else if (kwAny(t, &table_kw)) {
            want = true;
        } else if (kwAny(t, &end_kw)) {
            in_list[depth] = false;
        }
    }
    if (cand) |cd| return identIs(cd, name);
    return false;
}

fn skipWords(toks: []const Tok, pos: *usize, words: []const []const u8) void {
    while (pos.* < toks.len) {
        var hit = false;
        for (words) |w| if (kw(toks[pos.*], w)) {
            hit = true;
        };
        if (!hit) return;
        pos.* += 1;
    }
}

pub fn ddlTargets(sql: []const u8, table: []const u8) bool {
    var buf: [256]Tok = undefined;
    const toks = buf[0..lexSql(sql, &buf)];
    if (toks.len < 3) return false;
    var pos: usize = 0;
    if (kw(toks[0], "ALTER") and kw(toks[1], "TABLE")) {
        pos = 2;
        skipWords(toks, &pos, &.{ "IF", "EXISTS", "ONLY" });
        const t = qualifiedName(toks, &pos) orelse return false;
        return identIs(t, table);
    }
    if (kw(toks[0], "DROP") and kw(toks[1], "TABLE")) {
        pos = 2;
        skipWords(toks, &pos, &.{ "IF", "EXISTS" });
        while (true) {
            const t = qualifiedName(toks, &pos) orelse return false;
            if (identIs(t, table)) return true;
            if (pos >= toks.len or !std.mem.eql(u8, toks[pos].text, ",") or toks[pos].word) return false;
            pos += 1;
        }
    }
    if (!kw(toks[0], "CREATE")) return false;
    pos = 1;
    skipWords(toks, &pos, &.{ "OR", "REPLACE", "UNIQUE", "TEMP", "TEMPORARY", "UNLOGGED" });
    if (pos >= toks.len) return false;
    if (kw(toks[pos], "TABLE")) {
        pos += 1;
        skipWords(toks, &pos, &.{ "IF", "NOT", "EXISTS" });
        const t = qualifiedName(toks, &pos) orelse return false;
        return identIs(t, table);
    }
    if (kw(toks[pos], "INDEX")) {
        while (pos < toks.len and !kw(toks[pos], "ON")) pos += 1;
        if (pos >= toks.len) return false;
        pos += 1;
        skipWords(toks, &pos, &.{"ONLY"});
        const t = qualifiedName(toks, &pos) orelse return false;
        return identIs(t, table);
    }
    return false;
}

pub const Ident = struct {
    name: []const u8,

    pub fn format(self: Ident, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.writeByte('"');
        for (self.name) |ch| {
            if (ch == '"') try w.writeByte('"');
            try w.writeByte(ch);
        }
        try w.writeByte('"');
    }
};

pub fn ident(name: []const u8) Ident {
    return .{ .name = name };
}
