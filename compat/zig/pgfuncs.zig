//! Postgres functions that DuckDB has no exact equivalent for, registered in the DuckDB of each
//! compat database so translated queries give Postgres's results (compat/pg/deparse.c):
//!
//! - duckpg_numeric_div(a, a_scale, b, b_scale): numeric division with Postgres's result scale.
//! - duckpg_numeric_mul(a, a_scale, b, b_scale): exact numeric product with Postgres's result scale.
//! - duckpg_numeric_text(a, scale): a numeric value written with `scale` decimals.
//! - duckpg_jsonb_norm(j): jsonb as Postgres prints it (keys sorted, duplicates dropped).
//! - duckpg_jsonb_get(j, key | index), duckpg_jsonb_get_text(j, key | index): -> and ->>.
//! - duckpg_jsonb_exists(j, key): the ? operator.
//! - duckpg_jsonb_concat(a, b): the || operator.
//! - duckpg_json_quote(s): a string as a JSON string, escaped as Postgres escapes it.
//!
//! Numeric values travel as text (DuckDB's DECIMAL text) beside their Postgres scale, because
//! Postgres keeps the scale of every value and DuckDB keeps it per column.
const std = @import("std");
const c = @import("c");

const Allocator = std.mem.Allocator;

pub const Error = error{ Invalid, DivisionByZero, OutOfMemory, TooLarge, NoFit };

// ---------------------------------------------------------------- numeric

/// A decimal value: its digits without sign or point (no leading zeros, "" for zero) and the
/// number of them that are decimals.
const Dec = struct {
    neg: bool,
    digits: []const u8,
    frac: usize,

    fn isZero(d: Dec) bool {
        return d.digits.len == 0;
    }
};

fn parseDec(a: Allocator, text: []const u8) Error!Dec {
    var s = std.mem.trim(u8, text, " ");
    var neg = false;
    if (s.len > 0 and (s[0] == '-' or s[0] == '+')) {
        neg = s[0] == '-';
        s = s[1..];
    }
    if (s.len == 0) return error.Invalid;
    var buf: std.ArrayList(u8) = .empty;
    var frac: usize = 0;
    var seen_point = false;
    for (s) |ch| {
        if (ch == '.') {
            if (seen_point) return error.Invalid;
            seen_point = true;
        } else if (ch >= '0' and ch <= '9') {
            if (buf.items.len == 0 and ch == '0') {
                if (seen_point) frac += 1;
                continue;
            }
            try buf.append(a, ch);
            if (seen_point) frac += 1;
        } else return error.Invalid;
    }
    if (buf.items.len == 0) return .{ .neg = false, .digits = "", .frac = 0 };
    return .{ .neg = neg, .digits = buf.items, .frac = frac };
}

/// The weight and first digit of `d` in Postgres's base-10000 representation.
fn nbaseHead(d: Dec) struct { weight: i64, first: u32 } {
    if (d.isZero()) return .{ .weight = 0, .first = 0 };
    const e: i64 = @as(i64, @intCast(d.digits.len)) - 1 - @as(i64, @intCast(d.frac)); // exponent of the leading digit
    const w = @divFloor(e, 4);
    const n: usize = @intCast(e - w * 4 + 1); // decimal digits of the leading base-10000 digit
    var first: u32 = 0;
    for (0..n) |i| first = first * 10 + (if (i < d.digits.len) d.digits[i] - '0' else 0);
    return .{ .weight = w, .first = first };
}

/// `digits` (a decimal digit string) times 10^`zeros`, as an integer; error.TooLarge past u512.
fn toInt(digits: []const u8, zeros: usize) Error!u512 {
    var v: u512 = 0;
    for (digits) |ch| {
        v = std.math.mul(u512, v, 10) catch return error.TooLarge;
        v = std.math.add(u512, v, ch - '0') catch return error.TooLarge;
    }
    for (0..zeros) |_| v = std.math.mul(u512, v, 10) catch return error.TooLarge;
    return v;
}

/// Writes |`q_digits`| with `scale` decimals and the sign, as numeric_out does.
fn formatDec(a: Allocator, neg: bool, q_digits: []const u8, scale: usize) Error![]u8 {
    var start: usize = 0;
    while (start < q_digits.len and q_digits[start] == '0') start += 1;
    const d = q_digits[start..];
    const zero = d.len == 0;
    var out: std.ArrayList(u8) = .empty;
    if (neg and !zero) try out.append(a, '-');
    if (d.len > scale) {
        try out.appendSlice(a, d[0 .. d.len - scale]);
    } else try out.append(a, '0');
    if (scale > 0) {
        try out.append(a, '.');
        if (d.len < scale) try out.appendNTimes(a, '0', scale - d.len);
        try out.appendSlice(a, if (d.len > scale) d[d.len - scale ..] else d);
    }
    return out.items;
}

/// Postgres's numeric division (numeric_div): the result scale is select_div_scale's, and the
/// quotient is rounded half away from zero at that scale.
pub fn numericDiv(a: Allocator, x_text: []const u8, x_scale: i64, y_text: []const u8, y_scale: i64) Error![]u8 {
    const x = try parseDec(a, x_text);
    const y = try parseDec(a, y_text);
    if (y.isZero()) return error.DivisionByZero;
    const hx = nbaseHead(x);
    const hy = nbaseHead(y);
    var qweight = hx.weight - hy.weight;
    if (hx.first <= hy.first) qweight -= 1;
    var rscale: i64 = 16 - qweight * 4;
    rscale = @max(rscale, x_scale);
    rscale = @max(rscale, y_scale);
    rscale = @max(rscale, 0);
    rscale = @min(rscale, 1000);
    const rs: usize = @intCast(rscale);
    // |x| / |y| = (X / 10^fx) / (Y / 10^fy) = X * 10^fy / (Y * 10^fx); times 10^rs for the scale.
    const den = try toInt(y.digits, x.frac);
    var rem: u512 = 0;
    var q: std.ArrayList(u8) = .empty;
    const total = x.digits.len + y.frac + rs;
    for (0..total) |i| {
        const dig: u512 = if (i < x.digits.len) x.digits[i] - '0' else 0;
        rem = std.math.mul(u512, rem, 10) catch return error.TooLarge;
        rem += dig;
        const qd: u8 = @intCast(rem / den);
        rem = rem % den;
        try q.append(a, '0' + qd);
    }
    if (q.items.len == 0) try q.append(a, '0');
    // Round half away from zero.
    if (rem * 2 >= den and rem != 0) {
        var i = q.items.len;
        var carry = true;
        while (carry and i > 0) {
            i -= 1;
            if (q.items[i] == '9') {
                q.items[i] = '0';
            } else {
                q.items[i] += 1;
                carry = false;
            }
        }
        if (carry) try q.insert(a, 0, '1');
    }
    return formatDec(a, x.neg != y.neg, q.items, rs);
}

/// Postgres's numeric multiplication (numeric_mul): the exact product, written with the sum of
/// the operands' scales as its scale.
pub fn numericMul(a: Allocator, x_text: []const u8, x_scale: i64, y_text: []const u8, y_scale: i64) Error![]u8 {
    const x = try parseDec(a, x_text);
    const y = try parseDec(a, y_text);
    const prod = try a.alloc(u32, x.digits.len + y.digits.len);
    @memset(prod, 0);
    // Schoolbook: digit i of x times digit j of y lands at i + j + 1 (most significant first).
    var i = x.digits.len;
    while (i > 0) {
        i -= 1;
        var j = y.digits.len;
        while (j > 0) {
            j -= 1;
            prod[i + j + 1] += @as(u32, x.digits[i] - '0') * @as(u32, y.digits[j] - '0');
        }
    }
    var k = prod.len;
    var carry: u32 = 0;
    while (k > 0) {
        k -= 1;
        const v = prod[k] + carry;
        prod[k] = v % 10;
        carry = v / 10;
    }
    const digits = try a.alloc(u8, prod.len);
    for (prod, 0..) |d, n| digits[n] = '0' + @as(u8, @intCast(d));
    const neg = x.neg != y.neg;
    var exact: std.ArrayList(u8) = .empty;
    try exact.appendSlice(a, try formatDec(a, neg, digits, x.frac + y.frac));
    return numericText(a, exact.items, @max(x_scale, 0) + @max(y_scale, 0));
}

/// `text` (an exact decimal) written with exactly `scale` decimals; digits past the scale are
/// rounded half away from zero.
pub fn numericText(a: Allocator, text: []const u8, scale: i64) Error![]u8 {
    const d = try parseDec(a, text);
    const s: usize = @intCast(@max(scale, 0));
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(a, d.digits);
    if (d.frac < s) {
        try q.appendNTimes(a, '0', s - d.frac);
    } else if (d.frac > s) {
        const cut = d.frac - s;
        if (cut > q.items.len) return formatDec(a, d.neg, "", s);
        const round_up = q.items[q.items.len - cut] >= '5';
        q.shrinkRetainingCapacity(q.items.len - cut);
        if (round_up) {
            var i = q.items.len;
            var carry = true;
            while (carry and i > 0) {
                i -= 1;
                if (q.items[i] == '9') q.items[i] = '0' else {
                    q.items[i] += 1;
                    carry = false;
                }
            }
            if (carry) try q.insert(a, 0, '1');
        }
    }
    return formatDec(a, d.neg, q.items, s);
}

/// Postgres's numeric text of a float as printf's %g writes it (float8_numeric reads that text
/// with numeric_in): no exponent, and a scale of the mantissa's decimals less the exponent,
/// "1.5e-05" is 0.000015.
pub fn numericFromG(a: Allocator, text: []const u8) Error![]u8 {
    const t = std.mem.trim(u8, text, " ");
    if (std.ascii.eqlIgnoreCase(t, "nan") or std.ascii.eqlIgnoreCase(t, "-nan")) return a.dupe(u8, "NaN");
    if (std.ascii.eqlIgnoreCase(t, "inf") or std.ascii.eqlIgnoreCase(t, "+inf") or std.ascii.eqlIgnoreCase(t, "infinity")) return a.dupe(u8, "Infinity");
    if (std.ascii.eqlIgnoreCase(t, "-inf") or std.ascii.eqlIgnoreCase(t, "-infinity")) return a.dupe(u8, "-Infinity");
    const e_at = std.mem.indexOfAny(u8, t, "eE");
    const mant = if (e_at) |i| t[0..i] else t;
    const exp: i64 = if (e_at) |i| std.fmt.parseInt(i64, t[i + 1 ..], 10) catch return error.Invalid else 0;
    if (exp > 1000 or exp < -1000) return error.Invalid;
    const d = try parseDec(a, mant);
    const scale: i64 = @as(i64, @intCast(d.frac)) - exp;
    if (scale >= 0) return formatDec(a, d.neg, d.digits, @intCast(scale));
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(a, d.digits);
    try q.appendNTimes(a, '0', @intCast(-scale));
    return formatDec(a, d.neg, q.items, 0);
}

/// Whether numeric text fits DECIMAL(38,18) without losing a digit: at most 20 digits before
/// the point and no digit but 0 past the 18th decimal. NaN and infinities do not fit.
pub fn numericFits(text: []const u8) bool {
    var s = std.mem.trim(u8, text, " ");
    if (s.len > 0 and (s[0] == '-' or s[0] == '+')) s = s[1..];
    if (s.len == 0) return false;
    const point = std.mem.indexOfScalar(u8, s, '.') orelse s.len;
    var int = s[0..point];
    while (int.len > 0 and int[0] == '0') int = int[1..];
    if (int.len > 20) return false;
    for (s[0..point]) |ch| if (ch < '0' or ch > '9') return false;
    if (point == s.len) return point > 0;
    const frac = s[point + 1 ..];
    for (frac, 0..) |ch, i| {
        if (ch < '0' or ch > '9') return false;
        if (i >= 18 and ch != '0') return false;
    }
    return point > 0 or frac.len > 0;
}

// ---------------------------------------------------------------- jsonb

const Value = union(enum) {
    null,
    bool: bool,
    number: []const u8, // numeric text, as numeric_out prints it
    string: []const u8, // decoded
    array: []Value,
    object: []Pair,
};

const Pair = struct { key: []const u8, value: Value };

const Parser = struct {
    a: Allocator,
    s: []const u8,
    i: usize = 0,

    fn ws(p: *Parser) void {
        while (p.i < p.s.len and (p.s[p.i] == ' ' or p.s[p.i] == '\t' or p.s[p.i] == '\n' or p.s[p.i] == '\r')) p.i += 1;
    }

    fn lit(p: *Parser, word: []const u8) bool {
        if (std.mem.startsWith(u8, p.s[p.i..], word)) {
            p.i += word.len;
            return true;
        }
        return false;
    }

    fn value(p: *Parser, depth: usize) Error!Value {
        if (depth > 1000) return error.TooLarge;
        p.ws();
        if (p.i >= p.s.len) return error.Invalid;
        switch (p.s[p.i]) {
            '{' => {
                p.i += 1;
                var pairs: std.ArrayList(Pair) = .empty;
                p.ws();
                if (p.i < p.s.len and p.s[p.i] == '}') {
                    p.i += 1;
                    return .{ .object = try uniqueSorted(p.a, pairs.items) };
                }
                while (true) {
                    p.ws();
                    if (p.i >= p.s.len or p.s[p.i] != '"') return error.Invalid;
                    const k = try p.string();
                    p.ws();
                    if (p.i >= p.s.len or p.s[p.i] != ':') return error.Invalid;
                    p.i += 1;
                    const v = try p.value(depth + 1);
                    try pairs.append(p.a, .{ .key = k, .value = v });
                    p.ws();
                    if (p.i >= p.s.len) return error.Invalid;
                    if (p.s[p.i] == ',') {
                        p.i += 1;
                        continue;
                    }
                    if (p.s[p.i] == '}') {
                        p.i += 1;
                        return .{ .object = try uniqueSorted(p.a, pairs.items) };
                    }
                    return error.Invalid;
                }
            },
            '[' => {
                p.i += 1;
                var items: std.ArrayList(Value) = .empty;
                p.ws();
                if (p.i < p.s.len and p.s[p.i] == ']') {
                    p.i += 1;
                    return .{ .array = items.items };
                }
                while (true) {
                    try items.append(p.a, try p.value(depth + 1));
                    p.ws();
                    if (p.i >= p.s.len) return error.Invalid;
                    if (p.s[p.i] == ',') {
                        p.i += 1;
                        continue;
                    }
                    if (p.s[p.i] == ']') {
                        p.i += 1;
                        return .{ .array = items.items };
                    }
                    return error.Invalid;
                }
            },
            '"' => return .{ .string = try p.string() },
            't' => if (p.lit("true")) return .{ .bool = true } else return error.Invalid,
            'f' => if (p.lit("false")) return .{ .bool = false } else return error.Invalid,
            'n' => if (p.lit("null")) return .null else return error.Invalid,
            else => return .{ .number = try p.number() },
        }
    }

    fn hex4(p: *Parser) Error!u21 {
        if (p.i + 4 > p.s.len) return error.Invalid;
        const v = std.fmt.parseInt(u21, p.s[p.i .. p.i + 4], 16) catch return error.Invalid;
        p.i += 4;
        return v;
    }

    fn string(p: *Parser) Error![]const u8 {
        p.i += 1; // the opening quote
        var out: std.ArrayList(u8) = .empty;
        while (true) {
            if (p.i >= p.s.len) return error.Invalid;
            const ch = p.s[p.i];
            p.i += 1;
            switch (ch) {
                '"' => return out.items,
                '\\' => {
                    if (p.i >= p.s.len) return error.Invalid;
                    const e = p.s[p.i];
                    p.i += 1;
                    switch (e) {
                        '"', '\\', '/' => try out.append(p.a, e),
                        'b' => try out.append(p.a, 8),
                        'f' => try out.append(p.a, 12),
                        'n' => try out.append(p.a, '\n'),
                        'r' => try out.append(p.a, '\r'),
                        't' => try out.append(p.a, '\t'),
                        'u' => {
                            var cp = try p.hex4();
                            if (cp >= 0xD800 and cp <= 0xDBFF) {
                                if (p.i + 2 > p.s.len or p.s[p.i] != '\\' or p.s[p.i + 1] != 'u') return error.Invalid;
                                p.i += 2;
                                const lo = try p.hex4();
                                if (lo < 0xDC00 or lo > 0xDFFF) return error.Invalid;
                                cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                            } else if (cp >= 0xDC00 and cp <= 0xDFFF) return error.Invalid;
                            if (cp == 0) return error.Invalid; // jsonb cannot hold \u0000
                            var b: [4]u8 = undefined;
                            const n = std.unicode.utf8Encode(cp, &b) catch return error.Invalid;
                            try out.appendSlice(p.a, b[0..n]);
                        },
                        else => return error.Invalid,
                    }
                },
                else => {
                    if (ch < 0x20) return error.Invalid;
                    try out.append(p.a, ch);
                },
            }
        }
    }

    /// A JSON number, as numeric_in reads it and numeric_out prints it.
    fn number(p: *Parser) Error![]const u8 {
        var neg = false;
        if (p.i < p.s.len and p.s[p.i] == '-') {
            neg = true;
            p.i += 1;
        }
        const int_start = p.i;
        while (p.i < p.s.len and std.ascii.isDigit(p.s[p.i])) p.i += 1;
        const int_part = p.s[int_start..p.i];
        if (int_part.len == 0 or (int_part.len > 1 and int_part[0] == '0')) return error.Invalid;
        var frac_part: []const u8 = "";
        if (p.i < p.s.len and p.s[p.i] == '.') {
            p.i += 1;
            const fs = p.i;
            while (p.i < p.s.len and std.ascii.isDigit(p.s[p.i])) p.i += 1;
            frac_part = p.s[fs..p.i];
            if (frac_part.len == 0) return error.Invalid;
        }
        var exp: i64 = 0;
        if (p.i < p.s.len and (p.s[p.i] == 'e' or p.s[p.i] == 'E')) {
            p.i += 1;
            const es = p.i;
            if (p.i < p.s.len and (p.s[p.i] == '+' or p.s[p.i] == '-')) p.i += 1;
            while (p.i < p.s.len and std.ascii.isDigit(p.s[p.i])) p.i += 1;
            exp = std.fmt.parseInt(i64, p.s[es..p.i], 10) catch return error.Invalid;
            if (exp > 1000 or exp < -1000) return error.TooLarge;
        }
        // value = 0.<int frac> * 10^(len(int) + exp); dscale = max(0, len(frac) - exp).
        var digits: std.ArrayList(u8) = .empty;
        try digits.appendSlice(p.a, int_part);
        try digits.appendSlice(p.a, frac_part);
        const point: i64 = @as(i64, @intCast(int_part.len)) + exp;
        const dscale: usize = @intCast(@max(@as(i64, @intCast(frac_part.len)) - exp, 0));
        // Digits of value * 10^dscale.
        var q: std.ArrayList(u8) = .empty;
        const want: i64 = point + @as(i64, @intCast(dscale)); // digits needed from the start
        if (want <= 0) {
            try q.append(p.a, '0');
        } else {
            const w: usize = @intCast(want);
            if (w <= digits.items.len) try q.appendSlice(p.a, digits.items[0..w]) else {
                try q.appendSlice(p.a, digits.items);
                try q.appendNTimes(p.a, '0', w - digits.items.len);
            }
        }
        return formatDec(p.a, neg, q.items, dscale);
    }
};

fn keyLess(_: void, x: Pair, y: Pair) bool {
    if (x.key.len != y.key.len) return x.key.len < y.key.len;
    return std.mem.order(u8, x.key, y.key) == .lt;
}

/// The pairs in jsonb's key order (shorter keys first, then by bytes), the last of equal keys kept.
fn uniqueSorted(a: Allocator, pairs: []Pair) Error![]Pair {
    std.mem.sort(Pair, pairs, {}, keyLess); // stable: equal keys keep their order
    var out: std.ArrayList(Pair) = .empty;
    for (pairs) |pr| {
        if (out.items.len > 0 and std.mem.eql(u8, out.items[out.items.len - 1].key, pr.key)) {
            out.items[out.items.len - 1] = pr;
        } else try out.append(a, pr);
    }
    return out.items;
}

fn parse(a: Allocator, text: []const u8) Error!Value {
    var p: Parser = .{ .a = a, .s = text };
    const v = try p.value(0);
    p.ws();
    if (p.i != text.len) return error.Invalid;
    return v;
}

fn writeString(a: Allocator, out: *std.ArrayList(u8), s: []const u8) Error!void {
    try out.append(a, '"');
    for (s) |ch| switch (ch) {
        8 => try out.appendSlice(a, "\\b"),
        12 => try out.appendSlice(a, "\\f"),
        '\n' => try out.appendSlice(a, "\\n"),
        '\r' => try out.appendSlice(a, "\\r"),
        '\t' => try out.appendSlice(a, "\\t"),
        '"' => try out.appendSlice(a, "\\\""),
        '\\' => try out.appendSlice(a, "\\\\"),
        else => if (ch < 0x20) {
            var b: [6]u8 = undefined;
            try out.appendSlice(a, std.fmt.bufPrint(&b, "\\u{x:0>4}", .{ch}) catch unreachable);
        } else try out.append(a, ch),
    };
    try out.append(a, '"');
}

fn write(a: Allocator, out: *std.ArrayList(u8), v: Value) Error!void {
    switch (v) {
        .null => try out.appendSlice(a, "null"),
        .bool => |b| try out.appendSlice(a, if (b) "true" else "false"),
        .number => |n| try out.appendSlice(a, n),
        .string => |s| try writeString(a, out, s),
        .array => |items| {
            try out.append(a, '[');
            for (items, 0..) |it, i| {
                if (i > 0) try out.appendSlice(a, ", ");
                try write(a, out, it);
            }
            try out.append(a, ']');
        },
        .object => |pairs| {
            try out.append(a, '{');
            for (pairs, 0..) |pr, i| {
                if (i > 0) try out.appendSlice(a, ", ");
                try writeString(a, out, pr.key);
                try out.appendSlice(a, ": ");
                try write(a, out, pr.value);
            }
            try out.append(a, '}');
        },
    }
}

fn toText(a: Allocator, v: Value) Error![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try write(a, &out, v);
    return out.items;
}

pub fn jsonbNorm(a: Allocator, s: []const u8) Error![]u8 {
    return toText(a, try parse(a, s));
}

pub const Key = union(enum) { name: []const u8, index: i64 };

fn get(v: Value, key: Key) ?Value {
    switch (key) {
        .name => |k| switch (v) {
            .object => |pairs| for (pairs) |pr| {
                if (std.mem.eql(u8, pr.key, k)) return pr.value;
            },
            else => {},
        },
        .index => |idx| switch (v) {
            .array => |items| {
                const n: i64 = @intCast(items.len);
                const i = if (idx < 0) n + idx else idx;
                if (i >= 0 and i < n) return items[@intCast(i)];
            },
            .object => {},
            // Postgres keeps a scalar as a one-element array: '"x"'::jsonb ->> 0 is x.
            else => if (idx == 0 or idx == -1) return v,
        },
    }
    return null;
}

/// The -> operator: the value under `key`, or null when there is none.
pub fn jsonbGet(a: Allocator, s: []const u8, key: Key) Error!?[]u8 {
    const v = get(try parse(a, s), key) orelse return null;
    return try toText(a, v);
}

/// The ->> operator: as ->, but a string comes back unquoted and a JSON null as SQL NULL.
pub fn jsonbGetText(a: Allocator, s: []const u8, key: Key) Error!?[]u8 {
    const v = get(try parse(a, s), key) orelse return null;
    return switch (v) {
        .null => null,
        .string => |str| try a.dupe(u8, str),
        else => try toText(a, v),
    };
}

/// The ? operator: `key` is a key of the object, a string of the array, or the string itself.
pub fn jsonbExists(a: Allocator, s: []const u8, key: []const u8) Error!bool {
    const v = try parse(a, s);
    switch (v) {
        .object => |pairs| for (pairs) |pr| {
            if (std.mem.eql(u8, pr.key, key)) return true;
        },
        .array => |items| for (items) |it| switch (it) {
            .string => |str| if (std.mem.eql(u8, str, key)) return true,
            else => {},
        },
        .string => |str| return std.mem.eql(u8, str, key),
        else => {},
    }
    return false;
}

/// The || operator: two objects merge (the right one wins); anything else concatenates as arrays.
pub fn jsonbConcat(a: Allocator, x_text: []const u8, y_text: []const u8) Error![]u8 {
    const x = try parse(a, x_text);
    const y = try parse(a, y_text);
    if (x == .object and y == .object) {
        var pairs: std.ArrayList(Pair) = .empty;
        try pairs.appendSlice(a, x.object);
        try pairs.appendSlice(a, y.object);
        return toText(a, .{ .object = try uniqueSorted(a, pairs.items) });
    }
    var items: std.ArrayList(Value) = .empty;
    if (x == .array) try items.appendSlice(a, x.array) else try items.append(a, x);
    if (y == .array) try items.appendSlice(a, y.array) else try items.append(a, y);
    return toText(a, .{ .array = items.items });
}

pub fn jsonQuote(a: Allocator, s: []const u8) Error![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try writeString(a, &out, s);
    return out.items;
}

// ---------------------------------------------------------------- DuckDB glue

const Arg = union(enum) { str: []const u8, int: i64, null };

fn argAt(chunk: c.duckdb_data_chunk, col: usize, row: usize, int: bool) Arg {
    const vec = c.duckdb_data_chunk_get_vector(chunk, col);
    const valid = c.duckdb_vector_get_validity(vec);
    if (valid != null and !c.duckdb_validity_row_is_valid(valid, row)) return .null;
    if (int) {
        const data: [*]const i64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(vec)));
        return .{ .int = data[row] };
    }
    const data: [*]c.duckdb_string_t = @ptrCast(@alignCast(c.duckdb_vector_get_data(vec)));
    const len = c.duckdb_string_t_length(data[row]);
    const ptr = c.duckdb_string_t_data(&data[row]);
    return .{ .str = ptr[0..len] };
}

const Result = union(enum) { str: []const u8, boolean: bool, null };

const Impl = *const fn (Allocator, []const Arg) Error!Result;

fn errorText(e: Error) [:0]const u8 {
    return switch (e) {
        error.DivisionByZero => "division by zero",
        error.Invalid => "invalid input syntax for type json or numeric",
        error.TooLarge => "value out of range",
        error.OutOfMemory => "out of memory",
        error.NoFit => "duckpg: numeric value does not fit DECIMAL(38,18)",
    };
}

fn run(comptime impl: Impl, comptime ints: []const bool, comptime _: bool) c.duckdb_scalar_function_t {
    return struct {
        fn f(info: c.duckdb_function_info, input: c.duckdb_data_chunk, output: c.duckdb_vector) callconv(.c) void {
            const n = c.duckdb_data_chunk_get_size(input);
            var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
            defer arena.deinit();
            for (0..n) |row| {
                _ = arena.reset(.retain_capacity);
                var args: [ints.len]Arg = undefined;
                var any_null = false;
                inline for (ints, 0..) |is_int, col| {
                    args[col] = argAt(input, col, row, is_int);
                    if (args[col] == .null) any_null = true;
                }
                const r: Result = if (any_null) .null else impl(arena.allocator(), &args) catch |e| {
                    c.duckdb_scalar_function_set_error(info, errorText(e).ptr);
                    return;
                };
                switch (r) {
                    .null => {
                        c.duckdb_vector_ensure_validity_writable(output);
                        c.duckdb_validity_set_row_invalid(c.duckdb_vector_get_validity(output), row);
                    },
                    .str => |s| c.duckdb_vector_assign_string_element_len(output, row, s.ptr, s.len),
                    .boolean => |b| {
                        const data: [*]bool = @ptrCast(@alignCast(c.duckdb_vector_get_data(output)));
                        data[row] = b;
                    },
                }
            }
        }
    }.f;
}

fn divImpl(a: Allocator, args: []const Arg) Error!Result {
    return .{ .str = try numericDiv(a, args[0].str, args[1].int, args[2].str, args[3].int) };
}
fn mulImpl(a: Allocator, args: []const Arg) Error!Result {
    return .{ .str = try numericMul(a, args[0].str, args[1].int, args[2].str, args[3].int) };
}
fn textImpl(a: Allocator, args: []const Arg) Error!Result {
    return .{ .str = try numericText(a, args[0].str, args[1].int) };
}
fn fromGImpl(a: Allocator, args: []const Arg) Error!Result {
    return .{ .str = try numericFromG(a, args[0].str) };
}
fn fitImpl(_: Allocator, args: []const Arg) Error!Result {
    if (!numericFits(args[0].str)) return error.NoFit;
    return .{ .str = args[0].str };
}
fn normImpl(a: Allocator, args: []const Arg) Error!Result {
    return .{ .str = try jsonbNorm(a, args[0].str) };
}
fn optional(r: ?[]u8) Result {
    return if (r) |s| .{ .str = s } else .null;
}
fn getImpl(a: Allocator, args: []const Arg) Error!Result {
    return optional(try jsonbGet(a, args[0].str, .{ .name = args[1].str }));
}
fn getIdxImpl(a: Allocator, args: []const Arg) Error!Result {
    return optional(try jsonbGet(a, args[0].str, .{ .index = args[1].int }));
}
fn getTextImpl(a: Allocator, args: []const Arg) Error!Result {
    return optional(try jsonbGetText(a, args[0].str, .{ .name = args[1].str }));
}
fn getTextIdxImpl(a: Allocator, args: []const Arg) Error!Result {
    return optional(try jsonbGetText(a, args[0].str, .{ .index = args[1].int }));
}
fn existsImpl(a: Allocator, args: []const Arg) Error!Result {
    return .{ .boolean = try jsonbExists(a, args[0].str, args[1].str) };
}
fn concatImpl(a: Allocator, args: []const Arg) Error!Result {
    return .{ .str = try jsonbConcat(a, args[0].str, args[1].str) };
}
fn quoteImpl(a: Allocator, args: []const Arg) Error!Result {
    return .{ .str = try jsonQuote(a, args[0].str) };
}

fn register(conn: c.duckdb_connection, name: [:0]const u8, comptime ints: []const bool, ret: c.duckdb_type, f: c.duckdb_scalar_function_t) bool {
    var fun = c.duckdb_create_scalar_function();
    defer c.duckdb_destroy_scalar_function(&fun);
    c.duckdb_scalar_function_set_name(fun, name.ptr);
    inline for (ints) |is_int| {
        var t = c.duckdb_create_logical_type(if (is_int) c.DUCKDB_TYPE_BIGINT else c.DUCKDB_TYPE_VARCHAR);
        defer c.duckdb_destroy_logical_type(&t);
        c.duckdb_scalar_function_add_parameter(fun, t);
    }
    var out_t = c.duckdb_create_logical_type(ret);
    defer c.duckdb_destroy_logical_type(&out_t);
    c.duckdb_scalar_function_set_return_type(fun, out_t);
    c.duckdb_scalar_function_set_special_handling(fun);
    c.duckdb_scalar_function_set_function(fun, f);
    return c.duckdb_register_scalar_function(conn, fun) == c.DuckDBSuccess;
}

const S = false;
const I = true;

/// Registers the functions on `conn`; they are then visible to every connection of the database.
pub fn registerAll(conn: c.duckdb_connection) bool {
    const V = c.DUCKDB_TYPE_VARCHAR;
    return register(conn, "duckpg_numeric_div", &.{ S, I, S, I }, V, run(divImpl, &.{ S, I, S, I }, false)) and
        register(conn, "duckpg_numeric_mul", &.{ S, I, S, I }, V, run(mulImpl, &.{ S, I, S, I }, false)) and
        register(conn, "duckpg_numeric_text", &.{ S, I }, V, run(textImpl, &.{ S, I }, false)) and
        register(conn, "duckpg_numeric_from_g", &.{S}, V, run(fromGImpl, &.{S}, false)) and
        register(conn, "duckpg_numeric_fit", &.{S}, V, run(fitImpl, &.{S}, false)) and
        register(conn, "duckpg_jsonb_norm", &.{S}, V, run(normImpl, &.{S}, false)) and
        register(conn, "duckpg_jsonb_get", &.{ S, S }, V, run(getImpl, &.{ S, S }, false)) and
        register(conn, "duckpg_jsonb_get_idx", &.{ S, I }, V, run(getIdxImpl, &.{ S, I }, false)) and
        register(conn, "duckpg_jsonb_get_text", &.{ S, S }, V, run(getTextImpl, &.{ S, S }, false)) and
        register(conn, "duckpg_jsonb_get_text_idx", &.{ S, I }, V, run(getTextIdxImpl, &.{ S, I }, false)) and
        register(conn, "duckpg_jsonb_exists", &.{ S, S }, c.DUCKDB_TYPE_BOOLEAN, run(existsImpl, &.{ S, S }, true)) and
        register(conn, "duckpg_jsonb_concat", &.{ S, S }, V, run(concatImpl, &.{ S, S }, false)) and
        register(conn, "duckpg_json_quote", &.{S}, V, run(quoteImpl, &.{S}, false));
}

// ---------------------------------------------------------------- tests

fn expectFromG(x: []const u8, want: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectEqualStrings(want, try numericFromG(arena.allocator(), x));
}

test "numericFromG gives float8_numeric's text" {
    try expectFromG("1e-05", "0.00001");
    try expectFromG("1.5e-05", "0.000015");
    try expectFromG("-2.5e+20", "-250000000000000000000");
    try expectFromG("1e+20", "100000000000000000000");
    try expectFromG("123.456", "123.456");
    try expectFromG("0.3", "0.3");
    try expectFromG("-0", "0");
    try expectFromG("0", "0");
    try expectFromG("nan", "NaN");
    try expectFromG("-inf", "-Infinity");
}

test "numericFits says what DECIMAL(38,18) holds exactly" {
    try std.testing.expect(numericFits("0.123456789012345678"));
    try std.testing.expect(numericFits("0.1234567890123456780000"));
    try std.testing.expect(!numericFits("0.1234567890123456789"));
    try std.testing.expect(numericFits("-12345678901234567890.5"));
    try std.testing.expect(!numericFits("123456789012345678901"));
    try std.testing.expect(numericFits("000123"));
    try std.testing.expect(!numericFits("NaN"));
    try std.testing.expect(!numericFits("Infinity"));
    try std.testing.expect(numericFits("5"));
}

fn expectMul(x: []const u8, xs: i64, y: []const u8, ys: i64, want: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectEqualStrings(want, try numericMul(arena.allocator(), x, xs, y, ys));
}

test "numericMul is exact and has the sum of the scales" {
    try expectMul("12.34567890123", 11, "7.4333", 4, "91.769134976512959");
    try expectMul("1.50", 2, "2.5", 1, "3.750");
    try expectMul("-0.001", 3, "0.001", 3, "-0.000001");
    try expectMul("0", 0, "-5.5", 1, "0.0");
    try expectMul("99999999999999999999.99", 2, "99999999999999999999.99", 2, "9999999999999999999998000000000000000000.0001");
    try expectMul("1.5", 1, "2", 0, "3.0");
}

fn expectDiv(x: []const u8, xs: i64, y: []const u8, ys: i64, want: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectEqualStrings(want, try numericDiv(arena.allocator(), x, xs, y, ys));
}

test "numeric division gives Postgres's scale and rounding" {
    try expectDiv("7.00", 2, "3.00", 2, "2.3333333333333333");
    try expectDiv("1", 0, "3", 0, "0.33333333333333333333");
    try expectDiv("10.0", 1, "4", 0, "2.5000000000000000");
    try expectDiv("100", 0, "7", 0, "14.2857142857142857");
    try expectDiv("0.001", 3, "3", 0, "0.00033333333333333333");
    try expectDiv("12345678901234567890.5", 1, "3.1", 1, "3982477064914376738.9");
    try expectDiv("3", 0, "3", 0, "1.00000000000000000000");
    try expectDiv("0.00", 2, "-7", 0, "0.00000000000000000000");
    try expectDiv("10.50", 2, "1.000000", 6, "10.5000000000000000");
    try expectDiv("99999.99", 2, "0.333333", 6, "300000.270000270000");
    try expectDiv("24501.833333", 6, "3", 0, "8167.2777776666666667");
    try expectDiv("-10.50", 2, "3", 0, "-3.5000000000000000");
    try expectDiv("2", 0, "3", 0, "0.66666666666666666667");
    // Text with more decimals than the scale (a DECIMAL(38,18) column) divides by its value.
    try expectDiv("1.500000000000000000", 1, "3", 0, "0.50000000000000000000");
}

test "jsonb text is Postgres's" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("{\"a\": [1, \"x\", null], \"b\": 1.50, \"aa\": {\"z\": true}}", try jsonbNorm(a, "{\"b\": 1.50, \"a\": [1, \"x\", null], \"aa\": {\"z\": true}}"));
    try std.testing.expectEqualStrings("{\"n\": 100, \"s\": \"\xc3\xa0/\"}", try jsonbNorm(a, "{\"n\": 1e2, \"s\": \"\\u00e0\\/\"}"));
    try std.testing.expectEqualStrings("{\"a\": 2}", try jsonbNorm(a, "{\"a\":1,\"a\":2}"));
    try std.testing.expectEqualStrings("[0.0015, 15.0, 0, -1, 0.00]", try jsonbNorm(a, "[1.5E-3,1.50e1,-0,-1,-0.00]"));
    try std.testing.expectEqualStrings("\"a\\u0001\\n\"", try jsonbNorm(a, "\"a\\u0001\\n\""));
    try std.testing.expectEqualStrings("{\"en_US\": null, \"fr_FR\": \"Bureau\", \"vi_VN\": \"B\"}", try jsonbConcat(a, "{\"vi_VN\": \"B\", \"en_US\": \"D\"}", "{\"fr_FR\": \"Bureau\", \"en_US\": null}"));
    try std.testing.expectEqualStrings("[{\"a\": 1}, 2]", try jsonbConcat(a, "{\"a\":1}", "[2]"));
    try std.testing.expectEqualStrings("Desk", (try jsonbGetText(a, "{\"en_US\": \"Desk\"}", .{ .name = "en_US" })).?);
    try std.testing.expectEqualStrings("{\"z\": true}", (try jsonbGetText(a, "{\"aa\": {\"z\":true}}", .{ .name = "aa" })).?);
    try std.testing.expect((try jsonbGetText(a, "{\"a\": null}", .{ .name = "a" })) == null);
    try std.testing.expectEqualStrings("\"x\"", (try jsonbGet(a, "[1, \"x\"]", .{ .index = -1 })).?);
    try std.testing.expect(try jsonbExists(a, "[\"a\", 1]", "a"));
    try std.testing.expect(!try jsonbExists(a, "{\"b\": \"a\"}", "a"));
    try std.testing.expectError(error.Invalid, jsonbNorm(a, "{\"a\": 01}"));
}

test "numeric text pads and rounds to the scale" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("10.50", try numericText(a, "10.5", 2));
    try std.testing.expectEqualStrings("1.5", try numericText(a, "1.500000000000000000", 1));
    try std.testing.expectEqualStrings("-3", try numericText(a, "-2.5", 0));
    try std.testing.expectEqualStrings("0.00", try numericText(a, "-0.001", 2));
}
