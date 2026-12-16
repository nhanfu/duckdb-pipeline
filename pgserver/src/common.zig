const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const tls = @import("tls");

pub const gpa = std.heap.c_allocator;

pub const server_version = "16.0 (duck-pgserver)";

pub const max_startup_len: u32 = 10_000;

pub const max_password_len: u32 = 4096;

pub const max_message_len: u32 = 16 << 20;

pub fn validName(name: []const u8) bool {
    if (name.len == 0 or name.len > 63) return false;
    for (name) |ch| {
        if (!std.ascii.isAlphanumeric(ch) and ch != '_') return false;
    }
    return true;
}

pub fn foldName(a: std.mem.Allocator, raw: []const u8) ![]const u8 {
    if (raw.len >= 2 and raw[0] == '"' and raw[raw.len - 1] == '"') return raw[1 .. raw.len - 1];
    return std.ascii.allocLowerString(a, raw);
}

pub fn sendError(link: tls.Link, out: *std.ArrayList(u8), sqlstate: []const u8, msg: []const u8) !void {
    out.clearRetainingCapacity();
    try wire.errorResponse(out, gpa, sqlstate, msg);
    try link.writeAll(out.items);
    out.clearRetainingCapacity();
}

pub fn isIdentChar(ch: u8) bool {
    return std.ascii.isAlphanumeric(ch) or ch == '_';
}

pub fn sqlStateOf(msg: []const u8) []const u8 {
    if (std.mem.indexOf(u8, msg, "violates foreign key constraint") != null) return "23503";
    if (std.ascii.findIgnoreCase(msg, "duplicate key") != null or std.ascii.findIgnoreCase(msg, "constraint violation") != null) return "23505";
    if (std.mem.indexOf(u8, msg, "Conflict on") != null) return "40001";
    if (std.mem.indexOf(u8, msg, "Table with name") != null and std.mem.indexOf(u8, msg, "does not exist") != null) return "42P01";
    return "42000";
}

pub fn messageOf(code: []const u8, msg: []const u8) []const u8 {
    if (std.mem.eql(u8, code, "40001")) return "could not serialize access due to concurrent update";
    return msg;
}

pub fn execMessage(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) !?[]const u8 {
    const z = try a.allocSentinel(u8, sql.len, 0);
    @memcpy(z[0..sql.len], sql);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(conn, z.ptr, &res) != c.DuckDBSuccess) {
        return try a.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
    }
    return null;
}

pub fn firstCell(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) !?[]const u8 {
    var res = (try queryRows(a, conn, sql)) orelse return null;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_row_count(&res) == 0) return null;
    const v = c.duckdb_value_varchar(&res, 0, 0);
    defer c.duckdb_free(v);
    return try a.dupe(u8, std.mem.span(v));
}

pub fn queryStrings(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![][]const u8 {
    var res = (try queryRows(a, conn, sql)) orelse return try a.alloc([]const u8, 0);
    defer c.duckdb_destroy_result(&res);
    const n: usize = @intCast(c.duckdb_row_count(&res));
    const out = try a.alloc([]const u8, n);
    for (0..n) |row| {
        const v = c.duckdb_value_varchar(&res, 0, @intCast(row));
        defer c.duckdb_free(v);
        out[row] = try a.dupe(u8, std.mem.span(v));
    }
    return out;
}

pub fn tableExistsNow(a: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) bool {
    const cell = firstCell(a, conn, std.fmt.allocPrint(a, "SELECT count(*)::varchar FROM duckdb_tables() WHERE table_name = '{s}'", .{name}) catch return false) catch return false;
    const v = cell orelse return false;
    return !std.mem.eql(u8, v, "0");
}

pub fn between(sql: []const u8, from: usize, open_ch: u8, close_ch: u8) ?[]const u8 {
    const o = std.mem.indexOfScalarPos(u8, sql, from, open_ch) orelse return null;
    const c_ = std.mem.indexOfScalarPos(u8, sql, o + 1, close_ch) orelse return null;
    return std.mem.trim(u8, sql[o + 1 .. c_], " \t\r\n\"");
}

pub fn isIdentByte(ch: u8) bool {
    return std.ascii.isAlphanumeric(ch) or ch == '_';
}

pub fn failed(txn: u8) u8 {
    return if (txn == 'I') 'I' else 'E';
}

pub fn txnTag(sql: []const u8) enum { begin, end, rollback, other } {
    var it = std.mem.tokenizeAny(u8, sql, " \t\r\n;");
    const first = it.next() orelse return .other;
    if (std.ascii.eqlIgnoreCase(first, "begin") or std.ascii.eqlIgnoreCase(first, "start")) return .begin;
    if (std.ascii.eqlIgnoreCase(first, "commit") or std.ascii.eqlIgnoreCase(first, "end")) return .end;
    if (std.ascii.eqlIgnoreCase(first, "rollback") or std.ascii.eqlIgnoreCase(first, "abort")) return .rollback;
    return .other;
}

fn whereKeywordOutsideQuotes(t: []const u8) ?usize {
    var quote: u8 = 0;
    var i: usize = 0;
    while (i < t.len) : (i += 1) {
        const ch = t[i];
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            quote = ch;
            continue;
        }
        if (i + " where ".len <= t.len and std.ascii.eqlIgnoreCase(t[i .. i + " where ".len], " where ")) return i;
    }
    return null;
}

pub fn whereOf(t: []const u8) []const u8 {
    const at = whereKeywordOutsideQuotes(t) orelse return "TRUE";
    var rest = t[at + " where ".len ..];
    if (std.ascii.findIgnoreCase(rest, " returning ")) |r| rest = rest[0..r];
    return std.mem.trim(u8, rest, " \t\r\n;");
}

pub fn queryRows(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) !?c.duckdb_result {
    const z = try a.allocSentinel(u8, sql.len, 0);
    @memcpy(z[0..sql.len], sql);
    var res: c.duckdb_result = undefined;
    if (c.duckdb_query(conn, z.ptr, &res) != c.DuckDBSuccess) {
        c.duckdb_destroy_result(&res);
        return null;
    }
    return res;
}

pub fn primaryKey(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) !?[]const u8 {
    var res = (try queryRows(a, conn, try std.fmt.allocPrint(a, "SELECT constraint_column_names[1] FROM duckdb_constraints() WHERE table_name = '{s}' AND constraint_type = 'PRIMARY KEY'", .{table}))) orelse return null;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_row_count(&res) == 0) return null;
    const v = c.duckdb_value_varchar(&res, 0, 0);
    defer c.duckdb_free(v);
    return try a.dupe(u8, std.mem.span(v));
}

pub fn hasErrorIn(bytes: []const u8) bool {
    var i: usize = 0;
    while (i + 5 <= bytes.len) {
        if (bytes[i] == 'E') return true;
        const mlen = std.mem.readInt(u32, bytes[i + 1 ..][0..4], .big);
        i += 1 + mlen;
    }
    return false;
}

pub fn logicalOid(lt: c.duckdb_logical_type, t: anytype) u32 {
    const alias = c.duckdb_logical_type_get_alias(lt);
    if (alias != null) {
        defer c.duckdb_free(alias);
        if (std.mem.eql(u8, std.mem.span(alias), "JSON")) return 3802;
    }
    if (@as(u32, @intCast(t)) == @as(u32, @intCast(c.DUCKDB_TYPE_LIST))) {
        const child = c.duckdb_list_type_child_type(lt);
        defer c.duckdb_destroy_logical_type(@constCast(&child));
        return arrayOf(oidOf(c.duckdb_get_type_id(child)));
    }
    return oidOf(t);
}

fn arrayOf(elem: u32) u32 {
    return switch (elem) {
        16 => 1000,
        21 => 1005,
        23 => 1007,
        20 => 1016,
        700 => 1021,
        701 => 1022,
        1700 => 1231,
        else => 1009,
    };
}

pub fn oidOf(t: anytype) u32 {
    return switch (@as(u32, @intCast(t))) {
        1 => 16,
        2, 3, 6 => 21,
        4, 7 => 23,
        5, 8 => 20,
        9, 16, 19 => 1700,
        10 => 700,
        11 => 701,
        12 => 1114,
        13 => 1082,
        17 => 25,
        18 => 17,
        27 => 2950,
        31 => 1184,
        else => 25,
    };
}

pub fn firstWordUpper(sql: []const u8, buf: []u8) []const u8 {
    var it = std.mem.tokenizeAny(u8, sql, " \t\r\n;");
    const first = it.next() orelse return "OK";
    const n = @min(first.len, buf.len);
    for (first[0..n], 0..) |ch, i| buf[i] = std.ascii.toUpper(ch);
    return buf[0..n];
}
