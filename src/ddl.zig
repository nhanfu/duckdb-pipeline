//! Dịch DDL của Postgres (ghi bởi event trigger vào `_ddl_log.spec`) sang DuckDB.
//! Chỉ forward các thao tác DuckDB làm được; phần còn lại bị bỏ qua có chủ đích.
const std = @import("std");
const sqlgen = @import("sqlgen.zig");
const typemap = @import("typemap.zig");
const Allocator = std.mem.Allocator;

pub const Column = struct {
    name: []const u8,
    type: []const u8,
    notnull: bool = false,
};

pub const Spec = struct {
    tag: []const u8,
    schema: []const u8 = "public",
    name: []const u8 = "",
    columns: []Column = &.{},
    pk: [][]const u8 = &.{},
    query: []const u8 = "",
};

pub const Error = error{ BadSpec, BadAlter } || Allocator.Error || std.Io.Writer.Error;

pub fn parseSpec(a: Allocator, json: []const u8) error{BadSpec}!std.json.Parsed(Spec) {
    return std.json.parseFromSlice(Spec, a, json, .{ .ignore_unknown_fields = true }) catch error.BadSpec;
}

fn qualified(w: *std.Io.Writer, ctx: sqlgen.Ctx, schema: []const u8, name: []const u8) !void {
    try sqlgen.catalogPrefix(w, ctx);
    try sqlgen.ident(w, schema);
    try w.writeByte('.');
    try sqlgen.ident(w, name);
}

fn createTable(a: Allocator, ctx: sqlgen.Ctx, spec: Spec, out: *sqlgen.StmtList) Error!void {
    if (spec.columns.len == 0 or spec.name.len == 0) return error.BadSpec;
    {
        var aw = std.Io.Writer.Allocating.init(a);
        errdefer aw.deinit();
        try aw.writer.writeAll("CREATE SCHEMA IF NOT EXISTS ");
        try sqlgen.catalogPrefix(&aw.writer, ctx);
        try sqlgen.ident(&aw.writer, spec.schema);
        try out.append(a, try aw.toOwnedSlice());
    }
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    const w = &aw.writer;
    try w.writeAll("CREATE TABLE IF NOT EXISTS ");
    try qualified(w, ctx, spec.schema, spec.name);
    try w.writeAll(" (");
    for (spec.columns, 0..) |c, i| {
        if (i > 0) try w.writeAll(", ");
        try sqlgen.ident(w, c.name);
        const t = try typemap.duckType(a, c.type);
        defer a.free(t);
        try w.print(" {s}", .{t});
        if (c.notnull) try w.writeAll(" NOT NULL");
    }
    if (spec.pk.len > 0) {
        try w.writeAll(", PRIMARY KEY (");
        for (spec.pk, 0..) |k, i| {
            if (i > 0) try w.writeAll(", ");
            try sqlgen.ident(w, k);
        }
        try w.writeByte(')');
    }
    try w.writeByte(')');
    try out.append(a, try aw.toOwnedSlice());
}

fn lowerContains(hay: []const u8, needle: []const u8) bool {
    return std.ascii.findIgnoreCase(hay, needle) != null;
}

const forbidden = [_][]const u8{
    "constraint", "primary key", "foreign", "references", "unique", "check",
    "nextval",    "generated",   "owner",   "trigger",    "policy", "replica identity",
    "enable",     "disable",     "inherit", "statistics", "storage", "cluster",
    "set default", "drop default",
};

/// Một vị trí khóa của lệnh con trong ALTER TABLE, tìm không phân biệt hoa thường.
fn findSub(q: []const u8) ?usize {
    const keys = [_][]const u8{ " add ", " drop ", " rename ", " alter " };
    var best: ?usize = null;
    for (keys) |k| {
        if (std.ascii.findIgnoreCase(q, k)) |i| {
            if (best == null or i < best.?) best = i;
        }
    }
    return best;
}

fn unquote(s: []const u8) []const u8 {
    if (s.len >= 2 and s[0] == '"' and s[s.len - 1] == '"') return s[1 .. s.len - 1];
    return s;
}

/// Sao chép `tail`, thay các từ khóa kiểu của Postgres mà DuckDB không có.
fn rewriteTypes(w: *std.Io.Writer, tail: []const u8) !void {
    const reps = [_][2][]const u8{ .{ "bigserial", "BIGINT" }, .{ "serial", "INTEGER" }, .{ "jsonb", "JSON" } };
    var i: usize = 0;
    outer: while (i < tail.len) {
        const prev_ok = i == 0 or !std.ascii.isAlphanumeric(tail[i - 1]) and tail[i - 1] != '_';
        if (prev_ok) for (reps) |r| {
            const n = r[0].len;
            if (i + n <= tail.len and std.ascii.eqlIgnoreCase(tail[i .. i + n], r[0]) and
                (i + n == tail.len or !std.ascii.isAlphanumeric(tail[i + n]) and tail[i + n] != '_'))
            {
                try w.writeAll(r[1]);
                i += n;
                continue :outer;
            }
        };
        try w.writeByte(tail[i]);
        i += 1;
    }
}

fn alterTable(a: Allocator, ctx: sqlgen.Ctx, spec: Spec, out: *sqlgen.StmtList) Error!void {
    var q = std.mem.trim(u8, spec.query, " \t\r\n;");
    if (std.mem.indexOfScalar(u8, q, ';')) |semi| q = std.mem.trim(u8, q[0..semi], " \t\r\n");
    const sub = findSub(q) orelse return;
    const head = q[0..sub];
    // head: "ALTER TABLE [IF EXISTS] [ONLY] [schema.]name"
    var it = std.mem.tokenizeScalar(u8, head, ' ');
    var ref: []const u8 = "";
    while (it.next()) |tok| ref = tok;
    if (ref.len == 0) return error.BadAlter;
    var schema: []const u8 = spec.schema;
    var name = ref;
    if (std.mem.indexOfScalar(u8, ref, '.')) |d| {
        schema = unquote(ref[0..d]);
        name = ref[d + 1 ..];
    }
    name = unquote(name);
    const tail = std.mem.trim(u8, q[sub..], " ");
    for (forbidden) |f| if (lowerContains(tail, f)) return; // bỏ qua có chủ đích
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    try aw.writer.writeAll("ALTER TABLE ");
    try qualified(&aw.writer, ctx, schema, name);
    try aw.writer.writeByte(' ');
    // Idempotent: replay sau snapshot có thể gặp cột đã thêm/đã xóa.
    var rest = tail;
    if (std.ascii.startsWithIgnoreCase(rest, "add column ") and !lowerContains(rest, "if not exists")) {
        try aw.writer.writeAll("ADD COLUMN IF NOT EXISTS ");
        rest = rest["add column ".len..];
    } else if (std.ascii.startsWithIgnoreCase(rest, "add ") and !lowerContains(rest[0..@min(rest.len, 12)], "column")) {
        try aw.writer.writeAll("ADD COLUMN IF NOT EXISTS ");
        rest = rest["add ".len..];
    } else if (std.ascii.startsWithIgnoreCase(rest, "drop column ") and !lowerContains(rest, "if exists")) {
        try aw.writer.writeAll("DROP COLUMN IF EXISTS ");
        rest = rest["drop column ".len..];
    }
    try rewriteTypes(&aw.writer, rest);
    try out.append(a, try aw.toOwnedSlice());
}

/// Thêm các câu lệnh DuckDB tương ứng vào `out`. Không thêm gì nghĩa là DDL bị bỏ qua.
pub fn translate(a: Allocator, ctx: sqlgen.Ctx, spec: Spec, out: *sqlgen.StmtList) Error!void {
    const tag = spec.tag;
    if (std.ascii.eqlIgnoreCase(tag, "CREATE TABLE") or std.ascii.eqlIgnoreCase(tag, "CREATE TABLE AS") or std.ascii.eqlIgnoreCase(tag, "SELECT INTO")) {
        return createTable(a, ctx, spec, out);
    }
    if (std.ascii.eqlIgnoreCase(tag, "ALTER TABLE")) return alterTable(a, ctx, spec, out);
    if (std.ascii.eqlIgnoreCase(tag, "DROP TABLE")) {
        if (spec.name.len == 0) return error.BadSpec;
        var aw = std.Io.Writer.Allocating.init(a);
        errdefer aw.deinit();
        try aw.writer.writeAll("DROP TABLE IF EXISTS ");
        try qualified(&aw.writer, ctx, spec.schema, spec.name);
        try out.append(a, try aw.toOwnedSlice());
        return;
    }
    if (std.ascii.eqlIgnoreCase(tag, "CREATE SCHEMA")) {
        var aw = std.Io.Writer.Allocating.init(a);
        errdefer aw.deinit();
        try aw.writer.writeAll("CREATE SCHEMA IF NOT EXISTS ");
        try sqlgen.catalogPrefix(&aw.writer, ctx);
        try sqlgen.ident(&aw.writer, spec.name);
        try out.append(a, try aw.toOwnedSlice());
    }
    // CREATE INDEX, SEQUENCE, FUNCTION, VIEW, ... không được replicate.
}

fn freeAll(a: Allocator, l: *sqlgen.StmtList) void {
    for (l.items) |s| a.free(s);
    l.deinit(a);
}

fn run(a: Allocator, json: []const u8, out: *sqlgen.StmtList) !void {
    const p = try parseSpec(a, json);
    defer p.deinit();
    try translate(a, .{}, p.value, out);
}

test "CREATE TABLE sinh schema + bảng với PK và kiểu DuckDB" {
    const a = std.testing.allocator;
    var out: sqlgen.StmtList = .empty;
    defer freeAll(a, &out);
    try run(a,
        \\{"tag":"CREATE TABLE","schema":"public","name":"users","columns":[
        \\ {"name":"id","type":"integer","notnull":true},
        \\ {"name":"meta","type":"jsonb"},{"name":"price","type":"numeric(10,2)"}],"pk":["id"]}
    , &out);
    try std.testing.expectEqual(@as(usize, 2), out.items.len);
    try std.testing.expectEqualStrings("CREATE SCHEMA IF NOT EXISTS \"node\".\"public\"", out.items[0]);
    try std.testing.expectEqualStrings(
        "CREATE TABLE IF NOT EXISTS \"node\".\"public\".\"users\" (\"id\" INTEGER NOT NULL, \"meta\" JSON, \"price\" DECIMAL(10,2), PRIMARY KEY (\"id\"))",
        out.items[1],
    );
}

test "catalog rỗng cho node từ xa" {
    const a = std.testing.allocator;
    var out: sqlgen.StmtList = .empty;
    defer freeAll(a, &out);
    const p = try parseSpec(a, "{\"tag\":\"CREATE TABLE\",\"schema\":\"s\",\"name\":\"t\",\"columns\":[{\"name\":\"a\",\"type\":\"integer\"}],\"pk\":[\"a\"]}");
    defer p.deinit();
    try translate(a, .{ .catalog = "" }, p.value, &out);
    try std.testing.expectEqualStrings("CREATE SCHEMA IF NOT EXISTS \"s\"", out.items[0]);
    try std.testing.expect(std.mem.startsWith(u8, out.items[1], "CREATE TABLE IF NOT EXISTS \"s\".\"t\""));
}

test "DROP TABLE" {
    const a = std.testing.allocator;
    var out: sqlgen.StmtList = .empty;
    defer freeAll(a, &out);
    try run(a, "{\"tag\":\"DROP TABLE\",\"schema\":\"s1\",\"name\":\"t\"}", &out);
    try std.testing.expectEqualStrings("DROP TABLE IF EXISTS \"node\".\"s1\".\"t\"", out.items[0]);
}

test "ALTER TABLE ADD COLUMN được forward và viết lại kiểu" {
    const a = std.testing.allocator;
    var out: sqlgen.StmtList = .empty;
    defer freeAll(a, &out);
    try run(a, "{\"tag\":\"ALTER TABLE\",\"schema\":\"public\",\"name\":\"users\",\"query\":\"ALTER TABLE users ADD COLUMN extra jsonb\"}", &out);
    try std.testing.expectEqualStrings("ALTER TABLE \"node\".\"public\".\"users\" ADD COLUMN IF NOT EXISTS extra JSON", out.items[0]);
}

test "ALTER TABLE có schema, RENAME, và bị bỏ qua khi có constraint" {
    const a = std.testing.allocator;
    var out: sqlgen.StmtList = .empty;
    defer freeAll(a, &out);
    try run(a, "{\"tag\":\"ALTER TABLE\",\"name\":\"x\",\"query\":\"alter table only s2.\\\"x\\\" rename column a to b;\"}", &out);
    try std.testing.expectEqualStrings("ALTER TABLE \"node\".\"s2\".\"x\" rename column a to b", out.items[0]);
    try run(a, "{\"tag\":\"ALTER TABLE\",\"name\":\"x\",\"query\":\"ALTER TABLE x ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES y(id)\"}", &out);
    try run(a, "{\"tag\":\"ALTER TABLE\",\"name\":\"x\",\"query\":\"ALTER TABLE x ADD PRIMARY KEY (id)\"}", &out);
    try std.testing.expectEqual(@as(usize, 1), out.items.len);
}

test "ALTER TABLE: chỉ lấy câu lệnh đầu khi query có nhiều câu" {
    const a = std.testing.allocator;
    var out: sqlgen.StmtList = .empty;
    defer freeAll(a, &out);
    try run(a, "{\"tag\":\"ALTER TABLE\",\"name\":\"u\",\"query\":\"ALTER TABLE u ADD COLUMN age int; UPDATE u SET age = 1\"}", &out);
    try std.testing.expectEqual(@as(usize, 1), out.items.len);
    try std.testing.expectEqualStrings("ALTER TABLE \"node\".\"public\".\"u\" ADD COLUMN IF NOT EXISTS age int", out.items[0]);
}

test "DDL không hỗ trợ bị bỏ qua, spec lỗi báo lỗi" {
    const a = std.testing.allocator;
    var out: sqlgen.StmtList = .empty;
    defer freeAll(a, &out);
    try run(a, "{\"tag\":\"CREATE INDEX\",\"name\":\"i\"}", &out);
    try std.testing.expectEqual(@as(usize, 0), out.items.len);
    try std.testing.expectError(error.BadSpec, parseSpec(a, "không phải json"));
    try std.testing.expectError(error.BadSpec, run(a, "{\"tag\":\"CREATE TABLE\",\"name\":\"t\"}", &out));
}
