//! Sinh câu lệnh DuckDB từ thay đổi pgoutput. Mọi câu lệnh gắn vào catalog `ctx.catalog`
//! (node được ATTACH). Giá trị được render theo OID cột (typemap.zig).
const std = @import("std");
const pg = @import("pgoutput.zig");
const typemap = @import("typemap.zig");
const Allocator = std.mem.Allocator;

pub const Ctx = struct {
    /// Tên catalog của node trên kết nối của dispatcher. Rỗng: câu lệnh chạy ngay trên node từ xa, không tiền tố.
    catalog: []const u8 = "node",
};

pub const Error = error{ NoKey, BinaryUnsupported, ArityMismatch } || typemap.LiteralError || Allocator.Error;

pub fn ident(w: *std.Io.Writer, s: []const u8) !void {
    try w.writeByte('"');
    for (s) |c| {
        if (c == '"') try w.writeByte('"');
        try w.writeByte(c);
    }
    try w.writeByte('"');
}

pub fn catalogPrefix(w: *std.Io.Writer, ctx: Ctx) !void {
    if (ctx.catalog.len == 0) return;
    try ident(w, ctx.catalog);
    try w.writeByte('.');
}

fn table(w: *std.Io.Writer, ctx: Ctx, rel: pg.Relation) !void {
    try catalogPrefix(w, ctx);
    try ident(w, rel.namespace);
    try w.writeByte('.');
    try ident(w, rel.name);
}

fn value(w: *std.Io.Writer, col: pg.Column, v: pg.Value) Error!void {
    switch (v) {
        .null => try w.writeAll("NULL"),
        .text => |s| try typemap.writeLiteral(w, col.type_oid, s),
        .unchanged, .binary => return error.BinaryUnsupported,
    }
}

pub fn checkValues(rel: pg.Relation, t: pg.Tuple) Error!void {
    if (t.len != rel.columns.len) return error.ArityMismatch;
    for (t) |v| if (v == .binary) return error.BinaryUnsupported;
}

/// WHERE theo cột khóa. Tuple 'K' chỉ chứa cột khóa, nên ánh xạ theo vị trí khi độ dài khác quan hệ.
fn where(w: *std.Io.Writer, rel: pg.Relation, src: pg.Tuple) Error!void {
    const key_only = src.len != rel.columns.len;
    var ki: usize = 0;
    var first = true;
    try w.writeAll(" WHERE ");
    for (rel.columns, 0..) |c, i| {
        if (!c.is_key) continue;
        const v = if (key_only) blk: {
            if (ki >= src.len) return error.ArityMismatch;
            defer ki += 1;
            break :blk src[ki];
        } else src[i];
        if (v == .unchanged or v == .binary) return error.NoKey;
        if (!first) try w.writeAll(" AND ");
        first = false;
        try ident(w, c.name);
        if (v == .null) try w.writeAll(" IS NULL") else {
            try w.writeAll(" = ");
            try value(w, c, v);
        }
    }
    if (first) return error.NoKey;
}

pub const StmtList = std.ArrayList([]u8);

/// `DELETE` các khóa của những dòng sắp append, để append (không upsert) không đụng khóa trùng.
pub fn keyDelete(a: Allocator, ctx: Ctx, rel: pg.Relation, rows: []const pg.Tuple) Error!?[]u8 {
    var any = false;
    for (rel.columns) |c| any = any or c.is_key;
    if (!any or rows.len == 0) return null;
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    const w = &aw.writer;
    try w.writeAll("DELETE FROM ");
    try table(w, ctx, rel);
    try w.writeAll(" USING (VALUES ");
    for (rows, 0..) |row, r| {
        if (r > 0) try w.writeAll(", ");
        try w.writeByte('(');
        var first = true;
        for (rel.columns, 0..) |c, i| {
            if (!c.is_key) continue;
            if (!first) try w.writeAll(", ");
            first = false;
            try value(w, c, row[i]);
        }
        try w.writeByte(')');
    }
    try w.writeAll(") AS k(");
    var first = true;
    for (rel.columns) |c| {
        if (!c.is_key) continue;
        if (!first) try w.writeAll(", ");
        first = false;
        try ident(w, c.name);
    }
    try w.writeAll(") WHERE ");
    first = true;
    for (rel.columns) |c| {
        if (!c.is_key) continue;
        if (!first) try w.writeAll(" AND ");
        first = false;
        try table(w, ctx, rel);
        try w.writeByte('.');
        try ident(w, c.name);
        try w.writeAll(" = k.");
        try ident(w, c.name);
    }
    return try aw.toOwnedSlice();
}

pub fn insertHead(a: Allocator, ctx: Ctx, rel: pg.Relation, plain: bool) Error![]u8 {
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    const w = &aw.writer;
    try w.writeAll(if (plain) "INSERT INTO " else "INSERT OR REPLACE INTO ");
    try table(w, ctx, rel);
    try w.writeAll(" (");
    for (rel.columns, 0..) |c, i| {
        if (i > 0) try w.writeAll(", ");
        try ident(w, c.name);
    }
    try w.writeAll(") VALUES ");
    return aw.toOwnedSlice();
}

pub fn insertTuple(a: Allocator, rel: pg.Relation, new: pg.Tuple) Error![]u8 {
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    const w = &aw.writer;
    try w.writeByte('(');
    for (new, 0..) |v, i| {
        if (i > 0) try w.writeAll(", ");
        try value(w, rel.columns[i], v);
    }
    try w.writeByte(')');
    return aw.toOwnedSlice();
}

fn insertStmt(a: Allocator, ctx: Ctx, rel: pg.Relation, new: pg.Tuple, plain: bool) Error![]u8 {
    const head = try insertHead(a, ctx, rel, plain);
    defer a.free(head);
    const tuple = try insertTuple(a, rel, new);
    defer a.free(tuple);
    return std.mem.concat(a, u8, &.{ head, tuple });
}

/// Bảng REPLICA IDENTITY FULL (không khóa chính): xóa dòng trùng rồi INSERT để replay idempotent.
pub fn insert(a: Allocator, ctx: Ctx, rel: pg.Relation, new: pg.Tuple, out: *StmtList) Error!void {
    try checkValues(rel, new);
    if (rel.replica_identity == 'f') {
        try out.append(a, try deleteStmt(a, ctx, rel, new));
        try out.append(a, try insertStmt(a, ctx, rel, new, true));
    } else {
        try out.append(a, try insertStmt(a, ctx, rel, new, false));
    }
}

pub fn update(a: Allocator, ctx: Ctx, rel: pg.Relation, old: ?pg.Tuple, new: pg.Tuple, out: *StmtList) Error!void {
    try checkValues(rel, new);
    if (rel.replica_identity == 'f') {
        // Với FULL, `old` luôn có; xóa dòng cũ rồi thêm dòng mới (new đã đầy đủ vì TOAST chưa đổi được lấy từ old).
        const o = old orelse return error.NoKey;
        try out.append(a, try deleteStmt(a, ctx, rel, o));
        try out.append(a, try insertStmt(a, ctx, rel, new, true));
        return;
    }
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    const w = &aw.writer;
    try w.writeAll("UPDATE ");
    try table(w, ctx, rel);
    try w.writeAll(" SET ");
    var first = true;
    for (rel.columns, 0..) |c, i| {
        if (new[i] == .unchanged) continue;
        if (!first) try w.writeAll(", ");
        first = false;
        try ident(w, c.name);
        try w.writeAll(" = ");
        try value(w, c, new[i]);
    }
    if (first) {
        aw.deinit();
        return; // mọi cột TOAST không đổi: không có gì để cập nhật
    }
    try where(w, rel, old orelse new);
    try out.append(a, try aw.toOwnedSlice());
}

pub fn deleteStmt(a: Allocator, ctx: Ctx, rel: pg.Relation, old: pg.Tuple) Error![]u8 {
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    const w = &aw.writer;
    try w.writeAll("DELETE FROM ");
    try table(w, ctx, rel);
    try where(w, rel, old);
    return aw.toOwnedSlice();
}

pub fn delete(a: Allocator, ctx: Ctx, rel: pg.Relation, old: pg.Tuple, out: *StmtList) Error!void {
    try out.append(a, try deleteStmt(a, ctx, rel, old));
}

pub fn truncate(a: Allocator, ctx: Ctx, rel: pg.Relation, out: *StmtList) Error!void {
    var aw = std.Io.Writer.Allocating.init(a);
    errdefer aw.deinit();
    try aw.writer.writeAll("DELETE FROM ");
    try table(&aw.writer, ctx, rel);
    try out.append(a, try aw.toOwnedSlice());
}

// ---------------- tests ----------------
fn freeAll(a: Allocator, l: *StmtList) void {
    for (l.items) |s| a.free(s);
    l.deinit(a);
}

fn mkRel(cols: []pg.Column, ident_kind: u8) pg.Relation {
    return .{ .oid = 1, .namespace = "public", .name = "users", .replica_identity = ident_kind, .columns = cols };
}

test "insert escape và catalog" {
    const a = std.testing.allocator;
    var cols = [_]pg.Column{
        .{ .is_key = true, .name = "id", .type_oid = 23, .type_mod = -1 },
        .{ .is_key = false, .name = "na\"me", .type_oid = 25, .type_mod = -1 },
    };
    var t = [_]pg.Value{ .{ .text = "1" }, .{ .text = "O'Brien" } };
    var out: StmtList = .empty;
    defer freeAll(a, &out);
    try insert(a, .{}, mkRel(&cols, 'd'), &t, &out);
    try std.testing.expectEqualStrings(
        "INSERT OR REPLACE INTO \"node\".\"public\".\"users\" (\"id\", \"na\"\"me\") VALUES ('1', 'O''Brien')",
        out.items[0],
    );
}

test "update bỏ cột unchanged, dùng khóa cũ" {
    const a = std.testing.allocator;
    var cols = [_]pg.Column{
        .{ .is_key = true, .name = "id", .type_oid = 23, .type_mod = -1 },
        .{ .is_key = false, .name = "name", .type_oid = 25, .type_mod = -1 },
        .{ .is_key = false, .name = "bio", .type_oid = 25, .type_mod = -1 },
    };
    var new = [_]pg.Value{ .{ .text = "2" }, .{ .text = "x" }, .unchanged };
    var old = [_]pg.Value{.{ .text = "1" }};
    var out: StmtList = .empty;
    defer freeAll(a, &out);
    try update(a, .{}, mkRel(&cols, 'd'), &old, &new, &out);
    try std.testing.expectEqualStrings(
        "UPDATE \"node\".\"public\".\"users\" SET \"id\" = '2', \"name\" = 'x' WHERE \"id\" = '1'",
        out.items[0],
    );
}

test "update toàn unchanged không sinh lệnh" {
    const a = std.testing.allocator;
    var cols = [_]pg.Column{
        .{ .is_key = true, .name = "id", .type_oid = 23, .type_mod = -1 },
        .{ .is_key = false, .name = "bio", .type_oid = 25, .type_mod = -1 },
    };
    var new = [_]pg.Value{ .unchanged, .unchanged };
    var out: StmtList = .empty;
    defer freeAll(a, &out);
    try update(a, .{}, mkRel(&cols, 'd'), null, &new, &out);
    try std.testing.expectEqual(@as(usize, 0), out.items.len);
}

test "delete theo khóa, lỗi khi không có khóa" {
    const a = std.testing.allocator;
    var cols = [_]pg.Column{
        .{ .is_key = true, .name = "id", .type_oid = 23, .type_mod = -1 },
        .{ .is_key = false, .name = "name", .type_oid = 25, .type_mod = -1 },
    };
    var old = [_]pg.Value{.{ .text = "9" }};
    var out: StmtList = .empty;
    defer freeAll(a, &out);
    try delete(a, .{}, mkRel(&cols, 'd'), &old, &out);
    try std.testing.expectEqualStrings("DELETE FROM \"node\".\"public\".\"users\" WHERE \"id\" = '9'", out.items[0]);

    var nokey = [_]pg.Column{.{ .is_key = false, .name = "id", .type_oid = 23, .type_mod = -1 }};
    var o2 = [_]pg.Value{.{ .text = "9" }};
    var out2: StmtList = .empty;
    defer freeAll(a, &out2);
    try std.testing.expectError(error.NoKey, delete(a, .{}, mkRel(&nokey, 'd'), &o2, &out2));
}

test "REPLICA IDENTITY FULL: delete-then-insert, NULL dùng IS NULL" {
    const a = std.testing.allocator;
    var cols = [_]pg.Column{
        .{ .is_key = true, .name = "a", .type_oid = 23, .type_mod = -1 },
        .{ .is_key = true, .name = "b", .type_oid = 25, .type_mod = -1 },
    };
    var t = [_]pg.Value{ .{ .text = "1" }, .null };
    var out: StmtList = .empty;
    defer freeAll(a, &out);
    try insert(a, .{}, mkRel(&cols, 'f'), &t, &out);
    try std.testing.expectEqual(@as(usize, 2), out.items.len);
    try std.testing.expectEqualStrings("DELETE FROM \"node\".\"public\".\"users\" WHERE \"a\" = '1' AND \"b\" IS NULL", out.items[0]);
    try std.testing.expectEqualStrings("INSERT INTO \"node\".\"public\".\"users\" (\"a\", \"b\") VALUES ('1', NULL)", out.items[1]);
}

test "kiểu bool, bytea, mảng trong insert" {
    const a = std.testing.allocator;
    var cols = [_]pg.Column{
        .{ .is_key = true, .name = "id", .type_oid = 23, .type_mod = -1 },
        .{ .is_key = false, .name = "ok", .type_oid = 16, .type_mod = -1 },
        .{ .is_key = false, .name = "tags", .type_oid = 1009, .type_mod = -1 },
    };
    var t = [_]pg.Value{ .{ .text = "1" }, .{ .text = "t" }, .{ .text = "{a,b}" } };
    var out: StmtList = .empty;
    defer freeAll(a, &out);
    try insert(a, .{}, mkRel(&cols, 'd'), &t, &out);
    try std.testing.expect(std.mem.endsWith(u8, out.items[0], "VALUES ('1', true, ['a', 'b'])"));
}

test "catalog rỗng: câu lệnh không có tiền tố" {
    const a = std.testing.allocator;
    var cols = [_]pg.Column{.{ .is_key = true, .name = "id", .type_oid = 23, .type_mod = -1 }};
    var t = [_]pg.Value{.{ .text = "1" }};
    var out: StmtList = .empty;
    defer freeAll(a, &out);
    try insert(a, .{ .catalog = "" }, mkRel(&cols, 'd'), &t, &out);
    try std.testing.expectEqualStrings("INSERT OR REPLACE INTO \"public\".\"users\" (\"id\") VALUES ('1')", out.items[0]);
}

test "truncate và arity" {
    const a = std.testing.allocator;
    var cols = [_]pg.Column{.{ .is_key = true, .name = "id", .type_oid = 23, .type_mod = -1 }};
    var out: StmtList = .empty;
    defer freeAll(a, &out);
    try truncate(a, .{}, mkRel(&cols, 'd'), &out);
    try std.testing.expectEqualStrings("DELETE FROM \"node\".\"public\".\"users\"", out.items[0]);
    var bad = [_]pg.Value{ .{ .text = "1" }, .{ .text = "2" } };
    try std.testing.expectError(error.ArityMismatch, insert(a, .{}, mkRel(&cols, 'd'), &bad, &out));
}
