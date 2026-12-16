const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const common = @import("common.zig");
const savepoint = @import("savepoint.zig");
const session = @import("session.zig");

const create_unique = "CREATE UNIQUE INDEX ";
const nulls_not_distinct = " NULLS NOT DISTINCT";

pub fn createPartialUnique(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, create_unique)) return null;
    const where_at = std.ascii.findIgnoreCasePos(sql, create_unique.len, " WHERE ") orelse return null;
    const pred = std.mem.trim(u8, sql[where_at + " WHERE ".len ..], " \t\r\n;");
    if (pred.len == 0) return null;
    const parts = parseTarget(sql[0..where_at]) orelse return null;
    return buildKeyIndex(out, sess, conn, txn, parts.table, parts.name, parts.cols, pred, false);
}

pub fn createNullsNotDistinct(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, create_unique)) return null;
    if (std.ascii.findIgnoreCasePos(sql, 0, " WHERE ") != null) return null;
    const marker = std.ascii.findIgnoreCasePos(sql, 0, nulls_not_distinct) orelse return null;
    const parts = parseTarget(sql[0..marker]) orelse return null;
    return buildKeyIndex(out, sess, conn, txn, parts.table, parts.name, parts.cols, "TRUE", true);
}

const Target = struct { name: []const u8, table: []const u8, cols: []const u8 };

fn parseTarget(head_sql: []const u8) ?Target {
    const on_rel = std.ascii.findIgnoreCasePos(head_sql, create_unique.len, " ON ") orelse return null;
    const name = std.mem.trim(u8, head_sql[create_unique.len..on_rel], " \"");
    const target = std.mem.trim(u8, head_sql[on_rel + 4 ..], " ");
    const open = std.mem.indexOfScalar(u8, target, '(') orelse return null;
    const close = std.mem.lastIndexOfScalar(u8, target, ')') orelse return null;
    const table = std.mem.trim(u8, target[0..open], " \"");
    const cols = std.mem.trim(u8, target[open + 1 .. close], " \"");
    if (table.len == 0 or cols.len == 0 or name.len == 0) return null;
    return .{ .name = name, .table = table, .cols = cols };
}

fn keyPart(al: std.mem.Allocator, cn: []const u8, null_aware: bool) ![]const u8 {
    if (!null_aware) return std.fmt.allocPrint(al, "CAST(\"{s}\" AS VARCHAR)", .{cn});
    return std.fmt.allocPrint(al, "CASE WHEN \"{s}\" IS NULL THEN chr(0) ELSE chr(1) || CAST(\"{s}\" AS VARCHAR) END", .{ cn, cn });
}

fn buildKeyIndex(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, txn: u8, table: []const u8, name: []const u8, col: []const u8, pred: []const u8, null_aware: bool) !?u8 {
    const al = sess.ext.alloc();
    const create = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_tables() WHERE table_name = '{s}'", .{table}))) orelse return null;
    var names: std.ArrayList([]const u8) = .empty;
    var split = std.mem.splitScalar(u8, col, ',');
    while (split.next()) |raw| {
        var cn = std.mem.trim(u8, raw, " \"");
        for ([_][]const u8{ " DESC", " ASC", " desc", " asc" }) |order| {
            if (std.mem.endsWith(u8, cn, order)) cn = std.mem.trim(u8, cn[0 .. cn.len - order.len], " \"");
        }
        if (cn.len == 0) return null;
        try names.append(al, cn);
    }
    var expr: std.ArrayList(u8) = .empty;
    var dtype: []const u8 = "VARCHAR";
    if (names.items.len == 1 and !null_aware) {
        dtype = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT data_type FROM duckdb_columns() WHERE table_name = '{s}' AND column_name = '{s}'", .{ table, names.items[0] }))) orelse return null;
        try expr.appendSlice(al, try std.fmt.allocPrint(al, "\"{s}\"", .{names.items[0]}));
    } else for (names.items, 0..) |cn, i| {
        if (i > 0) try expr.appendSlice(al, " || chr(31) || ");
        try expr.appendSlice(al, try keyPart(al, cn, null_aware));
    }
    const hidden = try std.fmt.allocPrint(al, "__pu_{s}", .{name});
    const cclose = std.mem.lastIndexOfScalar(u8, create, ')') orelse return null;
    const new_t = try std.fmt.allocPrint(al, "{s}, \"{s}\" {s} GENERATED ALWAYS AS (CASE WHEN {s} THEN {s} END){s}", .{ create[0..cclose], hidden, dtype, pred, expr.items, create[cclose..] });
    const index_list = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}' ORDER BY index_name", .{table}));
    const new_index = try std.fmt.allocPrint(al, "CREATE UNIQUE INDEX \"{s}\" ON \"{s}\" (\"{s}\")", .{ name, table, hidden });

    if (txn == 'I') {
        if (try common.execMessage(al, conn, "BEGIN TRANSACTION")) |msg| {
            try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
            return 'I';
        }
    }
    if (txn == 'T') try savepoint.trackTable(sess, conn, table);
    var failure: ?[]const u8 = null;
    const plain = try savepoint.plainColumns(al, conn, table);
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "CREATE TABLE \"{s}__pu\" AS SELECT {s} FROM \"{s}\"", .{ table, plain, table }));
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}\"", .{table}));
    if (failure == null) failure = try common.execMessage(al, conn, new_t);
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" ({s}) SELECT {s} FROM \"{s}__pu\"", .{ table, plain, plain, table }));
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}__pu\"", .{table}));
    for (index_list) |ix| {
        if (failure == null) failure = try common.execMessage(al, conn, ix);
    }
    if (failure == null) failure = try common.execMessage(al, conn, new_index);
    if (txn == 'I') _ = try common.execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    if (failure) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    if (txn == 'T') {
        try sess.sp.ddl.append(al, .{ .sql = new_t, .drop_first = try al.dupe(u8, table) });
        for (index_list) |ix| try sess.sp.ddl.append(al, .{ .sql = ix });
        try sess.sp.ddl.append(al, .{ .sql = new_index });
    }
    try wire.commandComplete(out, common.gpa, "CREATE INDEX");
    return txn;
}
