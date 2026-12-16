const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const alter = @import("alter.zig");
const common = @import("common.zig");
const fk = @import("fk.zig");
const rewrite = @import("rewrite.zig");
const savepoint = @import("savepoint.zig");
const session = @import("session.zig");

pub fn isParent(a: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) bool {
    const registry_cell = common.firstCell(a, conn, "SELECT count(*)::varchar FROM duckdb_tables() WHERE table_name = '_pg_inherits'") catch return false;
    const registry = registry_cell orelse return false;
    if (std.mem.eql(u8, registry, "0")) return false;
    const n = common.firstCell(a, conn, std.fmt.allocPrint(a, "SELECT count(*)::varchar FROM _pg_inherits WHERE parent = '{s}'", .{name}) catch return false) catch return false;
    const v = n orelse return false;
    return !std.mem.eql(u8, v, "0");
}

pub fn childrenOf(a: std.mem.Allocator, conn: c.duckdb_connection, parent: []const u8) ![][]const u8 {
    return common.queryStrings(a, conn, try std.fmt.allocPrint(a, "SELECT child FROM _pg_inherits WHERE parent = '{s}' ORDER BY child", .{parent}));
}

pub fn columnNames(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) ![][]const u8 {
    return common.queryStrings(a, conn, try std.fmt.allocPrint(a, "SELECT column_name FROM duckdb_columns() WHERE table_name = '{s}' ORDER BY column_index", .{table}));
}

pub fn columnDefs(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) ![]const u8 {
    var res = (try common.queryRows(a, conn, try std.fmt.allocPrint(a, "SELECT column_name, data_type, column_default, is_nullable FROM duckdb_columns() WHERE table_name = '{s}' ORDER BY column_index", .{table}))) orelse return error.Catalog;
    defer c.duckdb_destroy_result(&res);
    var out: std.ArrayList(u8) = .empty;
    const n: usize = @intCast(c.duckdb_row_count(&res));
    for (0..n) |row| {
        if (row > 0) try out.appendSlice(a, ", ");
        const name = c.duckdb_value_varchar(&res, 0, @intCast(row));
        defer c.duckdb_free(name);
        const ty = c.duckdb_value_varchar(&res, 1, @intCast(row));
        defer c.duckdb_free(ty);
        try out.print(a, "\"{s}\" {s}", .{ std.mem.span(name), std.mem.span(ty) });
        if (!c.duckdb_value_is_null(&res, 2, @intCast(row))) {
            const def = c.duckdb_value_varchar(&res, 2, @intCast(row));
            defer c.duckdb_free(def);
            try out.print(a, " DEFAULT {s}", .{std.mem.span(def)});
        }
        const nullable = c.duckdb_value_varchar(&res, 3, @intCast(row));
        defer c.duckdb_free(nullable);
        if (std.mem.eql(u8, std.mem.span(nullable), "false")) try out.appendSlice(a, " NOT NULL");
    }
    return out.items;
}

pub fn baseOf(a: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) ![]const u8 {
    if (isParent(a, conn, name)) return std.fmt.allocPrint(a, "{s}__base", .{name});
    return name;
}

pub fn rebuildParentView(a: std.mem.Allocator, conn: c.duckdb_connection, parent: []const u8) !?[]const u8 {
    return common.execMessage(a, conn, try parentViewSql(a, conn, parent));
}

pub fn parentViewSql(a: std.mem.Allocator, conn: c.duckdb_connection, parent: []const u8) ![]const u8 {
    const base = try std.fmt.allocPrint(a, "{s}__base", .{parent});
    const cols = try columnNames(a, conn, base);
    var list: std.ArrayList(u8) = .empty;
    for (cols, 0..) |col, i| {
        if (i > 0) try list.appendSlice(a, ", ");
        try list.print(a, "\"{s}\"", .{col});
    }
    var sql: std.ArrayList(u8) = .empty;
    try sql.print(a, "CREATE OR REPLACE VIEW \"{s}\" AS SELECT {s} FROM \"{s}\"", .{ parent, list.items, base });
    for (try childrenOf(a, conn, parent)) |child| {
        try sql.print(a, " UNION ALL SELECT {s} FROM \"{s}\"", .{ list.items, child });
    }
    return sql.items;
}

pub fn targetsOf(a: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) ![][]const u8 {
    if (!isParent(a, conn, name)) {
        const one = try a.alloc([]const u8, 1);
        one[0] = name;
        return one;
    }
    const kids = try childrenOf(a, conn, name);
    const all = try a.alloc([]const u8, kids.len + 1);
    all[0] = try std.fmt.allocPrint(a, "{s}__base", .{name});
    @memcpy(all[1..], kids);
    return all;
}

pub fn replaceTable(a: std.mem.Allocator, sql: []const u8, start: usize, new_name: []const u8) ![]const u8 {
    var end = start;
    while (end < sql.len and sql[end] != ' ' and sql[end] != '\t' and sql[end] != '\n' and sql[end] != '\r') end += 1;
    return std.fmt.allocPrint(a, "{s}\"{s}\"{s}", .{ sql[0..start], new_name, sql[end..] });
}

pub fn tableTokenStart(sql: []const u8, prefix_words: []const []const u8) ?usize {
    var i: usize = 0;
    for (prefix_words) |w| {
        while (i < sql.len and (sql[i] == ' ' or sql[i] == '\t' or sql[i] == '\n' or sql[i] == '\r')) i += 1;
        if (i + w.len > sql.len or !std.ascii.eqlIgnoreCase(sql[i .. i + w.len], w)) return null;
        i += w.len;
    }
    while (i < sql.len and (sql[i] == ' ' or sql[i] == '\t' or sql[i] == '\n' or sql[i] == '\r')) i += 1;
    return if (i < sql.len) i else null;
}

pub fn redirectInsert(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![]const u8 {
    if (!std.ascii.startsWithIgnoreCase(std.mem.trimStart(u8, sql, " \t\r\n"), "INSERT")) return sql;
    const start = tableTokenStart(sql, &.{ "INSERT", "INTO" }) orelse return sql;
    var end = start;
    while (end < sql.len and sql[end] != ' ' and sql[end] != '\t' and sql[end] != '(' and sql[end] != '\n') end += 1;
    const name = std.mem.trim(u8, sql[start..end], "\"");
    if (!isParent(a, conn, name)) return sql;
    return replaceTable(a, sql, start, try std.fmt.allocPrint(a, "{s}__base", .{name}));
}

pub fn inheritedWrite(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    const al = sess.ext.alloc();
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const verb = w.next() orelse return null;
    if (std.ascii.eqlIgnoreCase(verb, "INSERT")) return null;
    const is_update = std.ascii.eqlIgnoreCase(verb, "UPDATE");
    const is_delete = std.ascii.eqlIgnoreCase(verb, "DELETE");
    if (!is_update and !is_delete) return null;
    const start = (if (is_update) tableTokenStart(sql, &.{"UPDATE"}) else tableTokenStart(sql, &.{ "DELETE", "FROM" })) orelse return null;
    var end = start;
    while (end < sql.len and sql[end] != ' ' and sql[end] != '\t' and sql[end] != '\n' and sql[end] != '\r') end += 1;
    const name = std.mem.trim(u8, sql[start..end], "\"");
    if (!isParent(al, conn, name)) return null;

    const targets = try targetsOf(al, conn, name);
    const wrap = txn == 'I' and !is_delete;
    if (wrap) {
        if (try common.execMessage(al, conn, "BEGIN TRANSACTION")) |msg| {
            try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), msg);
            return 'I';
        }
    }
    var total: u64 = 0;
    var failure: ?[]const u8 = null;
    for (targets) |target| {
        if (failure != null) break;
        if (txn == 'T') {
            try savepoint.trackTable(sess, conn, target);
        }
        if (is_delete) {
            if (try fk.fkDelete(sess, conn, target, common.whereOf(sql), txn, 0)) |msg| {
                failure = msg;
                break;
            }
        }
        const one = try replaceTable(al, sql, start, target);
        const z = try al.allocSentinel(u8, one.len, 0);
        @memcpy(z[0..one.len], one);
        var res: c.duckdb_result = undefined;
        if (c.duckdb_query(conn, z.ptr, &res) != c.DuckDBSuccess) {
            failure = try al.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
        } else {
            total += @intCast(c.duckdb_rows_changed(&res));
        }
        c.duckdb_destroy_result(&res);
    }
    if (wrap) {
        _ = try common.execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    }
    if (failure) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    var buf: [64]u8 = undefined;
    try wire.commandComplete(out, common.gpa, try std.fmt.bufPrint(&buf, "{s} {d}", .{ if (is_update) "UPDATE" else "DELETE", total }));
    return txn;
}

pub fn constraintAfterAdd(sql: []const u8) bool {
    if (std.ascii.findIgnoreCase(sql, " ADD CONSTRAINT ") != null) return true;
    const at = std.ascii.findIgnoreCase(sql, " ADD ") orelse return false;
    const rest = std.mem.trimStart(u8, sql[at + " ADD ".len ..], " \t\r\n");
    const kinds = [_][]const u8{ "UNIQUE", "CHECK", "PRIMARY KEY", "FOREIGN KEY" };
    for (kinds) |k| {
        if (std.ascii.startsWithIgnoreCase(rest, k)) return true;
    }
    return false;
}

pub fn alterInheritedParent(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ALTER")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "TABLE")) return null;
    const name = std.mem.trim(u8, w.next() orelse return null, "\"");
    const al = sess.ext.alloc();
    if (!isParent(al, conn, name)) return null;
    if (constraintAfterAdd(sql)) {
        const start = tableTokenStart(sql, &.{ "ALTER", "TABLE" }) orelse return null;
        const rewritten = try replaceTable(al, sql, start, try std.fmt.allocPrint(al, "{s}__base", .{name}));
        return alter.alterAddConstraintAs(out, sess, conn, rewritten, txn, name);
    }
    if (std.ascii.findIgnoreCase(sql, "ALTER COLUMN") != null) return alterColumnOnParent(out, sess, conn, name, sql, txn);
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ADD")) {
        try wire.errorResponse(out, common.gpa, "0A000", "this ALTER TABLE is not supported on an inheritance parent");
        return common.failed(txn);
    }
    var def = std.mem.trim(u8, w.rest(), " \t\r\n;");
    if (std.ascii.startsWithIgnoreCase(def, "COLUMN ")) def = std.mem.trimStart(u8, def["COLUMN ".len..], " \t\r\n");
    if (txn == 'I') {
        _ = try common.execMessage(al, conn, "BEGIN TRANSACTION");
    }
    var failure: ?[]const u8 = null;
    var logged: std.ArrayList([]const u8) = .empty;
    for (try targetsOf(al, conn, name)) |target| {
        const stmt = try std.fmt.allocPrint(al, "ALTER TABLE \"{s}\" ADD COLUMN {s}", .{ target, def });
        if (failure == null) failure = try common.execMessage(al, conn, stmt);
        try logged.append(al, stmt);
    }
    const view = try parentViewSql(al, conn, name);
    if (failure == null) failure = try common.execMessage(al, conn, view);
    try logged.append(al, view);
    if (failure == null and txn == 'T') {
        for (logged.items) |stmt| try sess.sp.ddl.append(al, .{ .sql = stmt });
    }
    if (txn == 'I') {
        _ = try common.execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    }
    if (failure) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    try wire.commandComplete(out, common.gpa, "ALTER TABLE");
    return txn;
}

pub fn createInherits(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE")) return null;
    const at = std.ascii.findIgnoreCase(sql, " INHERITS (") orelse return null;
    const al = sess.ext.alloc();
    const child = savepoint.createdTable(sql) orelse return null;
    const close_paren = std.mem.indexOfScalarPos(u8, sql, at + " INHERITS (".len, ')') orelse return null;
    const parent = std.mem.trim(u8, sql[at + " INHERITS (".len .. close_paren], " \t\r\n\"");
    if (!common.validName(child) or !common.validName(parent)) return null;
    const head = std.mem.indexOfScalar(u8, sql, '(') orelse return null;
    const close = std.mem.lastIndexOfScalar(u8, sql[0..at], ')') orelse return null;
    const own = std.mem.trim(u8, sql[head + 1 .. close], " \t\r\n");

    if (txn == 'I') {
        _ = try common.execMessage(al, conn, "BEGIN TRANSACTION");
    }
    const registry = "CREATE TABLE IF NOT EXISTS _pg_inherits(child VARCHAR, parent VARCHAR)";
    var failure: ?[]const u8 = try common.execMessage(al, conn, registry);
    var logged: std.ArrayList([]const u8) = .empty;
    try logged.append(al, registry);
    if (failure == null and !isParent(al, conn, parent)) {
        const rename = try std.fmt.allocPrint(al, "ALTER TABLE \"{s}\" RENAME TO \"{s}__base\"", .{ parent, parent });
        failure = try common.execMessage(al, conn, rename);
        try logged.append(al, rename);
    }
    const base = try std.fmt.allocPrint(al, "{s}__base", .{parent});
    if (failure == null) {
        const defs = columnDefs(al, conn, base) catch null;
        if (defs) |d| {
            const body = if (own.len > 0) try std.fmt.allocPrint(al, "{s}, {s}", .{ d, own }) else d;
            const create = try std.fmt.allocPrint(al, "CREATE TABLE \"{s}\" ({s})", .{ child, body });
            failure = try common.execMessage(al, conn, create);
            try logged.append(al, create);
            if (failure == null) {
                const link_row = try std.fmt.allocPrint(al, "INSERT INTO _pg_inherits VALUES ('{s}', '{s}')", .{ child, parent });
                failure = try common.execMessage(al, conn, link_row);
                try logged.append(al, link_row);
            }
            if (failure == null) {
                const view = try parentViewSql(al, conn, parent);
                failure = try common.execMessage(al, conn, view);
                try logged.append(al, view);
            }
            if (failure == null and txn == 'T') {
                for (logged.items) |stmt| try sess.sp.ddl.append(al, .{ .sql = stmt });
            }
        } else {
            failure = try al.dupe(u8, "cannot read the columns of the parent table");
        }
    }
    if (txn == 'I') {
        _ = try common.execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    }
    if (failure) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    try wire.commandComplete(out, common.gpa, "CREATE TABLE");
    return txn;
}

fn alterColumnOnParent(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, name: []const u8, sql: []const u8, txn: u8) !?u8 {
    const al = sess.ext.alloc();
    if (txn == 'I') _ = try common.execMessage(al, conn, "BEGIN TRANSACTION");
    var failure: ?[]const u8 = null;
    var logged: std.ArrayList(savepoint.DdlEntry) = .empty;
    const targets = try targetsOf(al, conn, name);
    for (try rewrite.alterStatements(al, sql)) |stmt| {
        const at = std.ascii.findIgnoreCase(stmt, "ALTER COLUMN") orelse {
            failure = try al.dupe(u8, "this ALTER TABLE is not supported on an inheritance parent");
            break;
        };
        for (targets) |target| {
            const each = try std.fmt.allocPrint(al, "ALTER TABLE \"{s}\" {s}", .{ target, stmt[at..] });
            if (failure == null) {
                const r = try alter.alterKeepingIndexes(al, conn, target, each, &logged);
                if (r.applied) {
                    failure = r.failure;
                } else {
                    failure = try common.execMessage(al, conn, each);
                    if (failure == null) try logged.append(al, .{ .sql = each });
                }
            }
        }
    }
    const view = try parentViewSql(al, conn, name);
    if (failure == null) failure = try common.execMessage(al, conn, view);
    try logged.append(al, .{ .sql = view });
    if (txn == 'I') _ = try common.execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    if (failure) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    if (txn == 'T') for (logged.items) |entry| try sess.sp.ddl.append(al, entry);
    try wire.commandComplete(out, common.gpa, "ALTER TABLE");
    return txn;
}
