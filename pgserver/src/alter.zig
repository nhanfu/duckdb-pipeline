const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const common = @import("common.zig");
const fk = @import("fk.zig");
const savepoint = @import("savepoint.zig");
const session = @import("session.zig");

pub fn alterAddConstraint(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ALTER")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "TABLE")) return null;
    const table = std.mem.trim(u8, w.next() orelse return null, "\"");
    if (!common.validName(table)) return null;
    var rest: []const u8 = undefined;
    if (std.ascii.findIgnoreCase(sql, "ADD CONSTRAINT ")) |at| {
        var named = std.mem.trimStart(u8, sql[at + "ADD CONSTRAINT ".len ..], " \t\r\n");
        const name_end = std.mem.indexOfAny(u8, named, " \t\r\n") orelse return null;
        rest = std.mem.trim(u8, named[name_end..], " \t\r\n;");
    } else {
        const at = std.ascii.findIgnoreCase(sql, " ADD ") orelse return null;
        rest = std.mem.trim(u8, sql[at + " ADD ".len ..], " \t\r\n;");
    }
    const kinds = [_][]const u8{ "UNIQUE", "CHECK", "PRIMARY KEY", "FOREIGN KEY" };
    var supported = false;
    for (kinds) |k| {
        if (std.ascii.startsWithIgnoreCase(rest, k)) supported = true;
    }
    if (!supported) return null;

    const al = sess.ext.alloc();
    const create = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_tables() WHERE table_name = '{s}'", .{table}))) orelse {
        try wire.errorResponse(out, common.gpa, "42P01", try std.fmt.allocPrint(al, "relation \"{s}\" does not exist", .{table}));
        return common.failed(txn);
    };
    const head = std.mem.indexOfScalar(u8, create, '(') orelse return null;
    const close = std.mem.lastIndexOfScalar(u8, create, ')') orelse return null;
    const fks = try fk.parseForeignKeys(al, try std.fmt.allocPrint(al, "CREATE TABLE x ({s})", .{rest}));
    const is_fk = std.ascii.startsWithIgnoreCase(rest, "FOREIGN KEY");
    const body = if (is_fk) create[head..] else try std.fmt.allocPrint(al, "{s}, {s}{s}", .{ create[head..close], try fk.stripActions(al, rest), create[close..] });
    const new_t = try std.fmt.allocPrint(al, "CREATE TABLE \"{s}\"{s}", .{ table, body });
    const index_list = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}'", .{table}));

    if (txn == 'T') {
        var known = false;
        for (sess.sp.touched.items) |t| {
            if (std.mem.eql(u8, t, table)) known = true;
        }
        if (!known) try sess.sp.touched.append(al, try al.dupe(u8, table));
        try savepoint.snapshotTable(sess, conn, table);
    }
    if (txn == 'I') {
        if (try common.execMessage(al, conn, "BEGIN TRANSACTION")) |msg| {
            try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), msg);
            return 'I';
        }
    }
    const deps = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT DISTINCT table_name FROM duckdb_constraints() WHERE constraint_type = 'FOREIGN KEY' AND referenced_table = '{s}' AND table_name <> '{s}'", .{ table, table }));
    var dep_sql: std.ArrayList([]const u8) = .empty;
    var dep_indexes: std.ArrayList([]const u8) = .empty;
    for (deps) |dep| {
        try dep_sql.append(al, (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_tables() WHERE table_name = '{s}'", .{dep}))) orelse return null);
        for (try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}'", .{dep}))) |ix| try dep_indexes.append(al, ix);
    }
    var failure: ?[]const u8 = null;
    for (deps) |dep| {
        if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "CREATE TABLE \"{s}__data\" AS SELECT * FROM \"{s}\"", .{ dep, dep }));
    }
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "CREATE TABLE \"{s}__data\" AS SELECT * FROM \"{s}\"", .{ table, table }));
    for (deps) |dep| {
        if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}\"", .{dep}));
    }
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}\"", .{table}));
    if (failure == null) failure = try common.execMessage(al, conn, new_t);
    for (dep_sql.items) |sql_dep| {
        if (failure == null) failure = try common.execMessage(al, conn, sql_dep);
    }
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" SELECT * FROM \"{s}__data\"", .{ table, table }));
    for (deps) |dep| {
        if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" SELECT * FROM \"{s}__data\"", .{ dep, dep }));
    }
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}__data\"", .{table}));
    for (deps) |dep| {
        if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}__data\"", .{dep}));
    }
    for (index_list) |ix| {
        if (failure == null) failure = try common.execMessage(al, conn, ix);
    }
    for (dep_indexes.items) |ix| {
        if (failure == null) failure = try common.execMessage(al, conn, ix);
    }
    if (failure == null and fks.len > 0) failure = try fk.fkValidate(al, conn, table, fks);
    if (txn == 'I') {
        if (failure != null) {
            _ = try common.execMessage(al, conn, "ROLLBACK");
        } else {
            _ = try common.execMessage(al, conn, "COMMIT");
        }
    }
    if (failure) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    if (fks.len > 0) {
        if (try fk.registerForeignKeys(al, conn, table, fks)) |msg| {
            try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
            return common.failed(txn);
        }
    }
    if (txn == 'T') {
        try sess.sp.ddl.append(al, .{ .sql = new_t, .drop_first = try al.dupe(u8, table) });
        for (deps, dep_sql.items) |dep, sql_dep| try sess.sp.ddl.append(al, .{ .sql = sql_dep, .drop_first = try al.dupe(u8, dep) });
    }
    try wire.commandComplete(out, common.gpa, "ALTER TABLE");
    return txn;
}
