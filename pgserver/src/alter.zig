const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const common = @import("common.zig");
const fk = @import("fk.zig");
const db = @import("db.zig");
const savepoint = @import("savepoint.zig");
const session = @import("session.zig");

fn checkNameTaken(al: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, name: []const u8) !bool {
    if (!common.tableExistsNow(al, conn, "_pg_cname")) return false;
    const found = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT count(*)::varchar FROM _pg_cname WHERE child = '{s}' AND conname = '{s}'", .{ table, name }))) orelse "0";
    return !std.mem.eql(u8, found, "0");
}

fn recordCheckName(sess: *session.Session, al: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, name: []const u8, kind: []const u8, expr: []const u8, txn: u8) !?[]const u8 {
    if (txn == 'T') try savepoint.trackTable(sess, conn, "_pg_cname");
    const quoted = try std.mem.replaceOwned(u8, al, expr, "'", "''");
    if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO _pg_cname (child, conname, kind, expr) VALUES ('{s}', '{s}', '{s}', '{s}')", .{ table, name, kind, quoted }))) |msg| return msg;
    try db.refreshFkCatalog(conn);
    return null;
}

fn dataColumns(al: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) ![]const u8 {
    return savepoint.plainColumns(al, conn, try std.fmt.allocPrint(al, "{s}__data", .{name}));
}

pub fn alterAddConstraint(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    return alterAddConstraintAs(out, sess, conn, sql, txn, null);
}

fn rebuildTable(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, al: std.mem.Allocator, table: []const u8, new_t: []const u8, index_list: []const []const u8, txn: u8, fks: []const fk.FkDef) !?u8 {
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
        if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "CREATE TABLE \"{s}__data\" AS SELECT {s} FROM \"{s}\"", .{ dep, try savepoint.plainColumns(al, conn, dep), dep }));
    }
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "CREATE TABLE \"{s}__data\" AS SELECT {s} FROM \"{s}\"", .{ table, try savepoint.plainColumns(al, conn, table), table }));
    for (deps) |dep| {
        if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}\"", .{dep}));
    }
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}\"", .{table}));
    if (failure == null) failure = try common.execMessage(al, conn, new_t);
    for (dep_sql.items) |sql_dep| {
        if (failure == null) failure = try common.execMessage(al, conn, sql_dep);
    }
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" ({s}) SELECT {s} FROM \"{s}__data\"", .{ table, try dataColumns(al, conn, table), try dataColumns(al, conn, table), table }));
    for (deps) |dep| {
        if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" ({s}) SELECT {s} FROM \"{s}__data\"", .{ dep, try dataColumns(al, conn, dep), try dataColumns(al, conn, dep), dep }));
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
    if (txn == 'T') {
        try sess.sp.ddl.append(al, .{ .sql = new_t, .drop_first = try al.dupe(u8, table) });
        for (deps, dep_sql.items) |dep, sql_dep| try sess.sp.ddl.append(al, .{ .sql = sql_dep, .drop_first = try al.dupe(u8, dep) });
        for (index_list) |ix| try sess.sp.ddl.append(al, .{ .sql = ix });
        for (dep_indexes.items) |ix| try sess.sp.ddl.append(al, .{ .sql = ix });
    }
    return null;
}

pub fn alterAddConstraintAs(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8, logical: ?[]const u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ALTER")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "TABLE")) return null;
    const table = std.mem.trim(u8, w.next() orelse return null, "\"");
    if (!common.validName(table)) return null;
    var rest: []const u8 = undefined;
    var cname: []const u8 = "";
    if (std.ascii.findIgnoreCase(sql, "ADD CONSTRAINT ")) |at| {
        var named = std.mem.trimStart(u8, sql[at + "ADD CONSTRAINT ".len ..], " \t\r\n");
        const name_end = std.mem.indexOfAny(u8, named, " \t\r\n") orelse return null;
        cname = std.mem.trim(u8, named[0..name_end], "\"");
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
    const named_kind: []const u8 = if (std.ascii.startsWithIgnoreCase(rest, "CHECK")) "c" else if (std.ascii.startsWithIgnoreCase(rest, "UNIQUE")) "u" else "";
    const named_check = named_kind.len > 0 and cname.len > 0;
    const record_as = logical orelse table;
    if (named_check and try checkNameTaken(al, conn, record_as, cname)) {
        try wire.errorResponse(out, common.gpa, "42710", try std.fmt.allocPrint(al, "constraint \"{s}\" for relation \"{s}\" already exists", .{ cname, record_as }));
        return common.failed(txn);
    }
    const index_list = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}'", .{table}));

    if (try rebuildTable(out, sess, conn, al, table, new_t, index_list, txn, fks)) |r| return r;
    if (fks.len > 0) {
        if (try fk.registerForeignKeys(al, conn, table, fks)) |msg| {
            try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
            return common.failed(txn);
        }
    }
    if (named_check) {
        if (try recordCheckName(sess, al, conn, record_as, cname, named_kind, rest, txn)) |msg| {
            try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
            return common.failed(txn);
        }
    }
    try wire.commandComplete(out, common.gpa, "ALTER TABLE");
    return txn;
}

const TypeChange = struct { col: []const u8, type_sql: []const u8, using: []const u8, drop_default: bool, not_null: i8 = 0 };

fn splitTopLevel(a: std.mem.Allocator, s: []const u8) ![][]const u8 {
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
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' => if (depth == 0) {
                try out.append(a, std.mem.trim(u8, s[start..i], " \t\r\n"));
                start = i + 1;
            },
            else => {},
        }
    }
    try out.append(a, std.mem.trim(u8, s[start..], " \t\r\n"));
    return out.items;
}

fn columnTail(rest: []const u8) usize {
    const keys = [_][]const u8{ " NOT NULL", " DEFAULT ", " PRIMARY", " UNIQUE", " CHECK", " REFERENCES", " COLLATE", " GENERATED" };
    var best: usize = rest.len;
    for (keys) |k| {
        if (std.ascii.findIgnoreCasePos(rest, 0, k)) |at| {
            if (at < best) best = at;
        }
    }
    return best;
}

fn stripDefault(a: std.mem.Allocator, tail: []const u8) ![]const u8 {
    const at = std.ascii.findIgnoreCase(tail, " DEFAULT ") orelse return tail;
    const after = tail[at + " DEFAULT ".len ..];
    const keys = [_][]const u8{ " NOT NULL", " PRIMARY", " UNIQUE", " CHECK", " REFERENCES" };
    var end: usize = after.len;
    for (keys) |k| {
        if (std.ascii.findIgnoreCasePos(after, 0, k)) |e| {
            if (e < end) end = e;
        }
    }
    return std.fmt.allocPrint(a, "{s}{s}", .{ tail[0..at], after[end..] });
}

fn columnNameOf(seg: []const u8) []const u8 {
    if (seg.len > 0 and seg[0] == '"') {
        const close = std.mem.indexOfScalarPos(u8, seg, 1, '"') orelse return seg;
        return seg[1..close];
    }
    const end = std.mem.indexOfAny(u8, seg, " \t") orelse seg.len;
    return seg[0..end];
}

pub const Rebuilt = struct { applied: bool, failure: ?[]const u8 = null };

pub fn alterKeepingIndexes(al: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, sql: []const u8, log: *std.ArrayList(savepoint.DdlEntry)) !Rebuilt {
    const names = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT index_name FROM duckdb_indexes() WHERE table_name = '{s}' ORDER BY index_name", .{table}));
    const checks = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT constraint_name FROM duckdb_constraints() WHERE table_name = '{s}' AND constraint_type = 'CHECK'", .{table}));
    if (names.len == 0 and checks.len == 0) return .{ .applied = false };
    const defs = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}' ORDER BY index_name", .{table}));
    const create = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_tables() WHERE table_name = '{s}'", .{table}))) orelse return .{ .applied = false };
    const head = std.mem.indexOfScalar(u8, create, '(') orelse return .{ .applied = false };
    const close = std.mem.lastIndexOfScalar(u8, create, ')') orelse return .{ .applied = false };

    var changes: std.ArrayList(TypeChange) = .empty;
    var pieces = std.mem.splitScalar(u8, sql, ';');
    while (pieces.next()) |raw| {
        const piece = std.mem.trim(u8, raw, " \t\r\n");
        if (piece.len == 0) continue;
        const at = std.ascii.findIgnoreCase(piece, "ALTER COLUMN ") orelse return .{ .applied = false };
        const after_kw = piece[at + "ALTER COLUMN ".len ..];
        const sp = std.mem.indexOfAny(u8, after_kw, " \t") orelse return .{ .applied = false };
        const col = std.mem.trim(u8, after_kw[0..sp], "\"");
        const action = std.mem.trim(u8, after_kw[sp..], " \t");
        var idx: ?usize = null;
        for (changes.items, 0..) |ch, n| {
            if (std.mem.eql(u8, ch.col, col)) idx = n;
        }
        if (idx == null) {
            try changes.append(al, .{ .col = try al.dupe(u8, col), .type_sql = "", .using = "", .drop_default = false, .not_null = 0 });
            idx = changes.items.len - 1;
        }
        const ch = &changes.items[idx.?];
        if (std.ascii.startsWithIgnoreCase(action, "DROP DEFAULT")) {
            ch.drop_default = true;
        } else if (std.ascii.eqlIgnoreCase(action, "SET NOT NULL")) {
            ch.not_null = 1;
        } else if (std.ascii.eqlIgnoreCase(action, "DROP NOT NULL")) {
            ch.not_null = -1;
        } else if (std.ascii.startsWithIgnoreCase(action, "TYPE ")) {
            const spec = std.mem.trim(u8, action["TYPE ".len..], " \t");
            if (std.ascii.findIgnoreCase(spec, " USING ")) |u| {
                ch.type_sql = std.mem.trim(u8, spec[0..u], " \t");
                ch.using = std.mem.trim(u8, spec[u + " USING ".len ..], " \t");
            } else {
                ch.type_sql = spec;
                ch.using = try std.fmt.allocPrint(al, "\"{s}\"::{s}", .{ col, spec });
            }
        } else return .{ .applied = false };
    }
    if (changes.items.len == 0) return .{ .applied = false };

    var body: std.ArrayList(u8) = .empty;
    for (try splitTopLevel(al, create[head + 1 .. close]), 0..) |seg, n| {
        if (n > 0) try body.appendSlice(al, ", ");
        var replaced = false;
        for (changes.items) |ch| {
            if (!std.mem.eql(u8, columnNameOf(seg), ch.col)) continue;
            const name_end = if (seg[0] == '"') (std.mem.indexOfScalarPos(u8, seg, 1, '"') orelse seg.len) + 1 else (std.mem.indexOfAny(u8, seg, " \t") orelse seg.len);
            const rest = std.mem.trim(u8, seg[name_end..], " \t");
            const cut = columnTail(rest);
            const old_type = std.mem.trim(u8, rest[0..cut], " \t");
            var tail = rest[cut..];
            if (ch.drop_default) tail = try stripDefault(al, tail);
            if (ch.not_null == 1 and std.ascii.findIgnoreCase(tail, " NOT NULL") == null) tail = try std.fmt.allocPrint(al, " NOT NULL{s}", .{tail});
            if (ch.not_null == -1) if (std.ascii.findIgnoreCase(tail, " NOT NULL")) |at| {
                tail = try std.fmt.allocPrint(al, "{s}{s}", .{ tail[0..at], tail[at + " NOT NULL".len ..] });
            };
            const new_type = if (ch.type_sql.len > 0) ch.type_sql else old_type;
            try body.appendSlice(al, try std.fmt.allocPrint(al, "\"{s}\" {s}{s}", .{ ch.col, new_type, tail }));
            replaced = true;
            break;
        }
        if (!replaced) try body.appendSlice(al, seg);
    }
    const new_create = try std.fmt.allocPrint(al, "{s}{s}{s}", .{ create[0 .. head + 1], body.items, create[close..] });

    var select: std.ArrayList(u8) = .empty;
    const cols = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT column_name FROM duckdb_columns() WHERE table_name = '{s}' ORDER BY column_index", .{table}));
    var n: usize = 0;
    for (cols) |col| {
        if (std.mem.startsWith(u8, col, "__pu_")) continue;
        defer n += 1;
        if (n > 0) try select.appendSlice(al, ", ");
        var done = false;
        for (changes.items) |ch| {
            if (ch.type_sql.len > 0 and std.mem.eql(u8, ch.col, col)) {
                try select.appendSlice(al, try std.fmt.allocPrint(al, "({s}) AS \"{s}\"", .{ ch.using, col }));
                done = true;
            }
        }
        if (!done) try select.appendSlice(al, try std.fmt.allocPrint(al, "\"{s}\"", .{col}));
    }

    var failure: ?[]const u8 = null;
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "CREATE TABLE \"{s}__alt\" AS SELECT {s} FROM \"{s}\"", .{ table, try savepoint.plainColumns(al, conn, table), table }));
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}\"", .{table}));
    if (failure == null) failure = try common.execMessage(al, conn, new_create);
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" SELECT {s} FROM \"{s}__alt\"", .{ table, select.items, table }));
    if (failure == null) failure = try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}__alt\"", .{table}));
    for (defs) |def| {
        if (failure == null) failure = try common.execMessage(al, conn, def);
    }
    if (failure == null) {
        try log.append(al, .{ .sql = new_create, .drop_first = try al.dupe(u8, table) });
        for (defs) |def| try log.append(al, .{ .sql = try al.dupe(u8, def) });
    }
    return .{ .applied = true, .failure = failure };
}

pub fn alterTypeKeepingIndexes(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ALTER")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "TABLE")) return null;
    const table = std.mem.trim(u8, w.next() orelse return null, "\"");
    if (!common.validName(table)) return null;
    if (std.ascii.findIgnoreCase(sql, " TYPE ") == null and std.ascii.findIgnoreCase(sql, " NOT NULL") == null) return null;
    const al = sess.ext.alloc();
    const constrained = (try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT index_name FROM duckdb_indexes() WHERE table_name = '{s}' UNION ALL SELECT constraint_name FROM duckdb_constraints() WHERE table_name = '{s}' AND constraint_type = 'CHECK'", .{ table, table }))).len > 0;
    if (!constrained) return null;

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
    var log: std.ArrayList(savepoint.DdlEntry) = .empty;
    const r = try alterKeepingIndexes(al, conn, table, sql, &log);
    var failure = r.failure;
    if (!r.applied) {
        failure = try common.execMessage(al, conn, sql);
        if (failure == null) try log.append(al, .{ .sql = try al.dupe(u8, sql) });
    }
    if (txn == 'I') {
        _ = try common.execMessage(al, conn, if (failure != null) "ROLLBACK" else "COMMIT");
    }
    if (failure) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    if (txn == 'T') for (log.items) |entry| try sess.sp.ddl.append(al, entry);
    try wire.commandComplete(out, common.gpa, "ALTER TABLE");
    return txn;
}

pub fn commentOnConstraint(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "COMMENT")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ON")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "CONSTRAINT")) return null;
    const name = std.mem.trim(u8, w.next() orelse return null, "\"");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ON")) return null;
    const table = std.mem.trim(u8, w.next() orelse return null, "\"");
    const is_at = std.ascii.findIgnoreCase(sql, " IS ") orelse return null;
    const lit = std.mem.trim(u8, sql[is_at + " IS ".len ..], " \t\r\n;");
    if (lit.len < 2 or lit[0] != '\'' or lit[lit.len - 1] != '\'') return null;
    const al = sess.ext.alloc();
    if (!common.tableExistsNow(al, conn, "_pg_cname")) return null;
    if (txn == 'T') try savepoint.trackTable(sess, conn, "_pg_cname");
    if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "UPDATE _pg_cname SET def = {s} WHERE child = '{s}' AND conname = '{s}'", .{ lit, table, name }))) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    try wire.commandComplete(out, common.gpa, "COMMENT");
    return txn;
}

pub fn dropCheckConstraint(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ALTER")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "TABLE")) return null;
    const table = std.mem.trim(u8, w.next() orelse return null, "\"");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "DROP")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "CONSTRAINT")) return null;
    var tok = w.next() orelse return null;
    var if_exists = false;
    if (std.ascii.eqlIgnoreCase(tok, "IF")) {
        if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "EXISTS")) return null;
        if_exists = true;
        tok = w.next() orelse return null;
    }
    const name = std.mem.trim(u8, tok, "\"; ");
    const al = sess.ext.alloc();
    if (!common.tableExistsNow(al, conn, "_pg_cname")) return null;
    const row = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT kind || '|' || expr FROM _pg_cname WHERE child = '{s}' AND conname = '{s}'", .{ table, name }))) orelse {
        return try dropUniqueConstraint(out, sess, conn, al, table, name, if_exists, txn);
    };
    const bar = std.mem.indexOfScalar(u8, row, '|') orelse return null;
    if (!std.mem.eql(u8, row[0..bar], "c")) return null;
    const expr = row[bar + 1 ..];
    const create = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_tables() WHERE table_name = '{s}'", .{table}))) orelse return null;
    const head = std.mem.indexOfScalar(u8, create, '(') orelse return null;
    const found = findCheckClause(create, expr) orelse {
        try wire.errorResponse(out, common.gpa, "0A000", try std.fmt.allocPrint(al, "cannot drop constraint \"{s}\" on table \"{s}\"", .{ name, table }));
        return common.failed(txn);
    };
    const new_t = try std.fmt.allocPrint(al, "CREATE TABLE \"{s}\"{s}{s}", .{ table, create[head..found.start], create[found.end..] });
    const index_list = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}'", .{table}));
    if (txn == 'T') try savepoint.trackTable(sess, conn, "_pg_cname");
    if (try rebuildTable(out, sess, conn, al, table, new_t, index_list, txn, &.{})) |r| return r;
    if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DELETE FROM _pg_cname WHERE child = '{s}' AND conname = '{s}'", .{ table, name }))) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    try db.refreshFkCatalog(conn);
    try wire.commandComplete(out, common.gpa, "ALTER TABLE");
    return txn;
}

fn dropUniqueConstraint(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, al: std.mem.Allocator, table: []const u8, name: []const u8, if_exists: bool, txn: u8) !?u8 {
    const cols = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT array_to_string(constraint_column_names, ',') FROM duckdb_constraints() WHERE table_name = '{s}' AND constraint_type = 'UNIQUE' AND constraint_name = '{s}'", .{ table, name }))) orelse {
        if (if_exists) {
            try wire.commandComplete(out, common.gpa, "ALTER TABLE");
            return txn;
        }
        try wire.errorResponse(out, common.gpa, "42704", try std.fmt.allocPrint(al, "constraint \"{s}\" of relation \"{s}\" does not exist", .{ name, table }));
        return common.failed(txn);
    };
    const create = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_tables() WHERE table_name = '{s}'", .{table}))) orelse return null;
    const head = std.mem.indexOfScalar(u8, create, '(') orelse return null;
    var want_buf: [512]u8 = undefined;
    const want = compactColumns(cols, &want_buf);
    var from: usize = head;
    while (std.mem.indexOfPos(u8, create, from, "UNIQUE")) |p| {
        from = p + 6;
        var open = p + 6;
        while (open < create.len and create[open] == ' ') open += 1;
        if (open >= create.len or create[open] != '(') continue;
        const close = std.mem.indexOfScalarPos(u8, create, open, ')') orelse break;
        var got_buf: [512]u8 = undefined;
        if (!std.mem.eql(u8, compactColumns(create[open + 1 .. close], &got_buf), want)) continue;
        var start = p;
        var back = p;
        while (back > head and create[back - 1] == ' ') back -= 1;
        if (back > head and create[back - 1] == ',') start = back - 1;
        const new_t = try std.fmt.allocPrint(al, "CREATE TABLE \"{s}\"{s}{s}", .{ table, create[head..start], create[close + 1 ..] });
        const index_list = try common.queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}'", .{table}));
        if (try rebuildTable(out, sess, conn, al, table, new_t, index_list, txn, &.{})) |r| return r;
        try db.refreshFkCatalog(conn);
        try wire.commandComplete(out, common.gpa, "ALTER TABLE");
        return txn;
    }
    try wire.errorResponse(out, common.gpa, "0A000", try std.fmt.allocPrint(al, "cannot drop constraint \"{s}\" on table \"{s}\"", .{ name, table }));
    return common.failed(txn);
}

fn compactColumns(text: []const u8, buf: []u8) []const u8 {
    var n: usize = 0;
    for (text) |ch| {
        if (ch == ' ' or ch == '"' or ch == '\n' or ch == '\t') continue;
        if (n >= buf.len) break;
        buf[n] = ch;
        n += 1;
    }
    return buf[0..n];
}

const CheckSpan = struct { start: usize, end: usize };

fn findCheckClause(create: []const u8, expr: []const u8) ?CheckSpan {
    var want_buf: [512]u8 = undefined;
    var got_buf: [512]u8 = undefined;
    const want = normalizeCheck(expr, &want_buf);
    var from: usize = 0;
    while (std.mem.indexOfPos(u8, create, from, "CHECK")) |p| {
        from = p + 5;
        var open = p + 5;
        while (open < create.len and create[open] == ' ') open += 1;
        if (open >= create.len or create[open] != '(') continue;
        var depth: usize = 0;
        var end = open;
        while (end < create.len) : (end += 1) {
            if (create[end] == '(') depth += 1;
            if (create[end] == ')') {
                depth -= 1;
                if (depth == 0) break;
            }
        }
        if (end >= create.len) return null;
        end += 1;
        if (!std.mem.eql(u8, normalizeCheck(create[p..end], &got_buf), want)) continue;
        var start = p;
        while (start > 0 and create[start - 1] == ' ') start -= 1;
        if (start > 0 and create[start - 1] == ',') start -= 1;
        return .{ .start = start, .end = end };
    }
    return null;
}

fn normalizeCheck(clause: []const u8, buf: []u8) []const u8 {
    var n: usize = 0;
    for (clause) |ch| {
        if (ch == ' ' or ch == '\n' or ch == '\t') continue;
        if (n < buf.len) {
            buf[n] = ch;
            n += 1;
        }
    }
    var body = buf[0..n];
    if (std.mem.startsWith(u8, body, "CHECK")) body = body[5..];
    while (body.len >= 2 and body[0] == '(' and body[body.len - 1] == ')' and balancedOuter(body)) body = body[1 .. body.len - 1];
    return body;
}

fn balancedOuter(s: []const u8) bool {
    var depth: usize = 0;
    for (s, 0..) |ch, i| {
        if (ch == '(') depth += 1;
        if (ch == ')') {
            depth -= 1;
            if (depth == 0 and i != s.len - 1) return false;
        }
    }
    return depth == 0;
}
