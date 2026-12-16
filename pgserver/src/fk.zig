const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const common = @import("common.zig");
const db = @import("db.zig");
const savepoint = @import("savepoint.zig");
const session = @import("session.zig");

pub const FkDef = struct { child_col: []const u8, parent: []const u8, parent_col: []const u8, action: []const u8 };

pub fn actionAt(sql: []const u8, from: usize) ?struct { text: []const u8, end: usize } {
    var i = from;
    while (i < sql.len and sql[i] == ' ') i += 1;
    const words = [_][]const u8{ "CASCADE", "SET NULL", "SET DEFAULT", "RESTRICT", "NO ACTION" };
    for (words) |w| {
        if (i + w.len <= sql.len and std.ascii.eqlIgnoreCase(sql[i .. i + w.len], w)) {
            return .{ .text = w, .end = i + w.len };
        }
    }
    return null;
}

pub fn parseForeignKeys(a: std.mem.Allocator, sql: []const u8) ![]FkDef {
    var out: std.ArrayList(FkDef) = .empty;
    const head = std.mem.indexOfScalar(u8, sql, '(') orelse 0;
    var pos: usize = 0;
    while (std.ascii.findIgnoreCasePos(sql, pos, "REFERENCES")) |ref| {
        const r = refClause(sql, ref) orelse {
            pos = ref + "REFERENCES".len;
            continue;
        };
        pos = r.end;
        const item_start = blk: {
            const last_comma = std.mem.lastIndexOfScalar(u8, sql[0..ref], ',');
            const from = if (last_comma) |lc| lc + 1 else head + 1;
            break :blk @max(from, head + 1);
        };
        const item = sql[item_start..ref];
        const child_col = if (std.ascii.findIgnoreCase(item, "FOREIGN KEY")) |fk_at|
            common.between(sql, item_start + fk_at + "FOREIGN KEY".len, '(', ')') orelse continue
        else blk: {
            const t = std.mem.trim(u8, item, " \t\r\n");
            const end = std.mem.indexOfAny(u8, t, " \t\r\n") orelse t.len;
            break :blk std.mem.trim(u8, t[0..end], "\"");
        };
        try out.append(a, .{ .child_col = child_col, .parent = r.parent, .parent_col = r.parent_col, .action = r.action });
    }
    return out.items;
}

pub fn stripActions(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < sql.len) {
        const od = std.ascii.findIgnoreCasePos(sql, i, "ON DELETE ");
        const ou = std.ascii.findIgnoreCasePos(sql, i, "ON UPDATE ");
        const next = if (od) |d| (if (ou) |u| @min(d, u) else d) else ou orelse {
            try out.appendSlice(a, sql[i..]);
            break;
        };
        const kw_len: usize = if (od != null and od.? == next) "ON DELETE ".len else "ON UPDATE ".len;
        const act = actionAt(sql, next + kw_len) orelse {
            try out.appendSlice(a, sql[i .. next + kw_len]);
            i = next + kw_len;
            continue;
        };
        try out.appendSlice(a, sql[i..next]);
        i = act.end;
    }
    return out.items;
}

pub fn registerForeignKeys(a: std.mem.Allocator, conn: c.duckdb_connection, child: []const u8, fks: []const FkDef) !?[]const u8 {
    if (fks.len == 0) return null;
    if (common.execMessage(a, conn, "CREATE TABLE IF NOT EXISTS _pg_fk(child VARCHAR, child_col VARCHAR, parent VARCHAR, parent_col VARCHAR, action VARCHAR)") catch null) |msg| return msg;
    for (fks) |fk0| {
        var fk = fk0;
        fk.parent_col = (try resolvedParentCol(a, conn, fk.parent, fk.parent_col)) orelse return try std.fmt.allocPrint(a, "there is no unique constraint matching given keys for referenced table \"{s}\"", .{fk.parent});
        if (try common.execMessage(a, conn, try std.fmt.allocPrint(a, "INSERT INTO _pg_fk VALUES ('{s}', '{s}', '{s}', '{s}', '{s}')", .{ child, fk.child_col, fk.parent, fk.parent_col, fk.action }))) |msg| return msg;
    }
    try db.refreshFkCatalog(conn);
    return null;
}

pub fn fkDelete(sess: *session.Session, conn: c.duckdb_connection, table: []const u8, where: []const u8, txn: u8, depth: usize) !?[]const u8 {
    const al = sess.ext.alloc();
    if (depth > 32) return "a foreign key cascade is nested too deep";
    if (!common.tableExistsNow(al, conn, "_pg_fk")) return null;
    var res = (try common.queryRows(al, conn, try std.fmt.allocPrint(al, "SELECT child, child_col, parent_col, action FROM _pg_fk WHERE parent = '{s}'", .{table}))) orelse return null;
    defer c.duckdb_destroy_result(&res);
    const n: usize = @intCast(c.duckdb_row_count(&res));
    for (0..n) |row| {
        var cells: [4][]const u8 = undefined;
        for (0..4) |col| {
            const v = c.duckdb_value_varchar(&res, @intCast(col), @intCast(row));
            defer c.duckdb_free(v);
            cells[col] = try al.dupe(u8, std.mem.span(v));
        }
        const child = cells[0];
        const child_col = cells[1];
        const parent_col = cells[2];
        const action = cells[3];
        const cond = try std.fmt.allocPrint(al, "\"{s}\" IN (SELECT \"{s}\" FROM \"{s}\" WHERE {s})", .{ child_col, parent_col, table, where });
        if (std.mem.eql(u8, action, "RESTRICT") or std.mem.eql(u8, action, "NO ACTION")) {
            const left = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT count(*)::varchar FROM \"{s}\" WHERE {s}", .{ child, cond }))) orelse "0";
            if (!std.mem.eql(u8, left, "0")) return try std.fmt.allocPrint(al, "update or delete on table \"{s}\" violates foreign key constraint on table \"{s}\"", .{ table, child });
        } else if (std.mem.eql(u8, action, "SET DEFAULT")) {
            if (txn == 'T') try savepoint.trackTable(sess, conn, child);
            if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "UPDATE \"{s}\" SET \"{s}\" = DEFAULT WHERE {s}", .{ child, child_col, cond }))) |msg| return msg;
        } else if (std.mem.eql(u8, action, "CASCADE")) {
            if (try fkDelete(sess, conn, child, cond, txn, depth + 1)) |msg| return msg;
            if (txn == 'T') try savepoint.trackTable(sess, conn, child);
            if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DELETE FROM \"{s}\" WHERE {s}", .{ child, cond }))) |msg| return msg;
        } else if (std.mem.eql(u8, action, "SET NULL")) {
            if (txn == 'T') try savepoint.trackTable(sess, conn, child);
            if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "UPDATE \"{s}\" SET \"{s}\" = NULL WHERE {s}", .{ child, child_col, cond }))) |msg| return msg;
        }
    }
    return null;
}

pub fn deleteEffects(sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?[]const u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "DELETE")) return null;
    const table = savepoint.writeTarget(sql) orelse return null;
    return fkDelete(sess, conn, table, common.whereOf(sql), txn, 0);
}

pub fn createWithForeignKeys(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE")) return null;
    if (std.ascii.findIgnoreCase(sql, "REFERENCES") == null) return null;
    if (std.ascii.findIgnoreCase(sql, " INHERITS (") != null) return null;
    const al = sess.ext.alloc();
    const child = savepoint.createdTable(sql) orelse return null;
    const fks = try parseForeignKeys(al, sql);
    const stripped = try stripForeignKeys(al, sql);
    if (txn == 'I') _ = try common.execMessage(al, conn, "BEGIN TRANSACTION");
    var failure = try common.execMessage(al, conn, stripped);
    if (failure == null) failure = try registerForeignKeys(al, conn, child, fks);
    if (txn == 'I') _ = try common.execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    if (failure) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    if (txn == 'T') {
        try session.logNextvalSequences(sess, stripped);
        try sess.sp.ddl.append(al, .{ .sql = stripped });
    }
    try wire.commandComplete(out, common.gpa, "CREATE TABLE");
    return txn;
}

pub const FkRow = struct { child: []const u8, child_col: []const u8, parent: []const u8, parent_col: []const u8, action: []const u8 };

pub fn fkRowsWhere(a: std.mem.Allocator, conn: c.duckdb_connection, column: []const u8, value: []const u8) ![]FkRow {
    if (!common.tableExistsNow(a, conn, "_pg_fk")) return &.{};
    var res = (try common.queryRows(a, conn, try std.fmt.allocPrint(a, "SELECT child, child_col, parent, parent_col, action FROM _pg_fk WHERE {s} = '{s}'", .{ column, value }))) orelse return &.{};
    defer c.duckdb_destroy_result(&res);
    const n: usize = @intCast(c.duckdb_row_count(&res));
    const out = try a.alloc(FkRow, n);
    for (0..n) |row| {
        var cells: [5][]const u8 = undefined;
        for (0..5) |col| {
            const v = c.duckdb_value_varchar(&res, @intCast(col), @intCast(row));
            defer c.duckdb_free(v);
            cells[col] = try a.dupe(u8, std.mem.span(v));
        }
        out[row] = .{ .child = cells[0], .child_col = cells[1], .parent = cells[2], .parent_col = cells[3], .action = cells[4] };
    }
    return out;
}

pub const RefClause = struct { parent: []const u8, parent_col: []const u8, action: []const u8, end: usize };

pub fn refClause(sql: []const u8, ref: usize) ?RefClause {
    var pos = ref + "REFERENCES".len;
    while (pos < sql.len and sql[pos] == ' ') pos += 1;
    const name_start = pos;
    while (pos < sql.len and std.mem.indexOfScalar(u8, " \t\r\n(,)", sql[pos]) == null) pos += 1;
    const parent = std.mem.trim(u8, sql[name_start..pos], "\"");
    if (parent.len == 0) return null;
    while (pos < sql.len and (sql[pos] == ' ' or sql[pos] == '\n' or sql[pos] == '\t')) pos += 1;
    var parent_col: []const u8 = "";
    if (pos < sql.len and sql[pos] == '(') {
        const close = std.mem.indexOfScalarPos(u8, sql, pos, ')') orelse return null;
        parent_col = std.mem.trim(u8, sql[pos + 1 .. close], " \t\r\n\"");
        pos = close + 1;
    }
    var action: []const u8 = "NO ACTION";
    var end = pos;
    while (true) {
        var i = end;
        while (i < sql.len and (sql[i] == ' ' or sql[i] == '\n' or sql[i] == '\t')) i += 1;
        if (std.ascii.startsWithIgnoreCase(sql[i..], "ON DELETE ")) {
            const act = actionAt(sql, i + "ON DELETE ".len) orelse break;
            action = act.text;
            end = act.end;
        } else if (std.ascii.startsWithIgnoreCase(sql[i..], "ON UPDATE ")) {
            const act = actionAt(sql, i + "ON UPDATE ".len) orelse break;
            end = act.end;
        } else break;
    }
    return .{ .parent = parent, .parent_col = parent_col, .action = action, .end = end };
}

pub fn fkClauseEnd(sql: []const u8, from: usize) ?usize {
    const ref = std.ascii.findIgnoreCasePos(sql, from, "REFERENCES") orelse return null;
    return (refClause(sql, ref) orelse return null).end;
}

pub fn stripForeignKeys(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var cur: []const u8 = sql;
    while (std.ascii.findIgnoreCase(cur, "FOREIGN KEY")) |f| {
        const end0 = fkClauseEnd(cur, f) orelse break;
        var start = f;
        var b = f;
        while (b > 0 and (cur[b - 1] == ' ' or cur[b - 1] == '\n' or cur[b - 1] == '\t' or cur[b - 1] == '\r')) b -= 1;
        var end = end0;
        if (b > 0 and cur[b - 1] == ',') {
            start = b - 1;
        } else {
            var e = end0;
            while (e < cur.len and (cur[e] == ' ' or cur[e] == '\n' or cur[e] == '\t' or cur[e] == '\r')) e += 1;
            if (e < cur.len and cur[e] == ',') end = e + 1;
        }
        cur = try std.fmt.allocPrint(a, "{s}{s}", .{ cur[0..start], cur[end..] });
    }
    while (std.ascii.findIgnoreCase(cur, "REFERENCES")) |ref| {
        const end = fkClauseEnd(cur, ref) orelse break;
        var start = ref;
        while (start > 0 and cur[start - 1] == ' ') start -= 1;
        cur = try std.fmt.allocPrint(a, "{s}{s}", .{ cur[0..start], cur[end..] });
    }
    return try a.dupe(u8, cur);
}

pub fn fkInvolved(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, is_update: bool) bool {
    const as_child = fkRowsWhere(a, conn, "child", table) catch return false;
    if (as_child.len > 0) return true;
    if (!is_update) return false;
    const as_parent = fkRowsWhere(a, conn, "parent", table) catch return false;
    return as_parent.len > 0;
}

pub fn mentionsColumn(text: []const u8, col: []const u8) bool {
    if (col.len == 0) return false;
    var i: usize = 0;
    while (std.ascii.findIgnoreCasePos(text, i, col)) |p| {
        const before_ok = p == 0 or !common.isIdentByte(text[p - 1]);
        const after = p + col.len;
        const after_ok = after >= text.len or !common.isIdentByte(text[after]);
        if (before_ok and after_ok) return true;
        i = p + 1;
    }
    return false;
}

pub fn setClauseOf(sql: []const u8) []const u8 {
    const start = std.ascii.findIgnoreCase(sql, " SET ") orelse return sql;
    const end = std.ascii.findIgnoreCasePos(sql, start, " WHERE ") orelse sql.len;
    return sql[start..end];
}

pub fn maxRowid(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) i64 {
    const cell = (common.firstCell(a, conn, std.fmt.allocPrint(a, "SELECT coalesce(max(rowid), -1)::varchar FROM \"{s}\"", .{table}) catch return -1) catch return -1) orelse return -1;
    return std.fmt.parseInt(i64, cell, 10) catch -1;
}

pub fn resolvedParentCol(a: std.mem.Allocator, conn: c.duckdb_connection, parent: []const u8, col: []const u8) !?[]const u8 {
    if (col.len > 0) return col;
    return try common.firstCell(a, conn, try std.fmt.allocPrint(a, "SELECT array_to_string(constraint_column_names, ',') FROM duckdb_constraints() WHERE constraint_type = 'PRIMARY KEY' AND table_name = '{s}'", .{parent}));
}

pub fn orphanCount(a: std.mem.Allocator, conn: c.duckdb_connection, r: FkRow, since: i64) !?[]const u8 {
    const pc = (try resolvedParentCol(a, conn, r.parent, r.parent_col)) orelse return null;
    const filter = if (since >= 0) try std.fmt.allocPrint(a, " AND x.rowid > {d}", .{since}) else "";
    return try common.firstCell(a, conn, try std.fmt.allocPrint(a, "SELECT count(*)::varchar FROM \"{s}\" x WHERE x.\"{s}\" IS NOT NULL AND NOT EXISTS (SELECT 1 FROM \"{s}\" y WHERE y.\"{s}\" = x.\"{s}\"){s}", .{ r.child, r.child_col, r.parent, pc, r.child_col, filter }));
}

pub fn fkViolation(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, is_update: bool, since: i64, set_text: []const u8) !?[]const u8 {
    for (try fkRowsWhere(a, conn, "child", table)) |r| {
        if (is_update and !mentionsColumn(set_text, r.child_col)) continue;
        const bad = (try orphanCount(a, conn, r, if (is_update) -1 else since)) orelse return try std.fmt.allocPrint(a, "could not check the foreign key on table \"{s}\"", .{table});
        if (!std.mem.eql(u8, bad, "0")) return try std.fmt.allocPrint(a, "insert or update on table \"{s}\" violates foreign key constraint", .{r.child});
    }
    if (is_update) {
        for (try fkRowsWhere(a, conn, "parent", table)) |r| {
            if (!mentionsColumn(set_text, r.parent_col)) continue;
            const bad = (try orphanCount(a, conn, r, -1)) orelse return try std.fmt.allocPrint(a, "could not check the foreign key on table \"{s}\"", .{table});
            if (!std.mem.eql(u8, bad, "0")) return try std.fmt.allocPrint(a, "update or delete on table \"{s}\" violates foreign key constraint on table \"{s}\"", .{ table, r.child });
        }
    }
    return null;
}

pub fn fkValidate(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, fks: []const FkDef) !?[]const u8 {
    for (fks) |fk| {
        const pc = (try resolvedParentCol(a, conn, fk.parent, fk.parent_col)) orelse return try std.fmt.allocPrint(a, "there is no unique constraint matching given keys for referenced table \"{s}\"", .{fk.parent});
        const r = FkRow{ .child = table, .child_col = fk.child_col, .parent = fk.parent, .parent_col = pc, .action = fk.action };
        const bad = (try orphanCount(a, conn, r, -1)) orelse return try std.fmt.allocPrint(a, "could not check the foreign key on table \"{s}\"", .{table});
        if (!std.mem.eql(u8, bad, "0")) return try std.fmt.allocPrint(a, "insert or update on table \"{s}\" violates foreign key constraint", .{table});
    }
    return null;
}

pub fn simpleChecked(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *session.Session, part: []const u8, txn: u8) !u8 {
    var w = std.mem.tokenizeAny(u8, part, " \t\r\n");
    const verb = w.next() orelse return session.simpleOne(a, out, sess, part, txn);
    const is_insert = std.ascii.eqlIgnoreCase(verb, "INSERT");
    const is_update = std.ascii.eqlIgnoreCase(verb, "UPDATE");
    if (!is_insert and !is_update) return session.simpleOne(a, out, sess, part, txn);
    const table = savepoint.writeTarget(part) orelse return session.simpleOne(a, out, sess, part, txn);
    const conn = sess.conn;
    if (!fkInvolved(a, conn, table, is_update)) return session.simpleOne(a, out, sess, part, txn);

    const before = out.items.len;
    const auto = txn == 'I';
    if (auto) _ = try common.execMessage(a, conn, "BEGIN TRANSACTION");
    const since: i64 = if (is_insert) maxRowid(a, conn, table) else -1;
    const new_txn = try session.simpleOne(a, out, sess, part, txn);
    if (common.hasErrorIn(out.items[before..])) {
        if (auto) _ = try common.execMessage(a, conn, "ROLLBACK");
        return new_txn;
    }
    if (try fkViolation(a, conn, table, is_update, since, setClauseOf(part))) |msg| {
        out.shrinkRetainingCapacity(before);
        if (auto) _ = try common.execMessage(a, conn, "ROLLBACK");
        try wire.errorResponse(out, common.gpa, "23503", msg);
        return if (auto) 'I' else common.failed(new_txn);
    }
    if (auto) _ = try common.execMessage(a, conn, "COMMIT");
    return new_txn;
}

pub fn dropForeignKey(out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n;");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ALTER")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "TABLE")) return null;
    const child = std.mem.trim(u8, w.next() orelse return null, "\"");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "DROP")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "CONSTRAINT")) return null;
    var name_tok = w.next() orelse return null;
    var if_exists = false;
    if (std.ascii.eqlIgnoreCase(name_tok, "IF")) {
        if_exists = true;
        _ = w.next();
        name_tok = w.next() orelse return null;
    }
    const cname = std.mem.trim(u8, name_tok, "\"");
    const al = sess.ext.alloc();
    const prefix = try std.fmt.allocPrint(al, "{s}_", .{child});
    const suffix = "_fkey";
    if (!std.mem.startsWith(u8, cname, prefix) or !std.mem.endsWith(u8, cname, suffix) or cname.len <= prefix.len + suffix.len) return null;
    const col = cname[prefix.len .. cname.len - suffix.len];
    if (!common.tableExistsNow(al, conn, "_pg_fk")) {
        if (if_exists) return try commandOk(out, txn);
        try wire.errorResponse(out, common.gpa, "42704", try std.fmt.allocPrint(al, "constraint \"{s}\" of relation \"{s}\" does not exist", .{ cname, child }));
        return common.failed(txn);
    }
    const found = try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT count(*)::varchar FROM _pg_fk WHERE child = '{s}' AND child_col = '{s}'", .{ child, col })) orelse "0";
    if (std.mem.eql(u8, found, "0")) {
        if (if_exists) return try commandOk(out, txn);
        try wire.errorResponse(out, common.gpa, "42704", try std.fmt.allocPrint(al, "constraint \"{s}\" of relation \"{s}\" does not exist", .{ cname, child }));
        return common.failed(txn);
    }
    if (txn == 'T') try savepoint.trackTable(sess, conn, "_pg_fk");
    if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DELETE FROM _pg_fk WHERE child = '{s}' AND child_col = '{s}'", .{ child, col }))) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    try db.refreshFkCatalog(conn);
    return try commandOk(out, txn);
}

fn commandOk(out: *std.ArrayList(u8), txn: u8) !u8 {
    try wire.commandComplete(out, common.gpa, "ALTER TABLE");
    return txn;
}
