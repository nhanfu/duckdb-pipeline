const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const alter = @import("alter.zig");
const coltype = @import("coltype.zig");
const common = @import("common.zig");
const db = @import("db.zig");
const ext = @import("ext.zig");
const fk = @import("fk.zig");
const listout = @import("listout.zig");
const partial_unique = @import("partial_unique.zig");
const inherit = @import("inherit.zig");
const rewrite = @import("rewrite.zig");
const savepoint = @import("savepoint.zig");

pub const Param = struct { name: []const u8, value: []const u8 };

pub const session_params = [_]Param{
    .{ .name = "datestyle", .value = "ISO, MDY" },
    .{ .name = "timezone", .value = "UTC" },
    .{ .name = "client_encoding", .value = "UTF8" },
    .{ .name = "standard_conforming_strings", .value = "on" },
    .{ .name = "application_name", .value = "" },
    .{ .name = "extra_float_digits", .value = "1" },
    .{ .name = "search_path", .value = "main" },
    .{ .name = "transaction_isolation", .value = "read committed" },
    .{ .name = "intervalstyle", .value = "postgres" },
    .{ .name = "integer_datetimes", .value = "on" },
    .{ .name = "client_min_messages", .value = "notice" },
    .{ .name = "lock_timeout", .value = "0" },
    .{ .name = "statement_timeout", .value = "0" },
    .{ .name = "idle_in_transaction_session_timeout", .value = "0" },
};

pub const Params = struct {
    values: [session_params.len][128]u8 = undefined,
    lens: [session_params.len]u8 = undefined,

    pub fn init() Params {
        var p: Params = .{};
        for (session_params, 0..) |param, i| p.store(i, param.value);
        return p;
    }

    pub fn store(self: *Params, i: usize, value: []const u8) void {
        const n = @min(value.len, self.values[i].len);
        @memcpy(self.values[i][0..n], value[0..n]);
        self.lens[i] = @intCast(n);
    }

    pub fn find(name: []const u8) ?usize {
        for (session_params, 0..) |param, i| {
            if (std.ascii.eqlIgnoreCase(param.name, name)) return i;
        }
        return null;
    }

    pub fn get(self: *const Params, i: usize) []const u8 {
        return self.values[i][0..self.lens[i]];
    }
};

pub const isolation_levels = [_][]const u8{ "read uncommitted", "read committed", "repeatable read", "serializable" };

pub fn isolationIn(sql: []const u8) ?[]const u8 {
    const at = std.ascii.findIgnoreCase(sql, "ISOLATION LEVEL") orelse return null;
    return std.mem.trimStart(u8, sql[at + "ISOLATION LEVEL".len ..], " \t\r\n");
}

pub fn parseLevel(rest: []const u8) ?[]const u8 {
    for (isolation_levels) |lvl| {
        if (rest.len < lvl.len or !std.ascii.eqlIgnoreCase(rest[0..lvl.len], lvl)) continue;
        if (rest.len == lvl.len or !std.ascii.isAlphanumeric(rest[lvl.len])) return lvl;
    }
    return null;
}

pub fn paramIndex(name: []const u8) usize {
    return Params.find(name) orelse unreachable;
}

pub fn unquote(v: []const u8) []const u8 {
    const t = std.mem.trim(u8, v, " \t");
    if (t.len >= 2 and t[0] == '\'' and t[t.len - 1] == '\'') return t[1 .. t.len - 1];
    return t;
}

pub fn sessionCommand(a: std.mem.Allocator, out: *std.ArrayList(u8), params: *Params, sql: []const u8) !bool {
    if (std.mem.indexOfScalar(u8, sql, ';') != null) return false;
    var words = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const verb = words.next() orelse return false;
    if (std.ascii.eqlIgnoreCase(verb, "SET") and std.ascii.findIgnoreCase(sql, "TRANSACTION") != null) {
        const rest = isolationIn(sql) orelse return false;
        const lvl = parseLevel(rest) orelse {
            try wire.errorResponse(out, common.gpa, "22023", "invalid value for transaction isolation level");
            return true;
        };
        params.store(paramIndex("transaction_isolation"), lvl);
        try wire.commandComplete(out, common.gpa, "SET");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "SET")) {
        var name = words.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(name, "SESSION") or std.ascii.eqlIgnoreCase(name, "LOCAL")) name = words.next() orelse return false;
        var rest = words.rest();
        if (std.ascii.eqlIgnoreCase(name, "TIME") and std.ascii.startsWithIgnoreCase(std.mem.trimStart(u8, rest, " "), "ZONE")) {
            name = "timezone";
            rest = std.mem.trimStart(u8, rest, " ")["ZONE".len..];
        }
        const idx = Params.find(name) orelse return false;
        const trimmed = std.mem.trimStart(u8, rest, " \t");
        const value = if (std.ascii.startsWithIgnoreCase(trimmed, "TO")) trimmed[2..] else if (std.mem.startsWith(u8, trimmed, "=")) trimmed[1..] else return false;
        const v = unquote(value);
        params.store(idx, if (std.ascii.eqlIgnoreCase(v, "DEFAULT")) session_params[idx].value else v);
        try wire.commandComplete(out, common.gpa, "SET");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "RESET")) {
        const name = words.next() orelse return false;
        const idx = Params.find(name) orelse return false;
        params.store(idx, session_params[idx].value);
        try wire.commandComplete(out, common.gpa, "RESET");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "SHOW")) {
        const name = words.next() orelse return false;
        const idx = Params.find(name) orelse return false;
        try wire.rowDescription(out, common.gpa, &.{.{ .name = session_params[idx].name, .oid = wire.text_oid }});
        try wire.dataRow(out, common.gpa, &.{params.get(idx)});
        try wire.commandComplete(out, common.gpa, "SHOW");
        return true;
    }
    _ = a;
    return false;
}

pub fn noopCommand(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, sql: []const u8) !bool {
    _ = a;
    var words = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const verb = words.next() orelse return false;
    if (std.ascii.eqlIgnoreCase(verb, "GRANT") or std.ascii.eqlIgnoreCase(verb, "REVOKE")) {
        try wire.commandComplete(out, common.gpa, if (std.ascii.eqlIgnoreCase(verb, "GRANT")) "GRANT" else "REVOKE");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "COMMENT")) {
        try wire.commandComplete(out, common.gpa, "COMMENT");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "DISCARD")) {
        sess.params = Params.init();
        try wire.commandComplete(out, common.gpa, "DISCARD ALL");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "CREATE") and std.ascii.eqlIgnoreCase(words.next() orelse "", "EXTENSION")) {
        var name = words.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(name, "IF")) {
            _ = words.next();
            _ = words.next();
            name = words.next() orelse return false;
        }
        const ok = std.ascii.eqlIgnoreCase(name, "plpgsql") or std.ascii.eqlIgnoreCase(name, "pg_trgm");
        if (!ok) {
            var buf: [128]u8 = undefined;
            try wire.errorResponse(out, common.gpa, "0A000", try std.fmt.bufPrint(&buf, "extension \"{s}\" is not available", .{name}));
            return true;
        }
        try wire.commandComplete(out, common.gpa, "CREATE EXTENSION");
        return true;
    }
    return false;
}

pub const Session = struct {
    shared: *db.Shared,
    conn: c.duckdb_connection,
    params: Params,
    txid: u64,
    ext: ext.Ext,
    sp: savepoint.Savepoints = .{},
};

pub fn lockWrites(a: std.mem.Allocator, sess: *Session, t: []const u8, oids: []const u32, params: []const ?[]const u8) !void {
    var words = std.mem.tokenizeAny(u8, t, " \t\r\n(");
    const w1 = words.next() orelse return;
    const table = if (std.ascii.eqlIgnoreCase(w1, "UPDATE"))
        words.next() orelse return
    else if (std.ascii.eqlIgnoreCase(w1, "DELETE")) blk: {
        const w2 = words.next() orelse return;
        if (!std.ascii.eqlIgnoreCase(w2, "FROM")) return;
        break :blk words.next() orelse return;
    } else return;
    if (!common.validName(table)) return;

    const is_update = std.ascii.startsWithIgnoreCase(t, "UPDATE");
    const joined = (is_update and std.ascii.findIgnoreCase(t, " FROM ") != null) or std.ascii.findIgnoreCase(t, " USING ") != null;
    const pk = if (joined) null else common.primaryKey(a, sess.conn, table) catch return;
    if (pk == null) {
        try sess.shared.locks.lock(common.gpa, sess.txid, try std.fmt.allocPrint(a, "{s}\x1f*", .{table}));
        return;
    }
    const probe_sql = try std.fmt.allocPrint(a, "SELECT CAST(\"{s}\" AS VARCHAR) FROM \"{s}\" WHERE {s}", .{ pk.?, table, common.whereOf(t) });
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    if ((try ext.prepareText(a, sess.conn, probe_sql, &stmt)).len > 0) return;
    if (ext.bindParams(stmt, oids, params) != null) return;
    var res: c.duckdb_result = undefined;
    if (c.duckdb_execute_prepared(stmt, &res) != c.DuckDBSuccess) {
        c.duckdb_destroy_result(&res);
        return;
    }
    defer c.duckdb_destroy_result(&res);
    const n: usize = @intCast(c.duckdb_row_count(&res));
    for (0..n) |row| {
        if (c.duckdb_value_is_null(&res, 0, @intCast(row))) continue;
        const v = c.duckdb_value_varchar(&res, 0, @intCast(row));
        defer c.duckdb_free(v);
        try sess.shared.locks.lock(common.gpa, sess.txid, try std.fmt.allocPrint(a, "{s}\x1f{s}", .{ table, std.mem.span(v) }));
    }
}

pub fn splitStatements(a: std.mem.Allocator, sql: []const u8) ![]const []const u8 {
    var parts: std.ArrayList([]const u8) = .empty;
    var quote: u8 = 0;
    var start: usize = 0;
    for (sql, 0..) |ch, i| {
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            quote = ch;
        } else if (ch == ';') {
            const piece = std.mem.trim(u8, sql[start..i], " \t\r\n");
            if (piece.len > 0) try parts.append(a, piece);
            start = i + 1;
        }
    }
    const last = std.mem.trim(u8, sql[start..], " \t\r\n");
    if (last.len > 0) try parts.append(a, last);
    return parts.items;
}

pub fn stripComments(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var quote: u8 = 0;
    var i: usize = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (quote != 0) {
            try out.append(a, ch);
            if (ch == quote) quote = 0;
            i += 1;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            quote = ch;
            try out.append(a, ch);
            i += 1;
        } else if (ch == '-' and i + 1 < sql.len and sql[i + 1] == '-') {
            while (i < sql.len and sql[i] != '\n') i += 1;
        } else if (ch == '/' and i + 1 < sql.len and sql[i + 1] == '*') {
            i += 2;
            while (i + 1 < sql.len and !(sql[i] == '*' and sql[i + 1] == '/')) i += 1;
            i += 2;
            try out.append(a, ' ');
        } else {
            try out.append(a, ch);
            i += 1;
        }
    }
    return out.items;
}

pub fn simpleQuery(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, sql_raw: []const u8, txn_in: u8) !u8 {
    const sql = try stripComments(a, sql_raw);
    const parts = try splitStatements(a, sql);
    if (parts.len <= 1) return fk.simpleChecked(a, out, sess, sql, txn_in);
    var txn = txn_in;
    for (parts) |part| {
        const before = out.items.len;
        txn = try fk.simpleChecked(a, out, sess, part, txn);
        if (common.hasErrorIn(out.items[before..])) break;
    }
    return txn;
}

pub fn simpleOne(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, sql: []const u8, txn_in: u8) !u8 {
    const conn = sess.conn;
    const params = &sess.params;
    var txn = txn_in;
    var t = std.mem.trim(u8, sql, " \t\r\n;");
    if (t.len == 0) {
        try wire.emptyQuery(out, common.gpa);
        return txn;
    }
    if (common.txnTag(t) == .begin) if (isolationIn(t)) |rest| {
        const lvl = parseLevel(rest) orelse {
            try wire.errorResponse(out, common.gpa, "22023", "invalid value for transaction isolation level");
            return common.failed(txn);
        };
        params.store(paramIndex("transaction_isolation"), lvl);
        t = "BEGIN";
    };
    const tag = common.txnTag(t);
    if (txn == 'E' and tag == .end) {
        var res: c.duckdb_result = undefined;
        _ = c.duckdb_query(conn, "ROLLBACK", &res);
        c.duckdb_destroy_result(&res);
        try wire.commandComplete(out, common.gpa, "ROLLBACK");
        return 'I';
    }
    if (txn == 'E' and tag != .rollback) {
        try wire.errorResponse(out, common.gpa, "25P02", "current transaction is aborted, commands ignored until end of transaction block");
        return 'E';
    }
    if (try savepoint.savepointCommand(a, out, sess, conn, t, &txn)) return txn;
    if (txn == 'I' and tag == .end) {
        try wire.commandComplete(out, common.gpa, "COMMIT");
        return 'I';
    }
    if (txn == 'I' and tag == .rollback) {
        try wire.commandComplete(out, common.gpa, "ROLLBACK");
        return 'I';
    }
    if (try sessionCommand(a, out, params, t)) return txn;
    if (try db.databaseCommand(a, out, sess.shared, t)) return txn;
    if (try alter.commentOnConstraint(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try noopCommand(a, out, sess, t)) return txn;
    if (try partial_unique.createNullsNotDistinct(out, sess, conn, t, txn)) |new_txn| return new_txn;
    coltype.record(conn, a, t);
    t = try rewrite.rewriteStatement(a, conn, t);
    t = try inherit.redirectInsert(a, conn, t);
    if (try inherit.createInherits(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try fk.createWithForeignKeys(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try fk.deleteEffects(sess, conn, t, txn)) |msg| {
        try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
        return common.failed(txn);
    }
    if (try inherit.inheritedWrite(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try inherit.alterInheritedParent(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try fk.dropForeignKey(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try alter.dropCheckConstraint(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try alter.alterAddConstraint(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try alter.alterTypeKeepingIndexes(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try partial_unique.createPartialUnique(out, sess, conn, t, txn)) |new_txn| return new_txn;
    try savepoint.trackWrite(sess, conn, t, txn);
    t = try rewrite.orderedUpsertReturning(a, t);
    try lockWrites(a, sess, t, &.{}, &.{});

    const z = try a.allocSentinel(u8, t.len, 0);
    @memcpy(z[0..t.len], t);
    var ex: c.duckdb_extracted_statements = null;
    defer c.duckdb_destroy_extracted(&ex);
    const count: usize = @intCast(c.duckdb_extract_statements(conn, z.ptr, &ex));
    if (c.duckdb_extract_statements_error(ex)) |msg| {
        try wire.errorResponse(out, common.gpa, "42601", std.mem.span(msg));
        return common.failed(txn);
    }
    if (count == 0) {
        try wire.emptyQuery(out, common.gpa);
        return txn;
    }

    for (0..count) |i| {
        var stmt: c.duckdb_prepared_statement = null;
        defer c.duckdb_destroy_prepare(&stmt);
        if (c.duckdb_prepare_extracted_statement(conn, ex, @intCast(i), &stmt) != c.DuckDBSuccess) {
            const msg = try a.dupe(u8, std.mem.span(c.duckdb_prepare_error(stmt)));
            try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
            return common.failed(txn);
        }
        const kind = c.duckdb_prepared_statement_type(stmt);
        var res: c.duckdb_result = undefined;
        const streamed = listout.hasList(stmt);
        if (listout.execute(stmt, &res) != c.DuckDBSuccess) {
            const msg = try a.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
            c.duckdb_destroy_result(&res);
            try wire.errorResponse(out, common.gpa, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
            return common.failed(txn);
        }
        defer c.duckdb_destroy_result(&res);
        try writeResult(a, out, &res, kind, t, true, streamed);
        if (count == 1) switch (tag) {
            .begin => txn = 'T',
            .end, .rollback => txn = 'I',
            .other => {},
        };
    }
    if (count == 1 and txn == 'T' and isDdl(t)) {
        try logNextvalSequences(sess, t);
        try sess.sp.ddl.append(sess.ext.alloc(), .{ .sql = try sess.ext.alloc().dupe(u8, t) });
    }
    return txn;
}

fn isDdl(t: []const u8) bool {
    return std.ascii.startsWithIgnoreCase(t, "CREATE ") or std.ascii.startsWithIgnoreCase(t, "ALTER ") or std.ascii.startsWithIgnoreCase(t, "DROP ");
}

pub fn logNextvalSequences(sess: *Session, t: []const u8) !void {
    const al = sess.ext.alloc();
    const marker = "nextval('";
    var rest = t;
    while (std.mem.indexOf(u8, rest, marker)) |at| {
        const start = at + marker.len;
        const end = std.mem.indexOfScalarPos(u8, rest, start, '\'') orelse break;
        try sess.sp.ddl.append(al, .{ .sql = try std.fmt.allocPrint(al, "CREATE SEQUENCE IF NOT EXISTS \"{s}\"", .{rest[start..end]}) });
        rest = rest[end..];
    }
}

fn columnOid(res: *c.duckdb_result, i: usize) u32 {
    var lt = c.duckdb_column_logical_type(res, @intCast(i));
    defer c.duckdb_destroy_logical_type(&lt);
    return common.logicalOid(lt, c.duckdb_column_type(res, @intCast(i)));
}

pub fn writeResult(a: std.mem.Allocator, out: *std.ArrayList(u8), res: *c.duckdb_result, kind: anytype, sql: []const u8, describe: bool, streamed: bool) !void {
    const ncols: usize = @intCast(c.duckdb_column_count(res));
    var nrows: usize = @intCast(c.duckdb_row_count(res));
    const dml = kind == c.DUCKDB_STATEMENT_TYPE_INSERT or kind == c.DUCKDB_STATEMENT_TYPE_UPDATE or kind == c.DUCKDB_STATEMENT_TYPE_DELETE;
    const returning = dml and ncols > 0 and std.ascii.findIgnoreCase(sql, "RETURNING") != null;
    const upsert_returning = kind == c.DUCKDB_STATEMENT_TYPE_SELECT and std.mem.startsWith(u8, sql, "WITH src AS (SELECT * FROM (VALUES") and std.mem.indexOf(u8, sql, "ins AS (INSERT INTO ") != null;
    if (ncols == 0 or (kind != c.DUCKDB_STATEMENT_TYPE_SELECT and !returning)) {
        const changed: usize = @intCast(c.duckdb_rows_changed(res));
        var buf: [128]u8 = undefined;
        const tag = switch (kind) {
            c.DUCKDB_STATEMENT_TYPE_INSERT => try std.fmt.bufPrint(&buf, "INSERT 0 {d}", .{changed}),
            c.DUCKDB_STATEMENT_TYPE_UPDATE => try std.fmt.bufPrint(&buf, "UPDATE {d}", .{changed}),
            c.DUCKDB_STATEMENT_TYPE_DELETE => try std.fmt.bufPrint(&buf, "DELETE {d}", .{changed}),
            else => common.firstWordUpper(sql, &buf),
        };
        return wire.commandComplete(out, common.gpa, tag);
    }
    if (describe) {
        const cols = try a.alloc(wire.Column, ncols);
        for (cols, 0..) |*col, i| col.* = .{
            .name = std.mem.span(c.duckdb_column_name(res, @intCast(i))),
            .oid = columnOid(res, i),
        };
        try wire.rowDescription(out, common.gpa, cols);
    }
    const vals = try a.alloc(?[]const u8, ncols);
    var cells: []?[]const u8 = undefined;
    if (streamed) {
        const got = try listout.collect(a, res, ncols);
        nrows = got.nrows;
        cells = got.cells;
    } else {
        cells = try a.alloc(?[]const u8, nrows * ncols);
        for (0..nrows) |row| {
            for (0..ncols) |col| {
                const idx = row * ncols + col;
                if (c.duckdb_value_is_null(res, @intCast(col), @intCast(row))) {
                    cells[idx] = null;
                } else {
                    const v = c.duckdb_value_varchar(res, @intCast(col), @intCast(row));
                    defer c.duckdb_free(v);
                    if (v == null) {
                        try wire.errorResponse(out, common.gpa, "0A000", "a value of this type cannot be sent as text yet");
                        return;
                    }
                    cells[idx] = try a.dupe(u8, std.mem.span(v));
                }
            }
        }
    }
    for (0..nrows) |row| {
        for (0..ncols) |col| {
            vals[col] = cells[row * ncols + col];
        }
        try wire.dataRow(out, common.gpa, vals);
    }
    var buf: [32]u8 = undefined;
    const tag = switch (kind) {
        c.DUCKDB_STATEMENT_TYPE_INSERT => try std.fmt.bufPrint(&buf, "INSERT 0 {d}", .{nrows}),
        c.DUCKDB_STATEMENT_TYPE_UPDATE => try std.fmt.bufPrint(&buf, "UPDATE {d}", .{nrows}),
        c.DUCKDB_STATEMENT_TYPE_DELETE => try std.fmt.bufPrint(&buf, "DELETE {d}", .{nrows}),
        else => if (upsert_returning) try std.fmt.bufPrint(&buf, "INSERT 0 {d}", .{nrows}) else try std.fmt.bufPrint(&buf, "SELECT {d}", .{nrows}),
    };
    try wire.commandComplete(out, common.gpa, tag);
}
