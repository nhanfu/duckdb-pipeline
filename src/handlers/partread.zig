const std = @import("std");
const c = @import("c");
const partmanager = @import("../common/partmanager.zig");
const sqlendpoint = @import("../common/sqlendpoint.zig");
const sqllex = @import("../common/sqllex.zig");
const qi = sqllex.ident;
const dblock = @import("../common/dblock.zig");
const os = @import("../common/os.zig");
const pgerr = @import("../common/pgerr.zig");
const partbounds = @import("partbounds.zig");
const writer = @import("duckonly_writer.zig");

const Value = std.json.Value;

const read_threads = "2";

const Base = struct { ti: usize, qual: []const u8 };

const Scan = struct {
    a: std.mem.Allocator,
    repl: *partmanager.Ctx,
    refs: std.ArrayList(usize) = .empty,
    keys: std.ArrayList([]const u8) = .empty,
    err: ?[]const u8 = null,

    fn addRef(st: *Scan, ti: usize) void {
        for (st.refs.items) |x| if (x == ti) return;
        st.refs.append(st.a, ti) catch {
            st.err = "partition: out of memory";
        };
    }

    fn addKey(st: *Scan, k: []const u8) void {
        for (st.keys.items) |x| if (std.mem.eql(u8, x, k)) return;
        st.keys.append(st.a, k) catch {
            st.err = "partition: out of memory";
        };
    }
};

pub const Col = struct { name: []const u8, type_name: []const u8 };

pub fn reject(out: sqlendpoint.Out, msg: []const u8) bool {
    _ = out.frame('E', msg);
    return true;
}

pub fn rejectFmt(out: sqlendpoint.Out, comptime f: []const u8, args: anytype) bool {
    const msg = std.fmt.allocPrint(out.a, "partition: " ++ f, args) catch "partition: out of memory";
    return reject(out, msg);
}

pub fn partTable(repl: *partmanager.Ctx, name: []const u8) ?usize {
    for (repl.main.tables, 0..) |t, ti| {
        if (t.read_part == null) continue;
        if (std.ascii.eqlIgnoreCase(t.name, name)) return ti;
    }
    return null;
}

pub fn mentions(repl: *partmanager.Ctx, sql: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = sql };
    while (lx.next()) |tok| {
        if (!tok.word) continue;
        for (repl.main.tables) |t| {
            if (t.read_part != null and sqllex.identIs(tok, t.name)) return true;
        }
    }
    return false;
}

pub fn declaredTable(repl: *partmanager.Ctx, conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator) ?[]const u8 {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, "SELECT name FROM _duck_pg_partitioned", &r) != c.DuckDBSuccess) return null;
    const n: usize = @intCast(c.duckdb_row_count(&r));
    for (0..n) |i| {
        const v = c.duckdb_value_varchar(&r, 0, i);
        if (v == null) continue;
        defer c.duckdb_free(v);
        const name = std.mem.span(v);
        if (partTable(repl, name) == null) continue;
        var lx: sqllex.Lexer = .{ .sql = sql };
        while (lx.next()) |tok| {
            if (tok.word and sqllex.identIs(tok, name)) return a.dupe(u8, name) catch name[0..0];
        }
    }
    return null;
}

pub fn refsPartition(repl: *partmanager.Ctx, sql: []const u8) bool {
    for (repl.main.tables) |t| {
        if (t.read_part != null and sqllex.tableRef(sql, t.name)) return true;
    }
    return false;
}

fn str(v: ?Value) []const u8 {
    const x = v orelse return "";
    return switch (x) {
        .string => |s| s,
        else => "",
    };
}

fn field(v: Value, name: []const u8) ?Value {
    return switch (v) {
        .object => |o| o.get(name),
        else => null,
    };
}

fn typeOf(v: Value) []const u8 {
    return str(field(v, "type"));
}

fn collect(st: *Scan, v: Value, list: *std.ArrayList(Base)) void {
    switch (v) {
        .object => |o| {
            const t = str(o.get("type"));
            if (std.mem.eql(u8, t, "SUBQUERY") or std.mem.eql(u8, t, "SELECT_NODE") or std.mem.eql(u8, t, "SET_OPERATION_NODE")) return;
            if (std.mem.eql(u8, t, "BASE_TABLE")) {
                const name = str(o.get("table_name"));
                const ti = partTable(st.repl, name) orelse return;
                const alias = str(o.get("alias"));
                list.append(st.a, .{ .ti = ti, .qual = if (alias.len > 0) alias else name }) catch {
                    st.err = "partition: out of memory";
                };
                return;
            }
            var it = o.iterator();
            while (it.next()) |e| collect(st, e.value_ptr.*, list);
        },
        .array => |arr| for (arr.items) |x| collect(st, x, list),
        else => {},
    }
}

fn colMatches(v: Value, b: Base, single: bool, key: []const u8) bool {
    if (!std.mem.eql(u8, typeOf(v), "COLUMN_REF")) return false;
    const names = field(v, "column_names") orelse return false;
    const items = switch (names) {
        .array => |arr| arr.items,
        else => return false,
    };
    if (items.len == 1) return single and std.ascii.eqlIgnoreCase(str(items[0]), key);
    if (items.len == 2) return std.ascii.eqlIgnoreCase(str(items[0]), b.qual) and std.ascii.eqlIgnoreCase(str(items[1]), key);
    return false;
}

fn literalKey(st: *Scan, v: Value) ?[]const u8 {
    if (!std.mem.eql(u8, typeOf(v), "VALUE_CONSTANT")) return null;
    const lit = field(v, "literal") orelse return null;
    const kind = str(field(lit, "kind"));
    const text = str(field(lit, "text"));
    if (std.mem.eql(u8, kind, "STRING")) return text;
    if (std.mem.indexOf(u8, kind, "INT") == null) return null;
    const n = std.fmt.parseInt(i64, text, 10) catch return null;
    return std.fmt.allocPrint(st.a, "{d}", .{n}) catch null;
}

fn keysOf(st: *Scan, conj: Value, b: Base, single: bool, key: []const u8, out: *std.ArrayList([]const u8)) bool {
    const t = typeOf(conj);
    if (std.mem.eql(u8, t, "COMPARE_EQUAL")) {
        const l = field(conj, "left") orelse return false;
        const r = field(conj, "right") orelse return false;
        const lit = if (colMatches(l, b, single, key)) literalKey(st, r) else if (colMatches(r, b, single, key)) literalKey(st, l) else null;
        const k = lit orelse return false;
        out.append(st.a, k) catch return false;
        return true;
    }
    if (std.mem.eql(u8, t, "COMPARE_IN")) {
        const ch = field(conj, "children") orelse return false;
        const items = switch (ch) {
            .array => |arr| arr.items,
            else => return false,
        };
        if (items.len < 2 or !colMatches(items[0], b, single, key)) return false;
        for (items[1..]) |x| {
            const k = literalKey(st, x) orelse return false;
            out.append(st.a, k) catch return false;
        }
        return true;
    }
    return false;
}

fn checkNode(st: *Scan, node: Value) void {
    const ft = field(node, "from_table") orelse return;
    var bases: std.ArrayList(Base) = .empty;
    collect(st, ft, &bases);
    if (bases.items.len == 0) return;
    const single = std.mem.eql(u8, typeOf(ft), "BASE_TABLE");
    const where = field(node, "where_clause");
    var conjs: []const Value = &.{};
    if (where) |w| switch (w) {
        .object => {
            if (std.mem.eql(u8, typeOf(w), "CONJUNCTION_AND")) {
                if (field(w, "children")) |ch| switch (ch) {
                    .array => |arr| conjs = arr.items,
                    else => {},
                };
            } else {
                conjs = (st.a.dupe(Value, &.{w}) catch return);
            }
        },
        else => {},
    };
    for (bases.items) |b| {
        st.addRef(b.ti);
        const pi = st.repl.main.tables[b.ti].read_part.?;
        const key = st.repl.parts[pi].key;
        var found = false;
        for (conjs) |cj| {
            var ks: std.ArrayList([]const u8) = .empty;
            if (!keysOf(st, cj, b, single, key, &ks)) continue;
            found = true;
            for (ks.items) |k| {
                if (!partmanager.validKey(k)) {
                    st.err = std.fmt.allocPrint(st.a, "partition: value {s} = '{s}' is not valid", .{ key, k }) catch "partition: out of memory";
                    return;
                }
                st.addKey(k);
            }
        }
        if (!found) {
            st.err = std.fmt.allocPrint(st.a, "partition: table {s} requires the condition {s} = constant or {s} IN (constants, ...) in the WHERE of the SELECT that reads it (combined with AND; with JOIN write {s}.{s})", .{ st.repl.main.tables[b.ti].name, key, key, b.qual, key }) catch "partition: out of memory";
            return;
        }
    }
}

fn walk(st: *Scan, v: Value) void {
    if (st.err != null) return;
    switch (v) {
        .object => |o| {
            if (std.mem.eql(u8, str(o.get("type")), "SELECT_NODE")) checkNode(st, v);
            var it = o.iterator();
            while (it.next()) |e| walk(st, e.value_ptr.*);
        },
        .array => |arr| for (arr.items) |x| walk(st, x),
        else => {},
    }
}

fn serialize(conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator) ?[]const u8 {
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    if (c.duckdb_prepare(conn, "SELECT json_serialize_sql($1::VARCHAR)", &stmt) != c.DuckDBSuccess) return null;
    if (c.duckdb_bind_varchar_length(stmt, 1, sql.ptr, sql.len) != c.DuckDBSuccess) return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_execute_prepared(stmt, &r) != c.DuckDBSuccess) return null;
    const v = c.duckdb_value_varchar(&r, 0, 0);
    if (v == null) return null;
    defer c.duckdb_free(v);
    return a.dupe(u8, std.mem.span(v)) catch null;
}

pub fn columns(conn: c.duckdb_connection, catalog: ?[]const u8, table: []const u8, a: std.mem.Allocator) ?[]Col {
    const q = if (catalog) |cat|
        std.fmt.allocPrintSentinel(a, "SELECT column_name, data_type FROM information_schema.columns WHERE table_catalog = '{s}' AND table_schema = 'main' AND table_name = '{s}' ORDER BY ordinal_position", .{ cat, table }, 0) catch return null
    else
        std.fmt.allocPrintSentinel(a, "SELECT column_name, data_type FROM information_schema.columns WHERE table_catalog = current_database() AND table_schema = 'main' AND table_name = '{s}' ORDER BY ordinal_position", .{table}, 0) catch return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, q.ptr, &r) != c.DuckDBSuccess) return null;
    const n: usize = @intCast(c.duckdb_row_count(&r));
    const cols = a.alloc(Col, n) catch return null;
    for (cols, 0..) |*col, i| {
        const nm = c.duckdb_value_varchar(&r, 0, i);
        const ty = c.duckdb_value_varchar(&r, 1, i);
        defer c.duckdb_free(nm);
        defer c.duckdb_free(ty);
        col.* = .{ .name = a.dupe(u8, std.mem.span(nm)) catch return null, .type_name = a.dupe(u8, std.mem.span(ty)) catch return null };
    }
    return cols;
}

fn sameNames(x: []const Col, y: []const Col) bool {
    if (x.len != y.len) return false;
    for (x, y) |p, q| if (!std.mem.eql(u8, p.name, q.name)) return false;
    return true;
}

fn hasCol(cols: []const Col, name: []const u8) bool {
    for (cols) |col| if (std.mem.eql(u8, col.name, name)) return true;
    return false;
}

fn enumAsText(conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator) []const u8 {
    const z = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return sql;
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    if (c.duckdb_prepare(conn, z.ptr, &stmt) != c.DuckDBSuccess) return sql;
    const n = c.duckdb_prepared_statement_column_count(stmt);
    var any = false;
    var q: std.ArrayList(u8) = .empty;
    q.appendSlice(a, "SELECT ") catch return sql;
    for (0..n) |i| {
        const is_enum = c.duckdb_prepared_statement_column_type(stmt, i) == c.DUCKDB_TYPE_ENUM;
        any = any or is_enum;
        const name = std.mem.span(c.duckdb_prepared_statement_column_name(stmt, i));
        const esc = std.mem.replaceOwned(u8, a, name, "\"", "\"\"") catch return sql;
        q.print(a, "{s}{s}#{d}{s} AS \"{s}\"", .{ if (i > 0) ", " else "", if (is_enum) "CAST(" else "", i + 1, if (is_enum) " AS VARCHAR)" else "", esc }) catch return sql;
    }
    if (!any) return sql;
    q.print(a, " FROM ({s}) AS __duck_q", .{sql}) catch return sql;
    return q.items;
}

fn runOn(out: sqlendpoint.Out, conn: c.duckdb_connection, sql_in: []const u8) bool {
    const sql = enumAsText(conn, sql_in, out.a);
    const z = std.fmt.allocPrintSentinel(out.a, "{s}", .{sql}, 0) catch return reject(out, "partition: out of memory");
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) return reject(out, std.mem.span(c.duckdb_result_error(&r)));
    if (!sqlendpoint.sendRows(out, &r)) return reject(out, "partition: cannot send the result");
    return true;
}

fn lockDown(conn: c.duckdb_connection, a: std.mem.Allocator) ?[]const u8 {
    return execOn(conn, "SET enable_external_access = false; SET lock_configuration = true", a);
}

pub fn execOn(conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator) ?[]const u8 {
    const z = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return "out of memory";
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) return a.dupe(u8, std.mem.span(c.duckdb_result_error(&r))) catch "DuckDB error";
    return null;
}

pub const Streamed = struct {
    stmt: c.duckdb_prepared_statement = null,
    pend: c.duckdb_pending_result = null,
    res: c.duckdb_result = undefined,
    has_res: bool = false,

    pub fn start(self: *Streamed, conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator) ?[]const u8 {
        const z = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return "out of memory";
        if (c.duckdb_prepare(conn, z.ptr, &self.stmt) != c.DuckDBSuccess) return a.dupe(u8, std.mem.span(c.duckdb_prepare_error(self.stmt))) catch "DuckDB error";
        if (c.duckdb_pending_prepared_streaming(self.stmt, &self.pend) != c.DuckDBSuccess) return a.dupe(u8, std.mem.span(c.duckdb_pending_error(self.pend))) catch "DuckDB error";
        self.has_res = true;
        if (c.duckdb_execute_pending(self.pend, &self.res) != c.DuckDBSuccess) return a.dupe(u8, std.mem.span(c.duckdb_result_error(&self.res))) catch "DuckDB error";
        return null;
    }

    pub fn failure(self: *Streamed, a: std.mem.Allocator) ?[]const u8 {
        const e = c.duckdb_result_error(&self.res);
        if (e == null) return null;
        return a.dupe(u8, std.mem.span(e)) catch "DuckDB error";
    }

    pub fn deinit(self: *Streamed) void {
        if (self.has_res) c.duckdb_destroy_result(&self.res);
        c.duckdb_destroy_pending(&self.pend);
        c.duckdb_destroy_prepare(&self.stmt);
    }
};

fn copyTable(sc: c.duckdb_connection, src: c.duckdb_connection, schema: []const u8, table: []const u8, a: std.mem.Allocator, why: *[]const u8) ?[]Col {
    const fc = columns(src, null, table, a) orelse {
        why.* = "cannot read the column list";
        return null;
    };
    if (fc.len == 0) return fc;
    var ddl: std.ArrayList(u8) = .empty;
    ddl.print(a, "CREATE SCHEMA IF NOT EXISTS {f}; CREATE TABLE {f}.{f}(", .{ qi(schema), qi(schema), qi(table) }) catch return null;
    for (fc, 0..) |col, i| ddl.print(a, "{s}{f} {s}", .{ if (i > 0) ", " else "", qi(col.name), col.type_name }) catch return null;
    ddl.append(a, ')') catch return null;
    if (execOn(sc, ddl.items, a)) |e| {
        why.* = e;
        return null;
    }
    var st: Streamed = .{};
    defer st.deinit();
    if (st.start(src, std.fmt.allocPrint(a, "SELECT * FROM {f}", .{qi(table)}) catch return null, a)) |e| {
        why.* = e;
        return null;
    }
    const zs = std.fmt.allocPrintSentinel(a, "{s}", .{schema}, 0) catch return null;
    const zt = std.fmt.allocPrintSentinel(a, "{s}", .{table}, 0) catch return null;
    var app: c.duckdb_appender = null;
    defer _ = c.duckdb_appender_destroy(&app);
    if (c.duckdb_appender_create(sc, zs.ptr, zt.ptr, &app) != c.DuckDBSuccess) {
        why.* = "cannot open the appender of the read copy";
        return null;
    }
    while (true) {
        var chunk = c.duckdb_fetch_chunk(st.res);
        if (chunk == null) break;
        defer c.duckdb_destroy_data_chunk(&chunk);
        if (c.duckdb_append_data_chunk(app, chunk) != c.DuckDBSuccess) {
            why.* = a.dupe(u8, std.mem.span(c.duckdb_appender_error(app))) catch "cannot copy the rows";
            return null;
        }
    }
    if (st.failure(a)) |e| {
        why.* = e;
        return null;
    }
    if (c.duckdb_appender_flush(app) != c.DuckDBSuccess) {
        why.* = a.dupe(u8, std.mem.span(c.duckdb_appender_error(app))) catch "cannot copy the rows";
        return null;
    }
    return fc;
}

const Held = struct { conn: c.duckdb_connection, own: bool };

fn heldConn(req: sqlendpoint.Request, ps: *partmanager.PartSink) ?Held {
    if (req.in_txn) if (writer.findTxn(req.parts, ps)) |tc| return .{ .conn = tc, .own = false };
    var conn: c.duckdb_connection = null;
    if (!partmanager.connectFile(ps.database, &conn)) return null;
    return .{ .conn = conn, .own = true };
}

fn releaseHeld(h: *Held) void {
    if (h.own) c.duckdb_disconnect(&h.conn);
}

fn fastPath(req: sqlendpoint.Request, ps: *partmanager.PartSink, refs: []const usize, main_cols: []const []Col) bool {
    const out = req.out;
    const repl = req.ctx;
    const sql = req.sql;
    var held = heldConn(req, ps) orelse return false;
    defer releaseHeld(&held);
    const pc = held.conn;
    for (refs, main_cols) |ti, mc| {
        const fc = columns(pc, null, repl.main.tables[ti].name, out.a) orelse return false;
        if (!sameNames(fc, mc)) return false;
    }
    return runOn(out, pc, sql);
}

fn scratchPath(req: sqlendpoint.Request, pi: usize, keys: []const []const u8, refs: []const usize, main_cols: []const []Col) bool {
    const out = req.out;
    const repl = req.ctx;
    const sql = req.sql;
    const a = out.a;
    var db: c.duckdb_database = null;
    if (!partmanager.openDuck(":memory:", partmanager.instanceLimit(), read_threads, false, &db)) return reject(out, "partition: cannot open the temporary DuckDB for reading");
    defer c.duckdb_close(&db);
    var sc: c.duckdb_connection = null;
    if (c.duckdb_connect(db, &sc) != c.DuckDBSuccess) return reject(out, "partition: cannot connect to the temporary DuckDB");
    defer c.duckdb_disconnect(&sc);
    const views = a.alloc(std.ArrayList(u8), refs.len) catch return reject(out, "partition: out of memory");
    for (views) |*v| v.* = .empty;
    var n: usize = 0;
    for (keys) |k| {
        const path = partmanager.partPath(repl.parts[pi], repl.db_dir, k) catch return reject(out, "partition: out of memory");
        defer std.heap.c_allocator.free(path);
        const alias = std.fmt.allocPrint(a, "p{d}", .{n}) catch return reject(out, "partition: out of memory");
        var held: ?Held = null;
        defer if (held) |*h| releaseHeld(h);
        if (partmanager.findOpen(repl.open_parts, pi, k)) |ps| {
            if (!partmanager.releaseIdle(repl.open_parts, ps)) held = heldConn(req, ps) orelse return rejectFmt(out, "cannot read file {s}", .{path});
        }
        if (held == null) {
            if (!partmanager.fileExists(path)) continue;
            if (partmanager.attachFile(sc, path, alias, true)) |e| return rejectFmt(out, "cannot open file {s}: {s}", .{ path, e });
        }
        n += 1;
        for (refs, main_cols, views) |ti, mc, *v| {
            const name = repl.main.tables[ti].name;
            var why: []const u8 = "out of memory";
            const fc = if (held) |h|
                copyTable(sc, h.conn, alias, name, a, &why) orelse return rejectFmt(out, "cannot read file {s}: {s}", .{ path, why })
            else
                columns(sc, alias, name, a) orelse return reject(out, "partition: cannot read the column list");
            if (fc.len == 0) continue;
            if (v.items.len > 0) v.appendSlice(a, " UNION ALL ") catch return false;
            v.appendSlice(a, "SELECT ") catch return false;
            for (mc, 0..) |col, i| {
                if (i > 0) v.appendSlice(a, ", ") catch return false;
                if (hasCol(fc, col.name))
                    v.print(a, "{f}", .{qi(col.name)}) catch return false
                else
                    v.print(a, "NULL::{s} AS {f}", .{ col.type_name, qi(col.name) }) catch return false;
            }
            v.print(a, " FROM {s}{s}.{f}", .{ alias, if (held == null) ".main" else "", qi(name) }) catch return false;
        }
    }
    for (refs, main_cols, views) |ti, mc, *v| {
        if (v.items.len == 0) {
            v.appendSlice(a, "SELECT ") catch return false;
            for (mc, 0..) |col, i| {
                if (i > 0) v.appendSlice(a, ", ") catch return false;
                v.print(a, "NULL::{s} AS {f}", .{ col.type_name, qi(col.name) }) catch return false;
            }
            v.appendSlice(a, " WHERE false") catch return false;
        }
        const ddl = std.fmt.allocPrint(a, "CREATE VIEW {f} AS {s}", .{ qi(repl.main.tables[ti].name), v.items }) catch return false;
        if (execOn(sc, ddl, a)) |e| return rejectFmt(out, "cannot build the read view: {s}", .{e});
    }
    if (lockDown(sc, a)) |e| return rejectFmt(out, "cannot restrict the temporary DuckDB: {s}", .{e});
    return runOn(out, sc, sql);
}

pub const Pinned = union(enum) { ok: struct { pi: usize, keys: []const []const u8 }, err: []const u8 };

pub fn pinnedKeys(repl: *partmanager.Ctx, conn: c.duckdb_connection, select_sql: []const u8, a: std.mem.Allocator) Pinned {
    const json = serialize(conn, select_sql, a) orelse return .{ .err = "partition: cannot parse the statement" };
    const root = std.json.parseFromSliceLeaky(Value, a, json, .{}) catch return .{ .err = "partition: cannot read the syntax tree" };
    if (field(root, "error")) |e| if (e == .bool and e.bool) {
        return .{ .err = std.fmt.allocPrint(a, "partition: cannot parse the WHERE clause ({s})", .{str(field(root, "error_message"))}) catch "partition: cannot parse the WHERE clause" };
    };
    var st: Scan = .{ .a = a, .repl = repl };
    walk(&st, field(root, "statements") orelse return .{ .err = "partition: cannot read the syntax tree" });
    if (st.err) |e| return .{ .err = e };
    if (st.refs.items.len == 0) return .{ .err = "partition: the statement does not reference a partition table" };
    const pi = repl.main.tables[st.refs.items[0]].read_part.?;
    for (st.refs.items) |ti| if (repl.main.tables[ti].read_part.? != pi) return .{ .err = "partition: a statement can only use tables of the same partition" };
    return .{ .ok = .{ .pi = pi, .keys = st.keys.items } };
}

fn countRefs(v: Value, repl: *partmanager.Ctx, desc: ?partbounds.Desc, n: *usize) void {
    switch (v) {
        .object => |o| {
            if (std.mem.eql(u8, str(o.get("type")), "BASE_TABLE")) {
                const name = str(o.get("table_name"));
                const view = if (desc) |d| isView(d, name) else false;
                if (view or partTable(repl, name) != null) n.* += 1;
            }
            var it = o.iterator();
            while (it.next()) |e| countRefs(e.value_ptr.*, repl, desc, n);
        },
        .array => |arr| for (arr.items) |x| countRefs(x, repl, desc, n),
        else => {},
    }
}

pub fn partitionRefs(repl: *partmanager.Ctx, conn: c.duckdb_connection, sql: []const u8, desc_text: ?[]const u8, a: std.mem.Allocator) ?usize {
    const desc = if (desc_text) |t| (partbounds.parse(a, t) catch return null) else null;
    const json = serialize(conn, sql, a) orelse return null;
    const root = std.json.parseFromSliceLeaky(Value, a, json, .{}) catch return null;
    if (field(root, "error")) |e| if (e == .bool and e.bool) return null;
    var n: usize = 0;
    countRefs(field(root, "statements") orelse return null, repl, desc, &n);
    return n;
}

fn mentionsWord(sql: []const u8, word: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = sql };
    while (lx.next()) |tok| {
        if (tok.word and std.ascii.eqlIgnoreCase(tok.text, word)) return true;
    }
    return false;
}

fn leafSelect(v: *std.ArrayList(u8), a: std.mem.Allocator, mc: []const Col, fc: ?[]const Col, src: []const u8, oid: ?[]const u8) !void {
    try v.appendSlice(a, "SELECT ");
    for (mc, 0..) |col, i| {
        if (i > 0) try v.appendSlice(a, ", ");
        if (fc != null and hasCol(fc.?, col.name))
            try v.print(a, "{f}", .{qi(col.name)})
        else
            try v.print(a, "NULL::{s} AS {f}", .{ col.type_name, qi(col.name) });
    }
    if (oid) |o| try v.print(a, ", CAST('{s}' AS regclass) AS tableoid", .{o});
    if (fc != null) try v.print(a, " FROM {s}", .{src}) else try v.appendSlice(a, " WHERE false");
}

fn isView(desc: partbounds.Desc, name: []const u8) bool {
    return desc.find(name) != null or desc.leafOwner(name) != null;
}

fn viewBases(v: Value, desc: partbounds.Desc, a: std.mem.Allocator, out: *std.ArrayList([]const u8)) void {
    switch (v) {
        .object => |o| {
            const t = str(o.get("type"));
            if (std.mem.eql(u8, t, "SUBQUERY") or std.mem.eql(u8, t, "SELECT_NODE") or std.mem.eql(u8, t, "SET_OPERATION_NODE")) return;
            if (std.mem.eql(u8, t, "BASE_TABLE")) {
                const name = str(o.get("table_name"));
                if (!isView(desc, name)) return;
                const alias = str(o.get("alias"));
                out.append(a, if (alias.len > 0) alias else name) catch {};
                return;
            }
            var it = o.iterator();
            while (it.next()) |e| viewBases(e.value_ptr.*, desc, a, out);
        },
        .array => |arr| for (arr.items) |x| viewBases(x, desc, a, out),
        else => {},
    }
}

fn hideTableoid(v: *Value, desc: partbounds.Desc, a: std.mem.Allocator) bool {
    var changed = false;
    switch (v.*) {
        .object => |*o| {
            if (std.mem.eql(u8, str(o.get("type")), "SELECT_NODE")) blk: {
                var bases: std.ArrayList([]const u8) = .empty;
                viewBases(o.get("from_table") orelse break :blk, desc, a, &bases);
                if (bases.items.len == 0) break :blk;
                const list = o.getPtr("select_list") orelse break :blk;
                if (list.* != .array) break :blk;
                for (list.array.items) |*item| {
                    if (item.* != .object or !std.mem.eql(u8, str(item.object.get("class")), "STAR")) continue;
                    const cols = item.object.get("columns") orelse continue;
                    if (cols != .bool or cols.bool) continue;
                    const rel = str(item.object.get("relation_name"));
                    var hit = rel.len == 0;
                    for (bases.items) |b| hit = hit or std.ascii.eqlIgnoreCase(b, rel);
                    if (!hit) continue;
                    const ex = item.object.getPtr("exclude_list") orelse continue;
                    if (ex.* != .array) continue;
                    var present = false;
                    for (ex.array.items) |x| present = present or (x == .string and std.ascii.eqlIgnoreCase(x.string, "tableoid"));
                    if (present) continue;
                    ex.array.append(.{ .string = "tableoid" }) catch return false;
                    changed = true;
                }
            }
            var it = o.iterator();
            while (it.next()) |e| changed = hideTableoid(e.value_ptr, desc, a) or changed;
        },
        .array => |*arr| for (arr.items) |*x| {
            changed = hideTableoid(x, desc, a) or changed;
        },
        else => {},
    }
    return changed;
}

fn withoutTableoidStar(conn: c.duckdb_connection, sql: []const u8, desc: partbounds.Desc, a: std.mem.Allocator) ?[]const u8 {
    const json = serialize(conn, sql, a) orelse return null;
    var root = std.json.parseFromSliceLeaky(Value, a, json, .{}) catch return null;
    if (!hideTableoid(&root, desc, a)) return null;
    const text = std.json.Stringify.valueAlloc(a, root, .{}) catch return null;
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    if (c.duckdb_prepare(conn, "SELECT json_deserialize_sql($1::JSON)", &stmt) != c.DuckDBSuccess) return null;
    if (c.duckdb_bind_varchar_length(stmt, 1, text.ptr, text.len) != c.DuckDBSuccess) return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_execute_prepared(stmt, &r) != c.DuckDBSuccess) return null;
    const v = c.duckdb_value_varchar(&r, 0, 0);
    if (v == null) return null;
    defer c.duckdb_free(v);
    return a.dupe(u8, std.mem.span(v)) catch null;
}

const Rel = struct { oid: u64, name: []const u8 };

fn relLess(_: void, x: Rel, y: Rel) bool {
    return x.oid < y.oid;
}

fn regclassEnum(a: std.mem.Allocator, desc: partbounds.Desc) ![]const u8 {
    var rels: std.ArrayList(Rel) = .empty;
    for (desc.tables) |t| {
        try rels.append(a, .{ .oid = std.fmt.parseInt(u64, t.oid, 10) catch 0, .name = t.name });
        for (t.leaves) |l| try rels.append(a, .{ .oid = std.fmt.parseInt(u64, l.oid, 10) catch 0, .name = l.name });
    }
    std.mem.sort(Rel, rels.items, {}, relLess);
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(a, "CREATE TYPE regclass AS ENUM (");
    for (rels.items, 0..) |r, i| {
        if (i > 0) try q.appendSlice(a, ", ");
        try q.print(a, "'{s}'", .{r.name});
    }
    try q.append(a, ')');
    return q.items;
}

fn releaseLeaf(repl: *partmanager.Ctx, pi: usize, name: []const u8) bool {
    const ps = partmanager.findOpen(repl.open_parts, pi, name) orelse return true;
    return partmanager.releaseIdle(repl.open_parts, ps);
}

fn readNative(req: sqlendpoint.Request, text: []const u8) bool {
    const repl = req.ctx;
    const out = req.out;
    const a = req.a;
    const desc = partbounds.parse(a, text) catch return reject(out, "partition: invalid partition descriptor");
    const with_oid = mentionsWord(req.sql, "tableoid");
    var db: c.duckdb_database = null;
    if (!partmanager.openDuck(":memory:", partmanager.instanceLimit(), read_threads, false, &db)) return reject(out, "partition: cannot open the temporary DuckDB for reading");
    defer c.duckdb_close(&db);
    var sc: c.duckdb_connection = null;
    if (c.duckdb_connect(db, &sc) != c.DuckDBSuccess) return reject(out, "partition: cannot connect to the temporary DuckDB");
    defer c.duckdb_disconnect(&sc);
    if (with_oid) {
        const q = regclassEnum(a, desc) catch return reject(out, "partition: out of memory");
        if (execOn(sc, q, a)) |e| return rejectFmt(out, "cannot prepare tableoid: {s}", .{e});
    }
    var n: usize = 0;
    for (desc.tables) |t| {
        const ti = partTable(repl, t.name) orelse return rejectFmt(out, "table {s} is not a partition table", .{t.name});
        const pi = repl.main.tables[ti].read_part.?;
        const mc = columns(req.conn, null, t.name, a) orelse return reject(out, "partition: cannot read the column list");
        if (mc.len == 0) return rejectFmt(out, "table {s} does not exist in DuckDB yet", .{t.name});
        var parent: std.ArrayList(u8) = .empty;
        for (t.leaves) |l| {
            if (!l.scan) continue;
            const path = partmanager.partPath(repl.parts[pi], repl.db_dir, l.name) catch return reject(out, "partition: out of memory");
            defer std.heap.c_allocator.free(path);
            var fc: ?[]Col = null;
            var src: []const u8 = "";
            if (!releaseLeaf(repl, pi, l.name)) {
                const ps = partmanager.findOpen(repl.open_parts, pi, l.name).?;
                var held = heldConn(req, ps) orelse return rejectFmt(out, "cannot read file {s}", .{path});
                defer releaseHeld(&held);
                const alias = std.fmt.allocPrint(a, "p{d}", .{n}) catch return reject(out, "partition: out of memory");
                n += 1;
                var why: []const u8 = "out of memory";
                const cols = copyTable(sc, held.conn, alias, t.name, a, &why) orelse return rejectFmt(out, "cannot read file {s}: {s}", .{ path, why });
                if (cols.len > 0) fc = cols;
                src = std.fmt.allocPrint(a, "{s}.{f}", .{ alias, qi(t.name) }) catch return reject(out, "partition: out of memory");
            } else if (partmanager.fileExists(path)) {
                const alias = std.fmt.allocPrint(a, "p{d}", .{n}) catch return reject(out, "partition: out of memory");
                if (partmanager.attachFile(sc, path, alias, true)) |e| return rejectFmt(out, "cannot open file {s}: {s}", .{ path, e });
                n += 1;
                const cols = columns(sc, alias, t.name, a) orelse return reject(out, "partition: cannot read the column list");
                if (cols.len > 0) fc = cols;
                src = std.fmt.allocPrint(a, "{s}.main.{f}", .{ alias, qi(t.name) }) catch return reject(out, "partition: out of memory");
            }
            var v: std.ArrayList(u8) = .empty;
            leafSelect(&v, a, mc, fc, src, if (with_oid) l.name else null) catch return reject(out, "partition: out of memory");
            const ddl = std.fmt.allocPrint(a, "CREATE VIEW {f} AS {s}", .{ qi(l.name), v.items }) catch return reject(out, "partition: out of memory");
            if (execOn(sc, ddl, a)) |e| return rejectFmt(out, "cannot build the read view: {s}", .{e});
            if (parent.items.len > 0) parent.appendSlice(a, " UNION ALL ") catch return reject(out, "partition: out of memory");
            parent.appendSlice(a, v.items) catch return reject(out, "partition: out of memory");
        }
        if (parent.items.len == 0) leafSelect(&parent, a, mc, null, "", if (with_oid) t.name else null) catch return reject(out, "partition: out of memory");
        const ddl = std.fmt.allocPrint(a, "CREATE VIEW {f} AS {s}", .{ qi(t.name), parent.items }) catch return reject(out, "partition: out of memory");
        if (execOn(sc, ddl, a)) |e| return rejectFmt(out, "cannot build the read view: {s}", .{e});
    }
    const sql = if (with_oid) withoutTableoidStar(req.conn, req.sql, desc, a) orelse req.sql else req.sql;
    if (lockDown(sc, a)) |e| return rejectFmt(out, "cannot restrict the temporary DuckDB: {s}", .{e});
    return runOn(out, sc, sql);
}

pub fn dropLeafFile(fd: c_int, payload: []const u8, a: std.mem.Allocator) bool {
    const out: sqlendpoint.Out = .{ .fd = fd, .a = a };
    const sep = std.mem.indexOfScalar(u8, payload, 0x1f) orelse return out.frame('E', "partition: invalid drop request");
    const table = payload[0..sep];
    const leaf = payload[sep + 1 ..];
    if (!partmanager.validKey(leaf)) return out.frame('E', "partition: invalid partition name");
    dblock.lock();
    defer dblock.unlock();
    const repl = partmanager.g_ctx orelse return out.frame('E', "partition: the replicator is not running");
    const ti = partTable(repl, table) orelse return out.frame('E', "partition: not a partition table");
    const pi = repl.main.tables[ti].part orelse return out.frame('E', "partition: table has no partition writer");
    if (!releaseLeaf(repl, pi, leaf)) return out.frame('E', "partition: the file has an open write transaction");
    const path = partmanager.partPath(repl.parts[pi], repl.db_dir, leaf) catch return out.frame('E', "partition: out of memory");
    defer std.heap.c_allocator.free(path);
    for ([_][]const u8{ "", ".wal" }) |ext| {
        const z = std.fmt.allocPrintSentinel(a, "{s}{s}", .{ path, ext }, 0) catch return out.frame('E', "partition: out of memory");
        _ = os.unlink(z.ptr);
    }
    return out.frame('C', "DROP TABLE");
}

pub fn checkDefault(fd: c_int, conn: c.duckdb_connection, payload: []const u8, a: std.mem.Allocator) bool {
    const out: sqlendpoint.Out = .{ .fd = fd, .a = a };
    const parts = partbounds.split(payload);
    const desc = partbounds.parse(a, parts.desc orelse return out.frame('E', "partition: invalid request")) catch return out.frame('E', "partition: invalid partition descriptor");
    dblock.lock();
    defer dblock.unlock();
    const repl = partmanager.g_ctx orelse return out.frame('E', "partition: the replicator is not running");
    for (desc.tables) |*t| {
        const d = t.defaultLeaf() orelse continue;
        const ti = partTable(repl, t.name) orelse continue;
        const pi = repl.main.tables[ti].read_part.?;
        const mc = columns(conn, null, t.name, a) orelse return out.frame('E', "partition: cannot read the column list");
        var key_type: []const u8 = "VARCHAR";
        for (mc) |col| if (std.ascii.eqlIgnoreCase(col.name, t.key)) {
            key_type = col.type_name;
        };
        const path = partmanager.partPath(repl.parts[pi], repl.db_dir, d.name) catch return out.frame('E', "partition: out of memory");
        defer std.heap.c_allocator.free(path);
        if (!partmanager.fileExists(path)) continue;
        if (!releaseLeaf(repl, pi, d.name)) return out.frame('E', "partition: the default partition file has an open write transaction");
        var db: c.duckdb_database = null;
        if (!partmanager.openDuck(":memory:", partmanager.instanceLimit(), read_threads, false, &db)) return out.frame('E', "partition: cannot open the temporary DuckDB");
        defer c.duckdb_close(&db);
        var sc: c.duckdb_connection = null;
        if (c.duckdb_connect(db, &sc) != c.DuckDBSuccess) return out.frame('E', "partition: cannot connect to the temporary DuckDB");
        defer c.duckdb_disconnect(&sc);
        if (partmanager.attachFile(sc, path, "pdef", true)) |e| return out.frame('E', e);
        const fc = columns(sc, "pdef", t.name, a) orelse return out.frame('E', "partition: cannot read the column list");
        if (fc.len == 0) continue;
        if (lockDown(sc, a)) |e| return out.frame('E', e);
        const col = std.fmt.allocPrint(a, "{f}", .{qi(t.key)}) catch return out.frame('E', "partition: out of memory");
        const routed = partbounds.routeExpr(a, t, col, key_type) catch return out.frame('E', "partition: out of memory");
        const q = std.fmt.allocPrintSentinel(a, "SELECT count(*) FROM pdef.main.{f} WHERE {s} IS DISTINCT FROM '{s}'", .{ qi(t.name), routed, d.name }, 0) catch return out.frame('E', "partition: out of memory");
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(sc, q.ptr, &r) != c.DuckDBSuccess) return out.frame('E', std.mem.span(c.duckdb_result_error(&r)));
        if (c.duckdb_value_int64(&r, 0, 0) > 0) {
            const msg = std.fmt.allocPrint(a, "updated partition constraint for default partition \"{s}\" would be violated by some row", .{d.name}) catch "updated partition constraint for default partition would be violated by some row";
            return out.frame('E', pgerr.make(a, pgerr.check_violation, msg, null));
        }
    }
    return out.frame('C', "CHECK");
}

pub fn read(req: sqlendpoint.Request, w: []const u8) bool {
    if (req.desc) |d| return readNative(req, d);
    const repl = req.ctx;
    const out = req.out;
    const conn = req.conn;
    const sql = req.sql;
    const a = req.a;
    const json = serialize(conn, sql, a) orelse return reject(out, "partition: cannot parse the statement");
    const root = std.json.parseFromSliceLeaky(Value, a, json, .{}) catch return reject(out, "partition: cannot read the syntax tree");
    if (field(root, "error")) |e| if (e == .bool and e.bool) {
        if (sqlendpoint.anyOf(w, &.{ "CREATE", "ALTER", "DROP", "COMMENT", "DESCRIBE", "SHOW", "EXPLAIN", "PRAGMA", "SUMMARIZE" })) return false;
        const msg = str(field(root, "error_message"));
        return rejectFmt(out, "only SELECT is supported on partition tables ({s})", .{msg});
    };
    var st: Scan = .{ .a = a, .repl = repl };
    walk(&st, field(root, "statements") orelse return false);
    if (st.err) |e| return reject(out, e);
    if (st.refs.items.len == 0) return false;
    const pi = repl.main.tables[st.refs.items[0]].read_part.?;
    for (st.refs.items) |ti| if (repl.main.tables[ti].read_part.? != pi) return reject(out, "partition: a query can only read tables of the same partition");
    const main_cols = a.alloc([]Col, st.refs.items.len) catch return false;
    for (st.refs.items, main_cols) |ti, *mc| {
        mc.* = columns(conn, null, repl.main.tables[ti].name, a) orelse return reject(out, "partition: cannot read the column list");
        if (mc.len == 0) return rejectFmt(out, "table {s} does not exist in DuckDB yet", .{repl.main.tables[ti].name});
    }
    if (st.keys.items.len == 1) {
        if (partmanager.findOpen(repl.open_parts, pi, st.keys.items[0])) |ps| {
            if (!ps.in_group and fastPath(req, ps, st.refs.items, main_cols)) return true;
        }
    }
    return scratchPath(req, pi, st.keys.items, st.refs.items, main_cols);
}
