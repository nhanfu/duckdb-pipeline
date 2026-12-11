const std = @import("std");
const c = @import("c");
const partmanager = @import("../common/partmanager.zig");
const sqlendpoint = @import("../common/sqlendpoint.zig");
const sqllex = @import("../common/sqllex.zig");

const Value = std.json.Value;

const read_memory_limit = "1GB";
const read_threads = "2";
const max_keys: usize = 64;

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

pub fn mentionsOnlyOff(repl: *partmanager.Ctx, sql: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = sql };
    while (lx.next()) |tok| {
        if (!tok.word) continue;
        for (repl.main.tables) |t| {
            if (t.read_part != null and !t.only and sqllex.identIs(tok, t.name)) return true;
        }
    }
    return false;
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

fn runOn(out: sqlendpoint.Out, conn: c.duckdb_connection, sql: []const u8) bool {
    const z = std.fmt.allocPrintSentinel(out.a, "{s}", .{sql}, 0) catch return reject(out, "partition: out of memory");
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) return reject(out, std.mem.span(c.duckdb_result_error(&r)));
    _ = sqlendpoint.sendRows(out, &r);
    return true;
}

pub fn execOn(conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator) ?[]const u8 {
    const z = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return "out of memory";
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) return a.dupe(u8, std.mem.span(c.duckdb_result_error(&r))) catch "DuckDB error";
    return null;
}

fn fastPath(out: sqlendpoint.Out, repl: *partmanager.Ctx, ps: *partmanager.PartSink, refs: []const usize, main_cols: []const []Col, sql: []const u8) bool {
    var pc: c.duckdb_connection = null;
    if (c.duckdb_connect(ps.database, &pc) != c.DuckDBSuccess) return false;
    defer c.duckdb_disconnect(&pc);
    for (refs, main_cols) |ti, mc| {
        const fc = columns(pc, null, repl.main.tables[ti].name, out.a) orelse return false;
        if (!sameNames(fc, mc)) return false;
    }
    return runOn(out, pc, sql);
}

fn scratchPath(out: sqlendpoint.Out, repl: *partmanager.Ctx, pi: usize, keys: []const []const u8, refs: []const usize, main_cols: []const []Col, sql: []const u8) bool {
    const a = out.a;
    for (keys) |k| {
        if (partmanager.findOpen(repl.open_parts, pi, k)) |ps| {
            if (!partmanager.releaseIdle(repl.open_parts, ps)) return rejectFmt(out, "file {s} has an open write transaction", .{k});
        }
    }
    var db: c.duckdb_database = null;
    if (!partmanager.openDuck(":memory:", read_memory_limit, read_threads, false, &db)) return reject(out, "partition: cannot open the temporary DuckDB for reading");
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
        if (!partmanager.fileExists(path)) continue;
        const alias = std.fmt.allocPrint(a, "p{d}", .{n}) catch return reject(out, "partition: out of memory");
        const esc = std.mem.replaceOwned(u8, a, path, "'", "''") catch return reject(out, "partition: out of memory");
        const att = std.fmt.allocPrint(a, "ATTACH '{s}' AS {s} (READ_ONLY)", .{ esc, alias }) catch return reject(out, "partition: out of memory");
        if (execOn(sc, att, a)) |e| return rejectFmt(out, "cannot open file {s}: {s}", .{ path, e });
        n += 1;
        for (refs, main_cols, views) |ti, mc, *v| {
            const name = repl.main.tables[ti].name;
            const fc = columns(sc, alias, name, a) orelse return reject(out, "partition: cannot read the column list");
            if (fc.len == 0) continue;
            if (v.items.len > 0) v.appendSlice(a, " UNION ALL ") catch return false;
            v.appendSlice(a, "SELECT ") catch return false;
            for (mc, 0..) |col, i| {
                if (i > 0) v.appendSlice(a, ", ") catch return false;
                if (hasCol(fc, col.name))
                    v.print(a, "\"{s}\"", .{col.name}) catch return false
                else
                    v.print(a, "NULL::{s} AS \"{s}\"", .{ col.type_name, col.name }) catch return false;
            }
            v.print(a, " FROM {s}.main.\"{s}\"", .{ alias, name }) catch return false;
        }
    }
    for (refs, main_cols, views) |ti, mc, *v| {
        if (v.items.len == 0) {
            v.appendSlice(a, "SELECT ") catch return false;
            for (mc, 0..) |col, i| {
                if (i > 0) v.appendSlice(a, ", ") catch return false;
                v.print(a, "NULL::{s} AS \"{s}\"", .{ col.type_name, col.name }) catch return false;
            }
            v.appendSlice(a, " WHERE false") catch return false;
        }
        const ddl = std.fmt.allocPrint(a, "CREATE VIEW \"{s}\" AS {s}", .{ repl.main.tables[ti].name, v.items }) catch return false;
        if (execOn(sc, ddl, a)) |e| return rejectFmt(out, "cannot build the read view: {s}", .{e});
    }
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
    if (st.keys.items.len > max_keys) return .{ .err = std.fmt.allocPrint(a, "partition: at most {d} key values per statement", .{max_keys}) catch "partition: too many key values" };
    const pi = repl.main.tables[st.refs.items[0]].read_part.?;
    for (st.refs.items) |ti| if (repl.main.tables[ti].read_part.? != pi) return .{ .err = "partition: a statement can only use tables of the same partition" };
    return .{ .ok = .{ .pi = pi, .keys = st.keys.items } };
}

pub fn read(req: sqlendpoint.Request, w: []const u8) bool {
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
    if (st.keys.items.len > max_keys) return rejectFmt(out, "at most {d} key values per query", .{max_keys});
    const pi = repl.main.tables[st.refs.items[0]].read_part.?;
    for (st.refs.items) |ti| if (repl.main.tables[ti].read_part.? != pi) return reject(out, "partition: a query can only read tables of the same partition");
    const main_cols = a.alloc([]Col, st.refs.items.len) catch return false;
    for (st.refs.items, main_cols) |ti, *mc| {
        mc.* = columns(conn, null, repl.main.tables[ti].name, a) orelse return reject(out, "partition: cannot read the column list");
        if (mc.len == 0) return rejectFmt(out, "table {s} does not exist in DuckDB yet", .{repl.main.tables[ti].name});
    }
    if (st.keys.items.len == 1) {
        if (partmanager.findOpen(repl.open_parts, pi, st.keys.items[0])) |ps| {
            if (!ps.in_group and fastPath(out, repl, ps, st.refs.items, main_cols, sql)) return true;
        }
    }
    return scratchPath(out, repl, pi, st.keys.items, st.refs.items, main_cols, sql);
}
