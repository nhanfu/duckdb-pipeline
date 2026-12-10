const std = @import("std");
const c = @import("c");
const dblock = @import("dblock.zig");
const replicator = @import("replicator.zig");
const partsink = @import("partsink.zig");
const sqlendpoint = @import("sqlendpoint.zig");
const duckonly_writer = @import("duckonly_writer.zig");

const Value = std.json.Value;
const Repl = replicator.Repl;

const read_memory_limit = "1GB";
const read_threads = "2";
const max_keys: usize = 64;

const Base = struct { ti: usize, qual: []const u8 };

const Scan = struct {
    a: std.mem.Allocator,
    repl: *Repl,
    refs: std.ArrayList(usize) = .empty,
    keys: std.ArrayList([]const u8) = .empty,
    err: ?[]const u8 = null,

    fn addRef(st: *Scan, ti: usize) void {
        for (st.refs.items) |x| if (x == ti) return;
        st.refs.append(st.a, ti) catch {
            st.err = "partition: hết bộ nhớ";
        };
    }

    fn addKey(st: *Scan, k: []const u8) void {
        for (st.keys.items) |x| if (std.mem.eql(u8, x, k)) return;
        st.keys.append(st.a, k) catch {
            st.err = "partition: hết bộ nhớ";
        };
    }
};

pub const Col = struct { name: []const u8, type_name: []const u8 };

pub fn serve(fd: c_int, conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator, in_txn: bool) ?bool {
    const repl = replicator.g_repl orelse return null;
    if (!mentions(repl, sql)) return null;
    var buf: std.ArrayList(u8) = .empty;
    const out: sqlendpoint.Out = .{ .fd = fd, .buf = &buf, .a = a };
    dblock.lock();
    const handled = route(out, conn, sql, a, in_txn);
    dblock.unlock();
    if (!handled) return null;
    return sqlendpoint.writeAll(fd, buf.items);
}

fn reject(out: sqlendpoint.Out, msg: []const u8) bool {
    _ = out.frame('E', msg);
    return true;
}

fn rejectFmt(out: sqlendpoint.Out, comptime f: []const u8, args: anytype) bool {
    const msg = std.fmt.allocPrint(out.a, "partition: " ++ f, args) catch "partition: hết bộ nhớ";
    return reject(out, msg);
}

fn isIdent(ch: u8) bool {
    return std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '$' or ch >= 0x80;
}

fn mentionsWord(sql: []const u8, word: []const u8) bool {
    var i: usize = 0;
    while (i + word.len <= sql.len) : (i += 1) {
        if (!std.ascii.eqlIgnoreCase(sql[i .. i + word.len], word)) continue;
        if (i > 0 and isIdent(sql[i - 1])) continue;
        if (i + word.len < sql.len and isIdent(sql[i + word.len])) continue;
        return true;
    }
    return false;
}

pub fn partTable(repl: *Repl, name: []const u8) ?usize {
    for (repl.main.tables, 0..) |t, ti| {
        if (t.read_part == null) continue;
        if (std.ascii.eqlIgnoreCase(t.name, name)) return ti;
    }
    return null;
}

fn mentions(repl: *Repl, sql: []const u8) bool {
    for (repl.main.tables) |t| {
        if (t.read_part != null and mentionsWord(sql, t.name)) return true;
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
                    st.err = "partition: hết bộ nhớ";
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
                if (!partsink.validKey(k)) {
                    st.err = std.fmt.allocPrint(st.a, "partition: giá trị {s} = '{s}' không hợp lệ", .{ key, k }) catch "partition: hết bộ nhớ";
                    return;
                }
                st.addKey(k);
            }
        }
        if (!found) {
            st.err = std.fmt.allocPrint(st.a, "partition: bảng {s} cần điều kiện {s} = hằng số hoặc {s} IN (hằng số, ...) trong WHERE của chính SELECT đọc bảng (nối bằng AND; khi có JOIN phải ghi {s}.{s})", .{ st.repl.main.tables[b.ti].name, key, key, b.qual, key }) catch "partition: hết bộ nhớ";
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
    const z = std.fmt.allocPrintSentinel(out.a, "{s}", .{sql}, 0) catch return reject(out, "partition: hết bộ nhớ");
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) return reject(out, std.mem.span(c.duckdb_result_error(&r)));
    _ = sqlendpoint.sendRows(out, &r);
    return true;
}

pub fn execOn(conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator) ?[]const u8 {
    const z = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return "hết bộ nhớ";
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) return a.dupe(u8, std.mem.span(c.duckdb_result_error(&r))) catch "lỗi DuckDB";
    return null;
}

fn fastPath(out: sqlendpoint.Out, repl: *Repl, ps: *partsink.PartSink, refs: []const usize, main_cols: []const []Col, sql: []const u8) bool {
    var pc: c.duckdb_connection = null;
    if (c.duckdb_connect(ps.database, &pc) != c.DuckDBSuccess) return false;
    defer c.duckdb_disconnect(&pc);
    for (refs, main_cols) |ti, mc| {
        const fc = columns(pc, null, repl.main.tables[ti].name, out.a) orelse return false;
        if (!sameNames(fc, mc)) return false;
    }
    return runOn(out, pc, sql);
}

fn scratchPath(out: sqlendpoint.Out, repl: *Repl, pi: usize, keys: []const []const u8, refs: []const usize, main_cols: []const []Col, sql: []const u8) bool {
    const a = out.a;
    for (keys) |k| {
        if (partsink.findOpen(&repl.open_parts, pi, k)) |ps| {
            if (!partsink.releaseIdle(&repl.open_parts, ps)) return rejectFmt(out, "file {s} đang có giao dịch ghi", .{k});
        }
    }
    var db: c.duckdb_database = null;
    if (!partsink.openDuck(":memory:", read_memory_limit, read_threads, false, &db)) return reject(out, "partition: không mở được DuckDB tạm để đọc");
    defer c.duckdb_close(&db);
    var sc: c.duckdb_connection = null;
    if (c.duckdb_connect(db, &sc) != c.DuckDBSuccess) return reject(out, "partition: không kết nối được DuckDB tạm");
    defer c.duckdb_disconnect(&sc);
    const views = a.alloc(std.ArrayList(u8), refs.len) catch return reject(out, "partition: hết bộ nhớ");
    for (views) |*v| v.* = .empty;
    var n: usize = 0;
    for (keys) |k| {
        const path = partsink.partPath(repl.parts[pi], repl.db_dir, k) catch return reject(out, "partition: hết bộ nhớ");
        defer std.heap.c_allocator.free(path);
        if (!partsink.fileExists(path)) continue;
        const alias = std.fmt.allocPrint(a, "p{d}", .{n}) catch return reject(out, "partition: hết bộ nhớ");
        const esc = std.mem.replaceOwned(u8, a, path, "'", "''") catch return reject(out, "partition: hết bộ nhớ");
        const att = std.fmt.allocPrint(a, "ATTACH '{s}' AS {s} (READ_ONLY)", .{ esc, alias }) catch return reject(out, "partition: hết bộ nhớ");
        if (execOn(sc, att, a)) |e| return rejectFmt(out, "không mở được file {s}: {s}", .{ path, e });
        n += 1;
        for (refs, main_cols, views) |ti, mc, *v| {
            const name = repl.main.tables[ti].name;
            const fc = columns(sc, alias, name, a) orelse return reject(out, "partition: không đọc được danh sách cột");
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
        if (execOn(sc, ddl, a)) |e| return rejectFmt(out, "không dựng được view đọc: {s}", .{e});
    }
    return runOn(out, sc, sql);
}

fn route(out: sqlendpoint.Out, conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator, in_txn: bool) bool {
    const repl = replicator.g_repl orelse return false;
    if (!mentions(repl, sql)) return false;
    const w = sqlendpoint.firstWord(sql);
    if (std.ascii.eqlIgnoreCase(w, "INSERT")) return duckonly_writer.insert(out, conn, sql, a, in_txn, repl);
    if (sqlendpoint.anyOf(w, &.{ "UPDATE", "DELETE", "MERGE", "COPY", "TRUNCATE" }))
        return reject(out, "partition: bảng partition chỉ nhận INSERT ... VALUES hoặc INSERT ... SELECT, không hỗ trợ UPDATE/DELETE/MERGE/COPY/TRUNCATE");
    const json = serialize(conn, sql, a) orelse return reject(out, "partition: không phân tích được câu lệnh");
    const root = std.json.parseFromSliceLeaky(Value, a, json, .{}) catch return reject(out, "partition: không đọc được cây cú pháp");
    if (field(root, "error")) |e| if (e == .bool and e.bool) {
        if (sqlendpoint.anyOf(w, &.{ "CREATE", "ALTER", "DROP", "COMMENT", "DESCRIBE", "SHOW", "EXPLAIN", "PRAGMA", "SUMMARIZE" })) return false;
        const msg = str(field(root, "error_message"));
        return rejectFmt(out, "chỉ hỗ trợ SELECT trên bảng partition ({s})", .{msg});
    };
    var st: Scan = .{ .a = a, .repl = repl };
    walk(&st, field(root, "statements") orelse return false);
    if (st.err) |e| return reject(out, e);
    if (st.refs.items.len == 0) return false;
    if (st.keys.items.len > max_keys) return rejectFmt(out, "tối đa {d} giá trị khóa mỗi truy vấn", .{max_keys});
    const pi = repl.main.tables[st.refs.items[0]].read_part.?;
    for (st.refs.items) |ti| if (repl.main.tables[ti].read_part.? != pi) return reject(out, "partition: một truy vấn chỉ đọc được các bảng cùng một partition");
    const main_cols = a.alloc([]Col, st.refs.items.len) catch return false;
    for (st.refs.items, main_cols) |ti, *mc| {
        mc.* = columns(conn, null, repl.main.tables[ti].name, a) orelse return reject(out, "partition: không đọc được danh sách cột");
        if (mc.len == 0) return rejectFmt(out, "bảng {s} chưa có trong DuckDB", .{repl.main.tables[ti].name});
    }
    if (st.keys.items.len == 1) {
        if (partsink.findOpen(&repl.open_parts, pi, st.keys.items[0])) |ps| {
            if (!ps.in_group and fastPath(out, repl, ps, st.refs.items, main_cols, sql)) return true;
        }
    }
    return scratchPath(out, repl, pi, st.keys.items, st.refs.items, main_cols, sql);
}
