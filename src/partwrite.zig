const std = @import("std");
const c = @import("c");
const dblock = @import("dblock.zig");
const replicator = @import("replicator.zig");
const partread = @import("partread.zig");
const sqlendpoint = @import("sqlendpoint.zig");

const gpa = std.heap.c_allocator;
const Repl = replicator.Repl;
const PartSink = replicator.PartSink;
const Tok = replicator.Tok;
const Out = sqlendpoint.Out;
const Col = partread.Col;

const max_keys: usize = 64;
const insert_batch_rows: usize = 1000;
const src_table = "temp.main.__duck_part_src";
const stage_table = "temp.main.__duck_part_stage";

const MainCol = struct { name: []const u8, type_name: []const u8, default: ?[]const u8 };

const Parsed = struct { table: []const u8, cols: ?[]const []const u8, source: []const u8 };

const Toks = struct {
    lx: replicator.Lexer,
    list: std.ArrayList(Tok) = .empty,
    a: std.mem.Allocator,

    fn at(self: *Toks, i: usize) ?Tok {
        while (self.list.items.len <= i) {
            const t = self.lx.next() orelse return null;
            self.list.append(self.a, t) catch return null;
        }
        return self.list.items[i];
    }

    fn isKw(self: *Toks, i: usize, word: []const u8) bool {
        const t = self.at(i) orelse return false;
        return replicator.kw(t, word);
    }

    fn isSym(self: *Toks, i: usize, sym: []const u8) bool {
        const t = self.at(i) orelse return false;
        return !t.word and std.mem.eql(u8, t.text, sym);
    }
};

fn reject(out: Out, msg: []const u8) bool {
    _ = out.frame('E', msg);
    return true;
}

fn rejectFmt(out: Out, comptime f: []const u8, args: anytype) bool {
    const msg = std.fmt.allocPrint(out.a, "partition: " ++ f, args) catch "partition: hết bộ nhớ";
    return reject(out, msg);
}

fn wordRefsPartition(repl: *Repl, text: []const u8) bool {
    var lx: replicator.Lexer = .{ .sql = text };
    while (lx.next()) |t| {
        if (!t.word) continue;
        for (repl.main.tables) |mt| {
            if (mt.read_part != null and replicator.identIs(t, mt.name)) return true;
        }
    }
    return false;
}

fn parseInsert(sql: []const u8, a: std.mem.Allocator, why: *[]const u8) ?Parsed {
    var tk: Toks = .{ .lx = .{ .sql = sql }, .a = a };
    if (!tk.isKw(0, "INSERT")) {
        why.* = "partition: câu lệnh không bắt đầu bằng INSERT";
        return null;
    }
    if (tk.isKw(1, "OR")) {
        why.* = "partition: INSERT OR REPLACE/IGNORE không được hỗ trợ trên bảng partition";
        return null;
    }
    if (!tk.isKw(1, "INTO")) {
        why.* = "partition: cần INSERT INTO <bảng>";
        return null;
    }
    var i: usize = 2;
    var name = tk.at(i) orelse {
        why.* = "partition: thiếu tên bảng";
        return null;
    };
    if (!name.word) {
        why.* = "partition: thiếu tên bảng";
        return null;
    }
    while (tk.isSym(i + 1, ".")) {
        const nx = tk.at(i + 2) orelse break;
        if (!nx.word) break;
        name = nx;
        i += 2;
    }
    i += 1;
    var cols: ?[]const []const u8 = null;
    if (tk.isSym(i, "(") and !(tk.isKw(i + 1, "SELECT") or tk.isKw(i + 1, "WITH") or tk.isKw(i + 1, "VALUES") or tk.isSym(i + 1, "("))) {
        var list: std.ArrayList([]const u8) = .empty;
        i += 1;
        while (true) {
            const t = tk.at(i) orelse {
                why.* = "partition: danh sách cột chưa đóng";
                return null;
            };
            if (!t.word) {
                why.* = "partition: danh sách cột không hợp lệ";
                return null;
            }
            list.append(a, t.text) catch return null;
            i += 1;
            if (tk.isSym(i, ",")) {
                i += 1;
                continue;
            }
            if (tk.isSym(i, ")")) {
                i += 1;
                break;
            }
            why.* = "partition: danh sách cột không hợp lệ";
            return null;
        }
        cols = list.items;
    }
    if (tk.isKw(i, "DEFAULT")) {
        why.* = "partition: INSERT ... DEFAULT VALUES không được hỗ trợ trên bảng partition";
        return null;
    }
    const first = tk.at(i) orelse {
        why.* = "partition: thiếu VALUES hoặc SELECT";
        return null;
    };
    const is_src = replicator.kw(first, "VALUES") or replicator.kw(first, "SELECT") or replicator.kw(first, "WITH") or (!first.word and std.mem.eql(u8, first.text, "("));
    if (!is_src) {
        why.* = "partition: chỉ hỗ trợ INSERT INTO <bảng> [(cột, ...)] VALUES ... hoặc INSERT INTO <bảng> [(cột, ...)] SELECT ...";
        return null;
    }
    const start = @intFromPtr(first.text.ptr) - @intFromPtr(sql.ptr);
    var depth: usize = 0;
    var prev: ?Tok = null;
    var j = i;
    while (true) : (j += 1) {
        const t = (if (j < tk.list.items.len) tk.list.items[j] else tk.lx.next()) orelse break;
        defer prev = t;
        if (!t.word) {
            if (std.mem.eql(u8, t.text, "(")) depth += 1;
            if (std.mem.eql(u8, t.text, ")") and depth > 0) depth -= 1;
            if (std.mem.eql(u8, t.text, "?")) {
                why.* = "partition: câu lệnh có tham số bind chưa được hỗ trợ trên bảng partition";
                return null;
            }
            continue;
        }
        if (prev) |pv| if (!pv.word and std.mem.eql(u8, pv.text, "$") and t.text.len > 0 and std.ascii.isDigit(t.text[0])) {
            why.* = "partition: câu lệnh có tham số bind chưa được hỗ trợ trên bảng partition";
            return null;
        };
        if (depth != 0) continue;
        if (replicator.kw(t, "RETURNING")) {
            why.* = "partition: RETURNING không được hỗ trợ trên bảng partition";
            return null;
        }
        if (replicator.kw(t, "CONFLICT")) if (prev) |pv| if (replicator.kw(pv, "ON")) {
            why.* = "partition: ON CONFLICT không được hỗ trợ trên bảng partition";
            return null;
        };
    }
    const source = std.mem.trimEnd(u8, sql[start..], " \t\r\n;");
    return .{ .table = name.text, .cols = cols, .source = source };
}

fn mainColumns(conn: c.duckdb_connection, table: []const u8, a: std.mem.Allocator) ?[]MainCol {
    const q = std.fmt.allocPrintSentinel(a, "SELECT column_name, data_type, column_default FROM information_schema.columns WHERE table_catalog = current_database() AND table_schema = 'main' AND table_name = '{s}' ORDER BY ordinal_position", .{table}, 0) catch return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, q.ptr, &r) != c.DuckDBSuccess) return null;
    const n: usize = @intCast(c.duckdb_row_count(&r));
    const cols = a.alloc(MainCol, n) catch return null;
    for (cols, 0..) |*col, i| {
        col.* = .{
            .name = valueText(&r, 0, i, a) orelse return null,
            .type_name = valueText(&r, 1, i, a) orelse return null,
            .default = if (c.duckdb_value_is_null(&r, 2, i)) null else (valueText(&r, 2, i, a) orelse return null),
        };
    }
    return cols;
}

fn valueText(r: *c.duckdb_result, col: usize, row: usize, a: std.mem.Allocator) ?[]const u8 {
    const v = c.duckdb_value_varchar(r, col, row);
    if (v == null) return null;
    defer c.duckdb_free(v);
    return a.dupe(u8, std.mem.span(v)) catch null;
}

fn scalarText(conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator) ?[]const u8 {
    const z = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) return null;
    if (c.duckdb_row_count(&r) == 0 or c.duckdb_value_is_null(&r, 0, 0)) return null;
    return valueText(&r, 0, 0, a);
}

fn qi(a: std.mem.Allocator, name: []const u8) []const u8 {
    const esc = std.mem.replaceOwned(u8, a, name, "\"", "\"\"") catch return name;
    return std.fmt.allocPrint(a, "\"{s}\"", .{esc}) catch name;
}

fn findMain(cols: []const MainCol, name: []const u8) ?usize {
    for (cols, 0..) |col, i| if (std.ascii.eqlIgnoreCase(col.name, name)) return i;
    return null;
}

fn findCol(cols: []const Col, name: []const u8) ?usize {
    for (cols, 0..) |col, i| if (std.ascii.eqlIgnoreCase(col.name, name)) return i;
    return null;
}

fn dropStaging(conn: c.duckdb_connection, a: std.mem.Allocator) void {
    _ = partread.execOn(conn, "DROP TABLE IF EXISTS " ++ src_table, a);
    _ = partread.execOn(conn, "DROP TABLE IF EXISTS " ++ stage_table, a);
}

fn snapshotDone(conn: c.duckdb_connection, a: std.mem.Allocator) bool {
    const v = scalarText(conn, "SELECT lsn FROM main._meta", a) orelse return false;
    return !std.mem.eql(u8, v, "0");
}

pub fn insert(out: Out, conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator, in_txn: bool, repl: *Repl) bool {
    var why: []const u8 = "";
    const p = parseInsert(sql, a, &why) orelse {
        if (!wordRefsPartition(repl, sql)) return false;
        return reject(out, why);
    };
    const ti = partread.partTable(repl, p.table) orelse {
        if (!wordRefsPartition(repl, sql)) return false;
        return reject(out, "partition: ghi vào bảng khác bằng dữ liệu đọc từ bảng partition chưa được hỗ trợ");
    };
    const pi = repl.main.tables[ti].part orelse return reject(out, "partition: bảng không có partition ghi");
    if (!repl.sql_part_writes) return reject(out, "partition: ghi trực tiếp vào bảng partition qua endpoint chỉ được hỗ trợ khi database bật only=on");
    const table = repl.main.tables[ti].name;
    if (in_txn) return rejectFmt(out, "INSERT vào bảng {s} không được chạy trong giao dịch mở (BEGIN), hãy ghi ở chế độ autocommit", .{table});
    if (wordRefsPartition(repl, p.source)) return rejectFmt(out, "INSERT vào bảng {s} không được đọc từ bảng partition", .{table});
    const main_cols = mainColumns(conn, table, a) orelse return reject(out, "partition: không đọc được danh sách cột");
    if (main_cols.len == 0) return rejectFmt(out, "bảng {s} chưa có trong DuckDB", .{table});
    const key = repl.parts[pi].key;
    const key_idx = findMain(main_cols, key) orelse return rejectFmt(out, "bảng {s} không có cột khóa {s}", .{ table, key });
    if (!snapshotDone(conn, a)) return reject(out, "partition: replicator chưa xong snapshot đầu tiên, thử lại sau");

    const target = a.alloc(?usize, main_cols.len) catch return reject(out, "partition: hết bộ nhớ");
    @memset(target, null);
    var ntarget: usize = 0;
    if (p.cols) |cols| {
        for (cols, 0..) |cn, j| {
            const mi = findMain(main_cols, cn) orelse return rejectFmt(out, "bảng {s} không có cột {s}", .{ table, cn });
            if (target[mi] != null) return rejectFmt(out, "cột {s} xuất hiện hai lần", .{cn});
            target[mi] = j;
        }
        ntarget = cols.len;
    } else {
        for (target, 0..) |*t, j| t.* = j;
        ntarget = main_cols.len;
    }

    dropStaging(conn, a);
    defer dropStaging(conn, a);
    const src_sql = std.fmt.allocPrint(a, "CREATE TEMP TABLE {s} AS {s}", .{ src_table, p.source }) catch return reject(out, "partition: hết bộ nhớ");
    if (partread.execOn(conn, src_sql, a)) |e| return reject(out, e);
    const src_cols = partread.columns(conn, "temp", "__duck_part_src", a) orelse return reject(out, "partition: không đọc được cột của nguồn INSERT");
    if (src_cols.len != ntarget) return rejectFmt(out, "INSERT có {d} cột giá trị nhưng {d} cột đích", .{ src_cols.len, ntarget });

    var stage: std.ArrayList(u8) = .empty;
    stage.print(a, "CREATE TEMP TABLE {s} AS SELECT ", .{stage_table}) catch return false;
    for (main_cols, target, 0..) |mc, t, i| {
        if (i > 0) stage.appendSlice(a, ", ") catch return false;
        if (t) |j|
            stage.print(a, "CAST({s} AS {s}) AS {s}", .{ qi(a, src_cols[j].name), mc.type_name, qi(a, mc.name) }) catch return false
        else if (mc.default) |d|
            stage.print(a, "CAST(({s}) AS {s}) AS {s}", .{ d, mc.type_name, qi(a, mc.name) }) catch return false
        else
            stage.print(a, "NULL::{s} AS {s}", .{ mc.type_name, qi(a, mc.name) }) catch return false;
    }
    stage.print(a, " FROM {s}", .{src_table}) catch return false;
    if (partread.execOn(conn, stage.items, a)) |e| return reject(out, e);
    _ = partread.execOn(conn, "DROP TABLE IF EXISTS " ++ src_table, a);

    const kname = main_cols[key_idx].name;
    const nulls_q = std.fmt.allocPrint(a, "SELECT count(*) FROM {s} WHERE {s} IS NULL", .{ stage_table, qi(a, kname) }) catch return false;
    const nulls = scalarText(conn, nulls_q, a) orelse return reject(out, "partition: không kiểm tra được cột khóa");
    if (!std.mem.eql(u8, nulls, "0")) return rejectFmt(out, "{s} dòng có {s} là NULL", .{ nulls, kname });
    const keys_q = std.fmt.allocPrintSentinel(a, "SELECT DISTINCT CAST({s} AS VARCHAR) AS k FROM {s} ORDER BY k LIMIT {d}", .{ qi(a, kname), stage_table, max_keys + 1 }, 0) catch return false;
    var kr: c.duckdb_result = undefined;
    if (c.duckdb_query(conn, keys_q.ptr, &kr) != c.DuckDBSuccess) {
        defer c.duckdb_destroy_result(&kr);
        return reject(out, std.mem.span(c.duckdb_result_error(&kr)));
    }
    const nk: usize = @intCast(c.duckdb_row_count(&kr));
    const keys = a.alloc([]const u8, nk) catch {
        c.duckdb_destroy_result(&kr);
        return false;
    };
    for (keys, 0..) |*k, i| k.* = valueText(&kr, 0, i, a) orelse "";
    c.duckdb_destroy_result(&kr);
    if (nk > max_keys) return rejectFmt(out, "tối đa {d} giá trị {s} mỗi câu INSERT", .{ max_keys, kname });
    for (keys) |k| if (!replicator.validKey(k)) return rejectFmt(out, "giá trị {s} = '{s}' không hợp lệ", .{ kname, k });
    if (nk == 0) return out.frame('C', "INSERT 0 0");

    var opened: std.ArrayList(*PartSink) = .empty;
    var total: u64 = 0;
    var failed: ?[]const u8 = null;
    for (keys) |k| {
        const ps = repl.sqlOpenPart(pi, k) catch {
            failed = std.fmt.allocPrint(a, "partition: không mở được file của {s} = {s}", .{ kname, k }) catch "partition: không mở được file";
            break;
        };
        opened.append(a, ps) catch {
            failed = "partition: hết bộ nhớ";
            _ = repl.sqlEndPart(ps, false);
            break;
        };
        total += writeKey(repl, conn, ps, pi, table, main_cols, kname, k, a) catch |e| {
            failed = std.fmt.allocPrint(a, "partition: ghi file {s} = {s} lỗi: {s}", .{ kname, k, errText(e) }) catch "partition: ghi file lỗi";
            break;
        };
    }
    if (failed) |msg| {
        for (opened.items) |ps| {
            _ = repl.sqlEndPart(ps, false);
            replicator.releaseTables(ps);
        }
        repl.capParts(pi);
        return reject(out, msg);
    }
    var done: std.ArrayList(u8) = .empty;
    for (opened.items, keys) |ps, k| {
        if (failed != null) {
            _ = repl.sqlEndPart(ps, false);
            continue;
        }
        if (!repl.sqlEndPart(ps, true)) {
            failed = std.fmt.allocPrint(a, "partition: commit file {s} = {s} lỗi; các file đã commit: [{s}]", .{ kname, k, done.items }) catch "partition: commit lỗi";
            continue;
        }
        if (done.items.len > 0) done.appendSlice(a, ", ") catch {};
        done.appendSlice(a, k) catch {};
    }
    repl.capParts(pi);
    if (failed) |msg| return reject(out, msg);
    var tag_buf: [64]u8 = undefined;
    const tag = std.fmt.bufPrint(&tag_buf, "INSERT 0 {d}", .{total}) catch "INSERT";
    return out.frame('C', tag);
}

threadlocal var t_err: []const u8 = "";

fn errText(e: anyerror) []const u8 {
    if (t_err.len > 0) return t_err;
    return @errorName(e);
}

fn setErr(a: std.mem.Allocator, msg: []const u8) error{PartWrite} {
    t_err = a.dupe(u8, msg) catch "lỗi";
    return error.PartWrite;
}

fn runPart(ps: *PartSink, sql: []const u8, a: std.mem.Allocator) error{PartWrite}!void {
    if (partread.execOn(ps.sink.db, sql, a)) |e| return setErr(a, e);
}

fn createSequences(ps: *PartSink, ddl: []const u8, a: std.mem.Allocator) error{PartWrite}!void {
    const pat = "nextval('";
    var pos: usize = 0;
    while (std.mem.indexOfPos(u8, ddl, pos, pat)) |at| {
        const s = at + pat.len;
        const e = std.mem.indexOfScalarPos(u8, ddl, s, '\'') orelse break;
        pos = e;
        const q = std.fmt.allocPrint(a, "CREATE SEQUENCE IF NOT EXISTS {s}", .{ddl[s..e]}) catch return setErr(a, "hết bộ nhớ");
        try runPart(ps, q, a);
    }
}

fn ensureTable(conn: c.duckdb_connection, ps: *PartSink, table: []const u8, main_cols: []const MainCol, a: std.mem.Allocator) error{PartWrite}![]Col {
    var fc = partread.columns(ps.sink.db, null, table, a) orelse return setErr(a, "không đọc được cột của file partition");
    var changed = false;
    if (fc.len == 0) {
        const q = std.fmt.allocPrint(a, "SELECT sql FROM duckdb_tables() WHERE database_name = current_database() AND schema_name = 'main' AND table_name = '{s}'", .{table}) catch return setErr(a, "hết bộ nhớ");
        const ddl = scalarText(conn, q, a) orelse return setErr(a, "không đọc được câu CREATE của bảng chính");
        try createSequences(ps, ddl, a);
        try runPart(ps, ddl, a);
        changed = true;
    } else {
        for (main_cols) |mc| {
            if (findCol(fc, mc.name) != null) continue;
            const q = std.fmt.allocPrint(a, "ALTER TABLE {s} ADD COLUMN {s} {s}", .{ qi(a, table), qi(a, mc.name), mc.type_name }) catch return setErr(a, "hết bộ nhớ");
            try runPart(ps, q, a);
            changed = true;
        }
    }
    if (!changed) return fc;
    replicator.releaseTables(ps);
    fc = partread.columns(ps.sink.db, null, table, a) orelse return setErr(a, "không đọc được cột của file partition");
    return fc;
}

fn fetchSql(fc: []const Col, main_cols: []const MainCol, kname: []const u8, key: []const u8, as_text: bool, a: std.mem.Allocator) ![:0]const u8 {
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(a, "SELECT ");
    for (fc, 0..) |col, i| {
        if (i > 0) try q.appendSlice(a, ", ");
        if (as_text) try q.appendSlice(a, "CAST(");
        if (findMain(main_cols, col.name)) |mi|
            try q.print(a, "CAST({s} AS {s})", .{ qi(a, main_cols[mi].name), col.type_name })
        else
            try q.print(a, "NULL::{s}", .{col.type_name});
        if (as_text) try q.appendSlice(a, " AS VARCHAR)");
        try q.print(a, " AS {s}", .{qi(a, col.name)});
    }
    try q.print(a, " FROM {s} WHERE CAST({s} AS VARCHAR) = '{s}'", .{ stage_table, qi(a, kname), key });
    return q.toOwnedSliceSentinel(a, 0);
}

fn writeKey(repl: *Repl, conn: c.duckdb_connection, ps: *PartSink, pi: usize, table: []const u8, main_cols: []const MainCol, kname: []const u8, key: []const u8, a: std.mem.Allocator) error{PartWrite}!u64 {
    t_err = "";
    const fc = try ensureTable(conn, ps, table, main_cols, a);
    const writer = repl.parts[pi].writer;
    const q = fetchSql(fc, main_cols, kname, key, writer == .insert, a) catch return setErr(a, "hết bộ nhớ");
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, q.ptr, &r) != c.DuckDBSuccess) return setErr(a, std.mem.span(c.duckdb_result_error(&r)));
    return switch (writer) {
        .appender => appendRows(ps, table, &r, a),
        .insert => insertRows(ps, table, fc, &r, a),
    };
}

fn appendRows(ps: *PartSink, table: []const u8, r: *c.duckdb_result, a: std.mem.Allocator) error{PartWrite}!u64 {
    const zt = std.fmt.allocPrintSentinel(a, "{s}", .{table}, 0) catch return setErr(a, "hết bộ nhớ");
    var app: c.duckdb_appender = null;
    if (c.duckdb_appender_create(ps.sink.db, null, zt.ptr, &app) != c.DuckDBSuccess) {
        const msg = if (app != null) std.mem.span(c.duckdb_appender_error(app)) else "không mở được appender";
        const e = setErr(a, msg);
        _ = c.duckdb_appender_destroy(&app);
        return e;
    }
    defer _ = c.duckdb_appender_destroy(&app);
    var n: u64 = 0;
    while (true) {
        var chunk = c.duckdb_fetch_chunk(r.*);
        if (chunk == null) break;
        defer c.duckdb_destroy_data_chunk(&chunk);
        n += c.duckdb_data_chunk_get_size(chunk);
        if (c.duckdb_append_data_chunk(app, chunk) != c.DuckDBSuccess) return setErr(a, std.mem.span(c.duckdb_appender_error(app)));
    }
    if (c.duckdb_appender_flush(app) != c.DuckDBSuccess) return setErr(a, std.mem.span(c.duckdb_appender_error(app)));
    return n;
}

fn insertRows(ps: *PartSink, table: []const u8, fc: []const Col, r: *c.duckdb_result, a: std.mem.Allocator) error{PartWrite}!u64 {
    var head: std.ArrayList(u8) = .empty;
    head.print(a, "INSERT INTO {s} (", .{qi(a, table)}) catch return setErr(a, "hết bộ nhớ");
    for (fc, 0..) |col, i| {
        if (i > 0) head.appendSlice(a, ", ") catch return setErr(a, "hết bộ nhớ");
        head.appendSlice(a, qi(a, col.name)) catch return setErr(a, "hết bộ nhớ");
    }
    head.appendSlice(a, ") VALUES ") catch return setErr(a, "hết bộ nhớ");
    const rows: usize = @intCast(c.duckdb_row_count(r));
    var stmt: std.ArrayList(u8) = .empty;
    var in_batch: usize = 0;
    var row: usize = 0;
    while (row < rows) : (row += 1) {
        if (in_batch == 0) {
            stmt.clearRetainingCapacity();
            stmt.appendSlice(a, head.items) catch return setErr(a, "hết bộ nhớ");
        } else stmt.appendSlice(a, ", ") catch return setErr(a, "hết bộ nhớ");
        stmt.append(a, '(') catch return setErr(a, "hết bộ nhớ");
        for (fc, 0..) |col, ci| {
            if (ci > 0) stmt.appendSlice(a, ", ") catch return setErr(a, "hết bộ nhớ");
            if (c.duckdb_value_is_null(r, ci, row)) {
                stmt.appendSlice(a, "NULL") catch return setErr(a, "hết bộ nhớ");
                continue;
            }
            const v = c.duckdb_value_varchar(r, ci, row);
            if (v == null) return setErr(a, "không đọc được giá trị");
            defer c.duckdb_free(v);
            stmt.append(a, '\'') catch return setErr(a, "hết bộ nhớ");
            for (std.mem.span(v)) |ch| {
                if (ch == '\'') stmt.append(a, '\'') catch return setErr(a, "hết bộ nhớ");
                stmt.append(a, ch) catch return setErr(a, "hết bộ nhớ");
            }
            stmt.print(a, "'::{s}", .{col.type_name}) catch return setErr(a, "hết bộ nhớ");
        }
        stmt.append(a, ')') catch return setErr(a, "hết bộ nhớ");
        in_batch += 1;
        if (in_batch == insert_batch_rows or row + 1 == rows) {
            try runPart(ps, stmt.items, a);
            in_batch = 0;
        }
    }
    return rows;
}

fn ddlTouches(repl: *Repl, sql: []const u8) bool {
    if (createTable(sql)) return false;
    for (repl.main.tables) |mt| {
        if (mt.part != null and replicator.ddlTargets(sql, mt.name)) return true;
    }
    return false;
}

fn createTable(sql: []const u8) bool {
    var lx: replicator.Lexer = .{ .sql = sql };
    const t0 = lx.next() orelse return false;
    if (!replicator.kw(t0, "CREATE")) return false;
    while (lx.next()) |t| {
        if (replicator.kw(t, "TABLE")) return true;
        if (!(replicator.kw(t, "OR") or replicator.kw(t, "REPLACE") or replicator.kw(t, "TEMP") or replicator.kw(t, "TEMPORARY") or replicator.kw(t, "UNLOGGED"))) return false;
    }
    return false;
}

pub const Pending = std.ArrayList([]u8);

pub fn afterDdl(pending: *Pending, in_txn: bool, conn: c.duckdb_connection, sql: []const u8) void {
    const repl = replicator.g_repl orelse return;
    if (!repl.sql_part_writes or !ddlTouches(repl, sql)) return;
    if (in_txn) {
        const copy = gpa.dupe(u8, sql) catch return;
        pending.append(gpa, copy) catch gpa.free(copy);
        return;
    }
    dblock.lock();
    defer dblock.unlock();
    fanOut(conn, sql);
}

pub fn flushPending(pending: *Pending, conn: c.duckdb_connection) void {
    if (pending.items.len > 0) {
        dblock.lock();
        defer dblock.unlock();
        for (pending.items) |sql| fanOut(conn, sql);
    }
    dropPending(pending);
}

pub fn dropPending(pending: *Pending) void {
    for (pending.items) |sql| gpa.free(sql);
    pending.clearRetainingCapacity();
}

fn fanOut(conn: c.duckdb_connection, sql: []const u8) void {
    const repl = replicator.g_repl orelse return;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for (repl.parts, 0..) |pc, pi| {
        var hit = false;
        for (repl.main.tables) |mt| {
            if (mt.part == pi and replicator.ddlTargets(sql, mt.name)) hit = true;
        }
        if (!hit) continue;
        const pattern = std.mem.replaceOwned(u8, a, pc.file, "{key}", "*") catch return;
        const full = std.fs.path.join(a, &.{ repl.db_dir, pattern }) catch return;
        const q = std.fmt.allocPrintSentinel(a, "SELECT file FROM glob('{s}') ORDER BY file", .{full}, 0) catch return;
        var res: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&res);
        if (c.duckdb_query(conn, q.ptr, &res) != c.DuckDBSuccess) {
            std.debug.print("partition: không liệt kê được file {s} để áp DDL\n", .{pc.name});
            continue;
        }
        const prefix_len = repl.db_dir.len + 1;
        var i: u64 = 0;
        while (i < c.duckdb_row_count(&res)) : (i += 1) {
            const path = valueText(&res, 0, i, a) orelse continue;
            if (path.len <= prefix_len or std.mem.eql(u8, path, repl.main_path)) continue;
            const key = replicator.keyFromPath(pc.file, path[prefix_len..]) orelse continue;
            const ps = repl.sqlOpenPart(pi, key) catch {
                std.debug.print("partition: không mở được {s} để áp DDL\n", .{path});
                continue;
            };
            repl.applyDdlPart(ps, sql) catch {
                std.debug.print("partition: áp DDL vào {s} lỗi: {s}\n", .{ path, sql });
                _ = repl.sqlEndPart(ps, false);
                continue;
            };
            if (!repl.sqlEndPart(ps, true)) std.debug.print("partition: commit DDL vào {s} lỗi\n", .{path});
            replicator.releaseTables(ps);
        }
        repl.capParts(pi);
    }
}
