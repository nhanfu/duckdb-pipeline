const std = @import("std");
const c = @import("c");
const dblock = @import("../common/dblock.zig");
const sqllex = @import("../common/sqllex.zig");
const partsink = @import("../sink/partsink.zig");
const partmanager = @import("../common/partmanager.zig");
const partread = @import("partread.zig");
const sqlendpoint = @import("../common/sqlendpoint.zig");

const gpa = std.heap.c_allocator;
const PartSink = partmanager.PartSink;
const Tok = sqllex.Tok;
const Out = sqlendpoint.Out;
const Col = partread.Col;

const max_keys: usize = 64;
const insert_batch_rows: usize = 1000;
const src_table = "temp.main.__duck_part_src";
const stage_table = "temp.main.__duck_part_stage";

const MainCol = struct { name: []const u8, type_name: []const u8, default: ?[]const u8 };

const Parsed = struct { table: []const u8, cols: ?[]const []const u8, source: []const u8 };

const Toks = struct {
    lx: sqllex.Lexer,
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
        return sqllex.kw(t, word);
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
    const msg = std.fmt.allocPrint(out.a, "partition: " ++ f, args) catch "partition: out of memory";
    return reject(out, msg);
}

fn parseInsert(sql: []const u8, a: std.mem.Allocator, why: *[]const u8) ?Parsed {
    var tk: Toks = .{ .lx = .{ .sql = sql }, .a = a };
    if (!tk.isKw(0, "INSERT")) {
        why.* = "partition: statement does not start with INSERT";
        return null;
    }
    if (tk.isKw(1, "OR")) {
        why.* = "partition: INSERT OR REPLACE/IGNORE is not supported on partition tables";
        return null;
    }
    if (!tk.isKw(1, "INTO")) {
        why.* = "partition: expected INSERT INTO <table>";
        return null;
    }
    var i: usize = 2;
    var name = tk.at(i) orelse {
        why.* = "partition: missing table name";
        return null;
    };
    if (!name.word) {
        why.* = "partition: missing table name";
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
                why.* = "partition: column list is not closed";
                return null;
            };
            if (!t.word) {
                why.* = "partition: invalid column list";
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
            why.* = "partition: invalid column list";
            return null;
        }
        cols = list.items;
    }
    if (tk.isKw(i, "DEFAULT")) {
        why.* = "partition: INSERT ... DEFAULT VALUES is not supported on partition tables";
        return null;
    }
    const first = tk.at(i) orelse {
        why.* = "partition: missing VALUES or SELECT";
        return null;
    };
    const is_src = sqllex.kw(first, "VALUES") or sqllex.kw(first, "SELECT") or sqllex.kw(first, "WITH") or (!first.word and std.mem.eql(u8, first.text, "("));
    if (!is_src) {
        why.* = "partition: only INSERT INTO <table> [(column, ...)] VALUES ... or INSERT INTO <table> [(column, ...)] SELECT ... are supported";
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
                why.* = "partition: statements with bind parameters are not supported on partition tables";
                return null;
            }
            continue;
        }
        if (prev) |pv| if (!pv.word and std.mem.eql(u8, pv.text, "$") and t.text.len > 0 and std.ascii.isDigit(t.text[0])) {
            why.* = "partition: statements with bind parameters are not supported on partition tables";
            return null;
        };
        if (depth != 0) continue;
        if (sqllex.kw(t, "RETURNING")) {
            why.* = "partition: RETURNING is not supported on partition tables";
            return null;
        }
        if (sqllex.kw(t, "CONFLICT")) if (prev) |pv| if (sqllex.kw(pv, "ON")) {
            why.* = "partition: ON CONFLICT is not supported on partition tables";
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

pub fn handle(req: sqlendpoint.Request) bool {
    return insert(req.out, req.conn, req.sql, req.a, req.in_txn, req.ctx);
}

fn insert(out: Out, conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator, in_txn: bool, repl: *partmanager.Ctx) bool {
    var why: []const u8 = "";
    const p = parseInsert(sql, a, &why) orelse {
        if (!partread.refsPartition(repl, sql)) return false;
        return reject(out, why);
    };
    const ti = partread.partTable(repl, p.table) orelse {
        if (!partread.refsPartition(repl, sql)) return false;
        return reject(out, "partition: writing to another table from data read from a partition table is not supported yet");
    };
    const pi = repl.main.tables[ti].part orelse return reject(out, "partition: table has no partition writer");
    if (!repl.writable(repl.main.tables[ti])) return reject(out, "partition: writing directly to a partition table through the endpoint requires only=on for the database or the table");
    const table = repl.main.tables[ti].name;
    if (in_txn) return rejectFmt(out, "INSERT into table {s} cannot run inside an open transaction (BEGIN); write in autocommit mode", .{table});
    if (partread.refsPartition(repl, p.source)) return rejectFmt(out, "INSERT into table {s} cannot read from a partition table", .{table});
    const main_cols = mainColumns(conn, table, a) orelse return reject(out, "partition: cannot read the column list");
    if (main_cols.len == 0) return rejectFmt(out, "table {s} does not exist in DuckDB yet", .{table});
    const key = repl.parts[pi].key;
    const key_idx = findMain(main_cols, key) orelse return rejectFmt(out, "table {s} has no key column {s}", .{ table, key });
    if (!snapshotDone(conn, a)) return reject(out, "partition: replicator has not finished the first snapshot yet, retry later");

    const target = a.alloc(?usize, main_cols.len) catch return reject(out, "partition: out of memory");
    @memset(target, null);
    var ntarget: usize = 0;
    if (p.cols) |cols| {
        for (cols, 0..) |cn, j| {
            const mi = findMain(main_cols, cn) orelse return rejectFmt(out, "table {s} has no column {s}", .{ table, cn });
            if (target[mi] != null) return rejectFmt(out, "column {s} appears twice", .{cn});
            target[mi] = j;
        }
        ntarget = cols.len;
    } else {
        for (target, 0..) |*t, j| t.* = j;
        ntarget = main_cols.len;
    }

    if (csvSource(p.source)) return streamCsv(.{
        .out = out,
        .conn = conn,
        .repl = repl,
        .pi = pi,
        .table = table,
        .main_cols = main_cols,
        .target = target,
        .ntarget = ntarget,
        .key_idx = key_idx,
        .source = p.source,
        .a = a,
    });

    dropStaging(conn, a);
    defer dropStaging(conn, a);
    const src_sql = std.fmt.allocPrint(a, "CREATE TEMP TABLE {s} AS {s}", .{ src_table, p.source }) catch return reject(out, "partition: out of memory");
    if (partread.execOn(conn, src_sql, a)) |e| return reject(out, e);
    const src_cols = partread.columns(conn, "temp", "__duck_part_src", a) orelse return reject(out, "partition: cannot read the columns of the INSERT source");
    if (src_cols.len != ntarget) return rejectFmt(out, "INSERT has {d} value columns but {d} target columns", .{ src_cols.len, ntarget });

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
    const nulls = scalarText(conn, nulls_q, a) orelse return reject(out, "partition: cannot check the key column");
    if (!std.mem.eql(u8, nulls, "0")) return rejectFmt(out, "{s} rows have NULL {s}", .{ nulls, kname });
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
    if (nk > max_keys) return rejectFmt(out, "at most {d} values of {s} per INSERT statement", .{ max_keys, kname });
    for (keys) |k| if (!partmanager.validKey(k)) return rejectFmt(out, "value {s} = '{s}' is not valid", .{ kname, k });
    if (nk == 0) return out.frame('C', "INSERT 0 0");

    var opened: std.ArrayList(*PartSink) = .empty;
    var total: u64 = 0;
    var failed: ?[]const u8 = null;
    for (keys) |k| {
        const ps = repl.openSql(pi, k) catch {
            failed = std.fmt.allocPrint(a, "partition: cannot open the file of {s} = {s}", .{ kname, k }) catch "partition: cannot open the file";
            break;
        };
        opened.append(a, ps) catch {
            failed = "partition: out of memory";
            _ = partsink.endPart(ps, false);
            break;
        };
        total += writeKey(repl, conn, ps, pi, table, main_cols, kname, k, a) catch |e| {
            failed = std.fmt.allocPrint(a, "partition: write to file {s} = {s} failed: {s}", .{ kname, k, errText(e) }) catch "partition: file write failed";
            break;
        };
    }
    if (failed) |msg| {
        for (opened.items) |ps| {
            _ = partsink.endPart(ps, false);
            partmanager.releaseTables(ps);
        }
        partsink.capParts(repl.open_parts, repl.parts, pi);
        return reject(out, msg);
    }
    var done: std.ArrayList(u8) = .empty;
    for (opened.items, keys) |ps, k| {
        if (failed != null) {
            _ = partsink.endPart(ps, false);
            continue;
        }
        if (!partsink.endPart(ps, true)) {
            failed = std.fmt.allocPrint(a, "partition: commit of file {s} = {s} failed; files already committed: [{s}]", .{ kname, k, done.items }) catch "partition: commit failed";
            continue;
        }
        if (done.items.len > 0) done.appendSlice(a, ", ") catch {};
        done.appendSlice(a, k) catch {};
    }
    partsink.capParts(repl.open_parts, repl.parts, pi);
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
    t_err = a.dupe(u8, msg) catch "error";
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
        const q = std.fmt.allocPrint(a, "CREATE SEQUENCE IF NOT EXISTS {s}", .{ddl[s..e]}) catch return setErr(a, "out of memory");
        try runPart(ps, q, a);
    }
}

fn mainDdl(conn: c.duckdb_connection, table: []const u8, a: std.mem.Allocator) ?[]const u8 {
    const q = std.fmt.allocPrint(a, "SELECT sql FROM duckdb_tables() WHERE database_name = current_database() AND schema_name = 'main' AND table_name = '{s}'", .{table}) catch return null;
    return scalarText(conn, q, a);
}

fn ensureTable(main_ddl: ?[]const u8, ps: *PartSink, table: []const u8, main_cols: []const MainCol, a: std.mem.Allocator) error{PartWrite}![]Col {
    var fc = partread.columns(ps.sink.db, null, table, a) orelse return setErr(a, "cannot read the columns of the partition file");
    var changed = false;
    if (fc.len == 0) {
        const ddl = main_ddl orelse return setErr(a, "cannot read the CREATE statement of the main table");
        try createSequences(ps, ddl, a);
        try runPart(ps, ddl, a);
        changed = true;
    } else {
        for (main_cols) |mc| {
            if (findCol(fc, mc.name) != null) continue;
            const q = std.fmt.allocPrint(a, "ALTER TABLE {s} ADD COLUMN {s} {s}", .{ qi(a, table), qi(a, mc.name), mc.type_name }) catch return setErr(a, "out of memory");
            try runPart(ps, q, a);
            changed = true;
        }
    }
    if (!changed) return fc;
    partmanager.releaseTables(ps);
    fc = partread.columns(ps.sink.db, null, table, a) orelse return setErr(a, "cannot read the columns of the partition file");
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

fn writeKey(repl: *partmanager.Ctx, conn: c.duckdb_connection, ps: *PartSink, pi: usize, table: []const u8, main_cols: []const MainCol, kname: []const u8, key: []const u8, a: std.mem.Allocator) error{PartWrite}!u64 {
    t_err = "";
    const fc = try ensureTable(mainDdl(conn, table, a), ps, table, main_cols, a);
    const writer = repl.parts[pi].writer;
    const q = fetchSql(fc, main_cols, kname, key, writer == .insert, a) catch return setErr(a, "out of memory");
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, q.ptr, &r) != c.DuckDBSuccess) return setErr(a, std.mem.span(c.duckdb_result_error(&r)));
    return switch (writer) {
        .appender => appendRows(ps, table, &r, a),
        .insert => insertRows(ps, table, fc, &r, a),
    };
}

fn appendRows(ps: *PartSink, table: []const u8, r: *c.duckdb_result, a: std.mem.Allocator) error{PartWrite}!u64 {
    const zt = std.fmt.allocPrintSentinel(a, "{s}", .{table}, 0) catch return setErr(a, "out of memory");
    var app: c.duckdb_appender = null;
    if (c.duckdb_appender_create(ps.sink.db, null, zt.ptr, &app) != c.DuckDBSuccess) {
        const msg = if (app != null) std.mem.span(c.duckdb_appender_error(app)) else "cannot open the appender";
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
    head.print(a, "INSERT INTO {s} (", .{qi(a, table)}) catch return setErr(a, "out of memory");
    for (fc, 0..) |col, i| {
        if (i > 0) head.appendSlice(a, ", ") catch return setErr(a, "out of memory");
        head.appendSlice(a, qi(a, col.name)) catch return setErr(a, "out of memory");
    }
    head.appendSlice(a, ") VALUES ") catch return setErr(a, "out of memory");
    const rows: usize = @intCast(c.duckdb_row_count(r));
    var stmt: std.ArrayList(u8) = .empty;
    var in_batch: usize = 0;
    var row: usize = 0;
    while (row < rows) : (row += 1) {
        if (in_batch == 0) {
            stmt.clearRetainingCapacity();
            stmt.appendSlice(a, head.items) catch return setErr(a, "out of memory");
        } else stmt.appendSlice(a, ", ") catch return setErr(a, "out of memory");
        stmt.append(a, '(') catch return setErr(a, "out of memory");
        for (fc, 0..) |col, ci| {
            if (ci > 0) stmt.appendSlice(a, ", ") catch return setErr(a, "out of memory");
            if (c.duckdb_value_is_null(r, ci, row)) {
                stmt.appendSlice(a, "NULL") catch return setErr(a, "out of memory");
                continue;
            }
            const v = c.duckdb_value_varchar(r, ci, row);
            if (v == null) return setErr(a, "cannot read the value");
            defer c.duckdb_free(v);
            stmt.append(a, '\'') catch return setErr(a, "out of memory");
            for (std.mem.span(v)) |ch| {
                if (ch == '\'') stmt.append(a, '\'') catch return setErr(a, "out of memory");
                stmt.append(a, ch) catch return setErr(a, "out of memory");
            }
            stmt.print(a, "'::{s}", .{col.type_name}) catch return setErr(a, "out of memory");
        }
        stmt.append(a, ')') catch return setErr(a, "out of memory");
        in_batch += 1;
        if (in_batch == insert_batch_rows or row + 1 == rows) {
            try runPart(ps, stmt.items, a);
            in_batch = 0;
        }
    }
    return rows;
}

const Stream = struct {
    out: Out,
    conn: c.duckdb_connection,
    repl: *partmanager.Ctx,
    pi: usize,
    table: []const u8,
    main_cols: []const MainCol,
    target: []const ?usize,
    ntarget: usize,
    key_idx: usize,
    source: []const u8,
    a: std.mem.Allocator,
};

fn csvSource(source: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = source };
    for ([_][]const u8{ "SELECT", "*", "FROM", "read_csv", "(" }) |w| {
        const t = lx.next() orelse return false;
        if (t.quoted or !std.ascii.eqlIgnoreCase(t.text, w)) return false;
    }
    return true;
}

fn prepareError(p: c.duckdb_prepared_statement, a: std.mem.Allocator) []const u8 {
    const e = c.duckdb_prepare_error(p);
    if (e == null) return "partition: DuckDB error";
    return a.dupe(u8, std.mem.span(e)) catch "partition: DuckDB error";
}

const bulk_total_threads: usize = 16;
const bulk_max_threads: usize = 8;
const bulk_workers: usize = 8;
const stage_key = "__duck_key";

fn sqlString(a: std.mem.Allocator, s: []const u8) ![]const u8 {
    const esc = try std.mem.replaceOwned(u8, a, s, "'", "''");
    return std.fmt.allocPrint(a, "'{s}'", .{esc});
}

fn stagePath(a: std.mem.Allocator, dir: []const u8) ![:0]const u8 {
    return std.fmt.allocPrintSentinel(a, "{s}/duck_stage_{d}.parquet", .{ dir, std.c.getpid() }, 0);
}

fn projSql(s: Stream, nsrc: usize) ![]const u8 {
    const a = s.a;
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(a, "SELECT ");
    for (s.main_cols, s.target, 0..) |mc, t, i| {
        if (i > 0) try q.appendSlice(a, ", ");
        if (t) |j|
            try q.print(a, "CAST(__s{d} AS {s}) AS {s}", .{ j, mc.type_name, qi(a, mc.name) })
        else if (mc.default) |d|
            try q.print(a, "CAST(({s}) AS {s}) AS {s}", .{ d, mc.type_name, qi(a, mc.name) })
        else
            try q.print(a, "NULL::{s} AS {s}", .{ mc.type_name, qi(a, mc.name) });
    }
    try q.print(a, " FROM ({s}) AS __duck_csv(", .{s.source});
    for (0..nsrc) |j| {
        if (j > 0) try q.appendSlice(a, ", ");
        try q.print(a, "__s{d}", .{j});
    }
    try q.appendSlice(a, ")");
    return q.items;
}

fn singleKey(s: Stream, nsrc: usize) ?[]const u8 {
    const a = s.a;
    const t = s.target[s.key_idx] orelse return null;
    const kt = s.main_cols[s.key_idx].type_name;
    var q: std.ArrayList(u8) = .empty;
    q.print(a, "SELECT DISTINCT CAST(CAST(__s{d} AS {s}) AS VARCHAR) FROM ({s}) AS __duck_csv(", .{ t, kt, s.source }) catch return null;
    for (0..nsrc) |j| {
        if (j > 0) q.appendSlice(a, ", ") catch return null;
        q.print(a, "__s{d}", .{j}) catch return null;
    }
    q.appendSlice(a, ") LIMIT 2") catch return null;
    const z = q.toOwnedSliceSentinel(a, 0) catch return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(s.conn, z.ptr, &r) != c.DuckDBSuccess) return null;
    if (c.duckdb_row_count(&r) != 1) return null;
    return valueText(&r, 0, 0, a);
}

fn stageSql(s: Stream, nsrc: usize, path: []const u8) ![]const u8 {
    const a = s.a;
    const qpath = try sqlString(a, path);
    const proj = try projSql(s, nsrc);
    return std.fmt.allocPrint(a, "COPY (SELECT *, CAST({s} AS VARCHAR) AS {s} FROM ({s}) ORDER BY {s}) TO {s} (FORMAT parquet)", .{ qi(a, s.main_cols[s.key_idx].name), qi(a, stage_key), proj, qi(a, stage_key), qpath });
}

fn stageKeys(conn: c.duckdb_connection, src: []const u8, a: std.mem.Allocator) ?[][]const u8 {
    const q = std.fmt.allocPrintSentinel(a, "SELECT DISTINCT {s} FROM {s} ORDER BY 1 LIMIT {d}", .{ qi(a, stage_key), src, max_keys + 1 }, 0) catch return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, q.ptr, &r) != c.DuckDBSuccess) return null;
    const n: usize = @intCast(c.duckdb_row_count(&r));
    const keys = a.alloc([]const u8, n) catch return null;
    for (keys, 0..) |*k, i| k.* = valueText(&r, 0, i, a) orelse return null;
    return keys;
}

const InsertJob = struct {
    key: []const u8,
    ps: *PartSink,
    sql: []const u8,
    err: ?[]const u8 = null,
};

const InsertWorker = struct {
    jobs: []InsertJob,
    start: usize,
    step: usize,
};

fn insertWorker(arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    const w: *InsertWorker = @ptrCast(@alignCast(arg.?));
    var i = w.start;
    while (i < w.jobs.len) : (i += w.step) {
        const j = &w.jobs[i];
        j.err = partread.execOn(j.ps.sink.db, j.sql, std.heap.c_allocator);
    }
    return null;
}

fn runInserts(jobs: []InsertJob) void {
    const n = @min(jobs.len, bulk_workers);
    if (n == 0) return;
    var tids: [bulk_workers]c.pthread_t = undefined;
    var ws: [bulk_workers]InsertWorker = undefined;
    var started: usize = 0;
    for (0..n) |w| {
        ws[w] = .{ .jobs = jobs, .start = w, .step = n };
        if (c.pthread_create(&tids[w], null, insertWorker, &ws[w]) != 0) break;
        started += 1;
    }
    for (started..n) |w| _ = insertWorker(&ws[w]);
    for (0..started) |w| _ = c.pthread_join(tids[w], null);
}

fn restoreLimits(ps: *PartSink) void {
    _ = partread.execOn(ps.sink.db, "SET threads = " ++ partsink.part_threads ++ "; SET memory_limit = '" ++ partsink.part_memory_limit ++ "'", std.heap.c_allocator);
}

fn streamCsv(s: Stream) bool {
    const a = s.a;
    const out = s.out;
    const kname = s.main_cols[s.key_idx].name;
    const ddl = mainDdl(s.conn, s.table, a);

    const zsrc = std.fmt.allocPrintSentinel(a, "{s}", .{s.source}, 0) catch return reject(out, "partition: out of memory");
    var sp: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&sp);
    if (c.duckdb_prepare(s.conn, zsrc.ptr, &sp) != c.DuckDBSuccess) return reject(out, prepareError(sp, a));
    const nsrc: usize = @intCast(c.duckdb_prepared_statement_column_count(sp));
    if (nsrc != s.ntarget) return rejectFmt(out, "INSERT has {d} value columns but {d} target columns", .{ nsrc, s.ntarget });

    const proj = projSql(s, nsrc) catch return reject(out, "partition: out of memory");
    var src: []const u8 = undefined;
    var keys: [][]const u8 = undefined;
    var path: [:0]const u8 = "";
    defer if (path.len > 0) {
        _ = std.c.unlink(path.ptr);
    };
    var single = false;
    if (singleKey(s, nsrc)) |one| {
        single = true;
        src = std.fmt.allocPrint(a, "({s}) AS __p", .{proj}) catch return reject(out, "partition: out of memory");
        keys = a.alloc([]const u8, 1) catch return reject(out, "partition: out of memory");
        keys[0] = one;
    } else {
        path = stagePath(a, s.repl.db_dir) catch return reject(out, "partition: out of memory");
        _ = std.c.unlink(path.ptr);
        const stage_q = stageSql(s, nsrc, path) catch return reject(out, "partition: out of memory");
        if (partread.execOn(s.conn, stage_q, a)) |e| return reject(out, e);
        src = std.fmt.allocPrint(a, "read_parquet({s})", .{sqlString(a, path) catch return reject(out, "partition: out of memory")}) catch return reject(out, "partition: out of memory");
        const nulls = scalarText(s.conn, std.fmt.allocPrint(a, "SELECT count(*) FROM {s} WHERE {s} IS NULL", .{ src, qi(a, stage_key) }) catch return reject(out, "partition: out of memory"), a) orelse return reject(out, "partition: cannot check the key column");
        if (!std.mem.eql(u8, nulls, "0")) return rejectFmt(out, "partition: rows have NULL {s}", .{kname});
        keys = stageKeys(s.conn, src, a) orelse return reject(out, "partition: cannot read the key list");
    }
    if (keys.len > max_keys) return rejectFmt(out, "at most {d} values of {s} per INSERT statement", .{ max_keys, kname });
    for (keys) |k| if (!partmanager.validKey(k)) return rejectFmt(out, "partition: value {s} = '{s}' is not valid", .{ kname, k });
    const total_text = scalarText(s.conn, std.fmt.allocPrint(a, "SELECT count(*) FROM {s}", .{src}) catch return reject(out, "partition: out of memory"), a) orelse "0";
    if (keys.len == 0) return out.frame('C', "INSERT 0 0");

    var cols: std.ArrayList(u8) = .empty;
    for (s.main_cols, 0..) |mc, i| {
        if (i > 0) cols.appendSlice(a, ", ") catch return reject(out, "partition: out of memory");
        cols.appendSlice(a, qi(a, mc.name)) catch return reject(out, "partition: out of memory");
    }

    const workers = @min(keys.len, bulk_workers);
    const bulk_threads: usize = @min(bulk_max_threads, @max(2, bulk_total_threads / workers));
    const bulk_memory: []const u8 = if (workers == 1) "2GB" else "1GB";
    var opened: std.ArrayList(*PartSink) = .empty;
    var jobs: std.ArrayList(InsertJob) = .empty;
    var failed: ?[]const u8 = null;
    for (keys) |k| {
        const ps = s.repl.openSql(s.pi, k) catch {
            failed = std.fmt.allocPrint(a, "partition: cannot open the file of {s} = {s}", .{ kname, k }) catch "partition: cannot open the file";
            break;
        };
        opened.append(a, ps) catch {
            _ = partsink.endPart(ps, false);
            failed = "partition: out of memory";
            break;
        };
        t_err = "";
        _ = ensureTable(ddl, ps, s.table, s.main_cols, a) catch |e| {
            failed = std.fmt.allocPrint(a, "partition: write to file {s} = {s} failed: {s}", .{ kname, k, errText(e) }) catch "partition: file write failed";
            break;
        };
        const where = if (single) "" else std.fmt.allocPrint(a, " WHERE {s} = {s}", .{ qi(a, stage_key), sqlString(a, k) catch "''" }) catch "";
        const ins = std.fmt.allocPrint(a, "SET threads = {d}; SET memory_limit = '{s}'; INSERT INTO {s} ({s}) SELECT {s} FROM {s}{s}", .{ bulk_threads, bulk_memory, qi(a, s.table), cols.items, cols.items, src, where }) catch {
            failed = "partition: out of memory";
            break;
        };
        jobs.append(a, .{ .key = k, .ps = ps, .sql = ins }) catch {
            failed = "partition: out of memory";
            break;
        };
    }

    if (failed == null) runInserts(jobs.items);
    if (failed == null) for (jobs.items) |j| {
        if (j.err) |e| {
            failed = std.fmt.allocPrint(a, "partition: write to file {s} = {s} failed: {s}", .{ kname, j.key, e }) catch "partition: file write failed";
            break;
        }
    };

    if (failed) |msg| {
        for (opened.items) |ps| {
            _ = partsink.endPart(ps, false);
            restoreLimits(ps);
            partmanager.releaseTables(ps);
        }
        partsink.capParts(s.repl.open_parts, s.repl.parts, s.pi);
        return reject(out, msg);
    }
    var done: std.ArrayList(u8) = .empty;
    for (opened.items, keys) |ps, k| {
        const committed = partsink.endPart(ps, true);
        restoreLimits(ps);
        if (!committed) {
            failed = std.fmt.allocPrint(a, "partition: commit of file {s} = {s} failed; files already committed: [{s}]", .{ kname, k, done.items }) catch "partition: commit failed";
            break;
        }
        if (done.items.len > 0) done.appendSlice(a, ", ") catch {};
        done.appendSlice(a, k) catch {};
    }
    partsink.capParts(s.repl.open_parts, s.repl.parts, s.pi);
    if (failed) |msg| return reject(out, msg);
    var tag_buf: [64]u8 = undefined;
    const tag = std.fmt.bufPrint(&tag_buf, "INSERT 0 {s}", .{total_text}) catch "INSERT";
    return out.frame('C', tag);
}

fn ddlTouches(repl: *partmanager.Ctx, sql: []const u8) bool {
    if (createTable(sql)) return false;
    for (repl.main.tables) |mt| {
        if (mt.part != null and repl.writable(mt) and sqllex.ddlTargets(sql, mt.name)) return true;
    }
    return false;
}

fn createTable(sql: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = sql };
    const t0 = lx.next() orelse return false;
    if (!sqllex.kw(t0, "CREATE")) return false;
    while (lx.next()) |t| {
        if (sqllex.kw(t, "TABLE")) return true;
        if (!(sqllex.kw(t, "OR") or sqllex.kw(t, "REPLACE") or sqllex.kw(t, "TEMP") or sqllex.kw(t, "TEMPORARY") or sqllex.kw(t, "UNLOGGED"))) return false;
    }
    return false;
}

pub const Pending = std.ArrayList([]u8);

pub fn afterDdl(pending: *Pending, in_txn: bool, conn: c.duckdb_connection, sql: []const u8) void {
    dblock.lock();
    defer dblock.unlock();
    const repl = partmanager.g_ctx orelse return;
    if (!ddlTouches(repl, sql)) return;
    if (in_txn) {
        const copy = gpa.dupe(u8, sql) catch return;
        pending.append(gpa, copy) catch gpa.free(copy);
        return;
    }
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
    const repl = partmanager.g_ctx orelse return;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for (repl.parts, 0..) |pc, pi| {
        var hit = false;
        for (repl.main.tables) |mt| {
            if (mt.part == pi and repl.writable(mt) and sqllex.ddlTargets(sql, mt.name)) hit = true;
        }
        if (!hit) continue;
        const files = partsink.listPartFiles(conn, pc, repl.db_dir, repl.main_path, a) catch |e| {
            if (e != error.ReplFailed) return;
            std.debug.print("partition: cannot list the file {s} to apply DDL\n", .{pc.name});
            continue;
        };
        for (files) |f| {
            const ps = repl.openSql(pi, f.key) catch {
                std.debug.print("partition: cannot open {s} to apply DDL\n", .{f.path});
                continue;
            };
            partsink.applyDdlPart(ps, repl.main.tables, sql) catch {
                std.debug.print("partition: applying DDL to {s} failed: {s}\n", .{ f.path, sql });
                _ = partsink.endPart(ps, false);
                continue;
            };
            if (!partsink.endPart(ps, true)) std.debug.print("partition: committing DDL to {s} failed\n", .{f.path});
            partmanager.releaseTables(ps);
        }
        partsink.capParts(repl.open_parts, repl.parts, pi);
    }
}
