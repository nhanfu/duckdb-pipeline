const std = @import("std");
const c = @import("c");
const pgo = @import("pgoutput.zig");
const dblock = @import("dblock.zig");
const sqlendpoint = @import("sqlendpoint.zig");
const build_options = @import("build_options");

const gpa = std.heap.c_allocator;
const vec_rows: usize = 2048;
const batch_flush_rows: usize = 10000;
const max_group_age_ms: i64 = 1000;
const pg_epoch_us: i64 = 946684800 * 1_000_000;
const copy_magic = "PGCOPY\n\xff\r\n\x00";
const retry_seconds: u32 = 5;
pub const part_memory_limit = "256MB";
pub const part_threads = "1";

const Fail = error{ReplFailed};

const Kind = enum { i16v, i32v, i64v, f32v, f64v, boolv, bit1, tstz, ts, text, bytea, uuid, json, numeric };

fn kindOf(oid: u32, typmod: i32) ?Kind {
    return switch (oid) {
        21 => .i16v,
        23 => .i32v,
        20 => .i64v,
        700 => .f32v,
        701 => .f64v,
        16 => .boolv,
        1560 => if (typmod == 1) .bit1 else null,
        1184 => .tstz,
        1114 => .ts,
        25, 1043 => .text,
        17 => .bytea,
        2950 => .uuid,
        3802 => .json,
        1700 => .numeric,
        else => null,
    };
}

fn sqlType(k: Kind) []const u8 {
    return switch (k) {
        .i16v => "SMALLINT",
        .i32v => "INTEGER",
        .i64v => "BIGINT",
        .f32v, .f64v => "DOUBLE",
        .boolv, .bit1 => "BOOLEAN",
        .tstz => "TIMESTAMPTZ",
        .ts => "TIMESTAMP",
        .text, .uuid, .json, .numeric => "VARCHAR",
        .bytea => "BLOB",
    };
}

fn duckId(k: Kind) c.duckdb_type {
    return switch (k) {
        .i16v => c.DUCKDB_TYPE_SMALLINT,
        .i32v => c.DUCKDB_TYPE_INTEGER,
        .i64v => c.DUCKDB_TYPE_BIGINT,
        .f32v, .f64v => c.DUCKDB_TYPE_DOUBLE,
        .boolv, .bit1 => c.DUCKDB_TYPE_BOOLEAN,
        .tstz => c.DUCKDB_TYPE_TIMESTAMP_TZ,
        .ts => c.DUCKDB_TYPE_TIMESTAMP,
        .text, .uuid, .json, .numeric => c.DUCKDB_TYPE_VARCHAR,
        .bytea => c.DUCKDB_TYPE_BLOB,
    };
}

// Chuỗi hiển thị của uuid dạng 8-4-4-4-12 chữ số hex.
fn uuidText(b: []const u8, out: *[36]u8) void {
    const hex = "0123456789abcdef";
    var o: usize = 0;
    for (b[0..16], 0..) |byte, i| {
        if (i == 4 or i == 6 or i == 8 or i == 10) {
            out[o] = '-';
            o += 1;
        }
        out[o] = hex[byte >> 4];
        out[o + 1] = hex[byte & 0x0f];
        o += 2;
    }
}

// Giải mã numeric binary (base 10000) thành chuỗi thập phân đúng dscale. Trả về số byte đã ghi.
fn numericText(b: []const u8, out: []u8) !usize {
    const ndigits: i32 = std.mem.readInt(i16, b[0..2], .big);
    const weight: i32 = std.mem.readInt(i16, b[2..4], .big);
    const sign = std.mem.readInt(u16, b[4..6], .big);
    const dscale: i32 = std.mem.readInt(i16, b[6..8], .big);
    if (sign == 0xC000) return copyLit(out, "NaN");
    const digit = struct {
        fn at(bb: []const u8, n: i32, j: i32) i32 {
            if (j < 0 or j >= n) return 0;
            const p: usize = 8 + 2 * @as(usize, @intCast(j));
            return std.mem.readInt(i16, bb[p..][0..2], .big);
        }
    }.at;
    var o: usize = 0;
    if (sign == 0x4000 and ndigits > 0) {
        if (o >= out.len) return error.Overflow;
        out[o] = '-';
        o += 1;
    }
    // Phần nguyên
    if (weight < 0) {
        if (o >= out.len) return error.Overflow;
        out[o] = '0';
        o += 1;
    } else {
        var g: i32 = 0;
        while (g <= weight) : (g += 1) {
            const v = digit(b, ndigits, g);
            var s: [4]u8 = undefined;
            group4(v, &s);
            // Nhóm đầu bỏ số 0 ở đầu, các nhóm sau giữ đủ 4 chữ số.
            const txt: []const u8 = if (g == 0) trimLeadingZeros(&s) else &s;
            if (o + txt.len > out.len) return error.Overflow;
            @memcpy(out[o..][0..txt.len], txt);
            o += txt.len;
        }
    }
    // Phần thập phân: dscale chữ số, bắt đầu từ nhóm weight+1
    if (dscale > 0) {
        if (o + 1 + @as(usize, @intCast(dscale)) > out.len) return error.Overflow;
        out[o] = '.';
        o += 1;
        var written: i32 = 0;
        var j: i32 = weight + 1;
        while (written < dscale) : (j += 1) {
            const v = if (j < 0) 0 else digit(b, ndigits, j);
            var s: [4]u8 = undefined;
            group4(v, &s);
            var k: usize = 0;
            while (k < 4 and written < dscale) : (k += 1) {
                out[o] = s[k];
                o += 1;
                written += 1;
            }
        }
    }
    return o;
}

// Ghi đúng 4 chữ số thập phân (có số 0 đệm) của v, v nằm trong 0..9999.
fn group4(v: i32, s: *[4]u8) void {
    var x: u32 = @intCast(v);
    var i: usize = 4;
    while (i > 0) {
        i -= 1;
        s[i] = @intCast('0' + x % 10);
        x /= 10;
    }
}

fn trimLeadingZeros(s: []const u8) []const u8 {
    var i: usize = 0;
    while (i + 1 < s.len and s[i] == '0') i += 1;
    return s[i..];
}

fn copyLit(out: []u8, s: []const u8) !usize {
    if (s.len > out.len) return error.Overflow;
    @memcpy(out[0..s.len], s);
    return s.len;
}

const Writer = enum { appender, sql, bag };

const Table = struct {
    name: []const u8,
    writer: Writer,
    part: ?usize = null,
    read_part: ?usize = null,
    cols: []pgo.Column = &.{},
    cat: []pgo.Column = &.{},
    ready: bool = false,
    oid: u32 = 0,
    col_names: []const []const u8 = &.{},
    kinds: []Kind = &.{},
    key: []usize = &.{},
    types: []c.duckdb_logical_type = &.{},
    chunk: c.duckdb_data_chunk = null,
    vecs: []c.duckdb_vector = &.{},
    rows: usize = 0,
    pend_ins: std.ArrayList([]pgo.Value) = .empty,
    pend_del: std.ArrayList([]pgo.Value) = .empty,
    ins_keys: std.StringHashMapUnmanaged(void) = .empty,
    del_table: [:0]const u8 = "",
    del_sql: []const u8 = "",
    del_clear: []const u8 = "",
    del_chunk: c.duckdb_data_chunk = null,
    del_vecs: []c.duckdb_vector = &.{},
    del_types: []c.duckdb_logical_type = &.{},
};

fn nowMs() i64 {
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_MONOTONIC, &ts);
    return @as(i64, ts.tv_sec) * 1000 + @divTrunc(ts.tv_nsec, 1_000_000);
}

fn zstr(s: []const u8) [:0]u8 {
    return std.fmt.allocPrintSentinel(gpa, "{s}", .{s}, 0) catch @panic("hết bộ nhớ");
}

fn cell(res: *c.PGresult, r: c_int, col: c_int) []const u8 {
    const p: [*]const u8 = @ptrCast(c.PQgetvalue(res, r, col));
    const n: usize = @intCast(c.PQgetlength(res, r, col));
    return p[0..n];
}

fn fail(msg: []const u8) Fail {
    std.debug.print("lỗi: {s}\n", .{msg});
    return error.ReplFailed;
}

fn pqCheck(res: *c.PGresult, want: c.ExecStatusType) Fail!void {
    if (c.PQresultStatus(res) != want) return fail(std.mem.span(c.PQresultErrorMessage(res)));
}

fn pqRun(conn: *c.PGconn, sql: []const u8, want: c.ExecStatusType) !void {
    const res = c.PQexec(conn, zstr(sql).ptr) orelse return fail("PQexec trả null");
    defer c.PQclear(res);
    try pqCheck(res, want);
}

const Sink = struct {
    db: c.duckdb_connection,
    tables: []Table,
    app: c.duckdb_appender = null,
    app_table: ?usize = null,
};

pub const PartWriter = enum { appender, insert };

pub const PartCfg = struct { name: []const u8, key: []const u8, file: []const u8, max_open: usize, writer: PartWriter = .appender };

pub const PartSink = struct {
    id: []const u8,
    cfg: usize,
    path: []const u8,
    database: c.duckdb_database = undefined,
    sink: Sink,
    lsn: u64 = 0,
    in_group: bool = false,
    last_used: u64 = 0,
};

pub fn validKey(v: []const u8) bool {
    if (v.len == 0 or v.len > 64) return false;
    for (v) |ch| if (!(std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '-')) return false;
    return true;
}

fn keyIndex(cols: []const pgo.Column, name: []const u8) ?usize {
    for (cols, 0..) |col, i| if (std.mem.eql(u8, col.name, name)) return i;
    return null;
}

fn partIndex(parts: []const PartCfg, name: []const u8) ?usize {
    for (parts, 0..) |p, i| if (std.mem.eql(u8, p.name, name)) return i;
    return null;
}

fn dupCols(cols: []const pgo.Column) ![]pgo.Column {
    const out = try gpa.alloc(pgo.Column, cols.len);
    for (cols, out) |col, *o| {
        o.* = col;
        o.name = try gpa.dupe(u8, col.name);
        o.seq = if (col.seq) |q| try gpa.dupe(u8, q) else null;
    }
    return out;
}

fn makeDirs(dir: []const u8) !void {
    var i: usize = 1;
    while (i <= dir.len) : (i += 1) {
        if (i < dir.len and dir[i] != '/') continue;
        const part = dir[0..i];
        if (part.len == 0) continue;
        if (std.c.mkdir(zstr(part).ptr, 0o755) != 0 and std.c._errno().* != @intFromEnum(std.c.E.EXIST)) return fail("không tạo được thư mục partition");
    }
}

pub fn openDuck(path: []const u8, memory: [:0]const u8, threads: [:0]const u8, read_only: bool, out: *c.duckdb_database) bool {
    var cfg: c.duckdb_config = null;
    if (c.duckdb_create_config(&cfg) != c.DuckDBSuccess) return false;
    defer c.duckdb_destroy_config(&cfg);
    _ = c.duckdb_set_config(cfg, "memory_limit", memory.ptr);
    _ = c.duckdb_set_config(cfg, "threads", threads.ptr);
    if (read_only) _ = c.duckdb_set_config(cfg, "access_mode", "READ_ONLY");
    var err: [*c]u8 = null;
    const zpath = zstr(path);
    defer gpa.free(zpath);
    const ok = c.duckdb_open_ext(zpath.ptr, out, cfg, &err) == c.DuckDBSuccess;
    if (err != null) {
        if (!ok) std.debug.print("lỗi mở {s}: {s}\n", .{ path, std.mem.span(err) });
        c.duckdb_free(err);
    }
    return ok;
}

pub fn fileExists(path: []const u8) bool {
    const z = zstr(path);
    defer gpa.free(z);
    return std.c.access(z.ptr, 0) == 0;
}

fn unlinkPart(path: []const u8) void {
    const z = zstr(path);
    defer gpa.free(z);
    _ = std.c.unlink(z.ptr);
    const w = std.fmt.allocPrintSentinel(gpa, "{s}.wal", .{path}, 0) catch return;
    defer gpa.free(w);
    _ = std.c.unlink(w.ptr);
}

const Marker = union(enum) { empty, foreign, marked: []u8 };

fn markerOf(conn: c.duckdb_connection, name: []const u8) !Marker {
    var res: c.duckdb_result = undefined;
    if (c.duckdb_query(conn, "SELECT count(*) FROM information_schema.tables WHERE table_name = '_meta'", &res) != c.DuckDBSuccess) {
        c.duckdb_destroy_result(&res);
        return .foreign;
    }
    const has_meta = c.duckdb_value_int64(&res, 0, 0) > 0;
    c.duckdb_destroy_result(&res);
    if (!has_meta) return .empty;
    const q = try std.fmt.allocPrintSentinel(gpa, "SELECT key FROM _partition WHERE name = '{s}'", .{name}, 0);
    defer gpa.free(q);
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(conn, q.ptr, &res) != c.DuckDBSuccess) return .foreign;
    if (c.duckdb_row_count(&res) == 0) return .foreign;
    const v = c.duckdb_value_varchar(&res, 0, 0);
    if (v == null) return .foreign;
    defer c.duckdb_free(v);
    return .{ .marked = try gpa.dupe(u8, std.mem.span(v)) };
}

pub fn keyFromPath(template: []const u8, rel: []const u8) ?[]const u8 {
    const at = std.mem.indexOf(u8, template, "{key}") orelse return null;
    if (!std.mem.startsWith(u8, rel, template[0..at])) return null;
    var len: usize = 1;
    while (len <= 64 and at + len <= rel.len) : (len += 1) {
        const k = rel[at .. at + len];
        if (!validKey(k)) break;
        const full = std.mem.replaceOwned(u8, gpa, template, "{key}", k) catch return null;
        defer gpa.free(full);
        if (std.mem.eql(u8, full, rel)) return k;
    }
    return null;
}

fn releaseTable(t: *Table) void {
    if (t.chunk != null) c.duckdb_destroy_data_chunk(&t.chunk);
    if (t.del_chunk != null) c.duckdb_destroy_data_chunk(&t.del_chunk);
    for (t.types) |*ty| c.duckdb_destroy_logical_type(ty);
    for (t.del_types) |*ty| c.duckdb_destroy_logical_type(ty);
    gpa.free(t.types);
    gpa.free(t.del_types);
    gpa.free(t.vecs);
    gpa.free(t.del_vecs);
    gpa.free(t.kinds);
    for (t.col_names) |n| gpa.free(n);
    gpa.free(t.col_names);
    gpa.free(t.key);
    for (t.pend_ins.items) |row| Repl.freeRow(row);
    for (t.pend_del.items) |row| Repl.freeRow(row);
    t.pend_ins.deinit(gpa);
    t.pend_del.deinit(gpa);
    var it = t.ins_keys.keyIterator();
    while (it.next()) |k| gpa.free(@constCast(k.*));
    t.ins_keys.deinit(gpa);
    if (t.del_table.len > 0) gpa.free(t.del_table);
    gpa.free(t.del_sql);
    gpa.free(t.del_clear);
    t.* = .{ .name = t.name, .writer = t.writer, .part = t.part, .read_part = t.read_part };
}

pub fn execDb(conn: c.duckdb_connection, sql: []const u8) !void {
    const z = zstr(sql);
    defer gpa.free(z);
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) {
        std.debug.print("lỗi SQL [{s}]: {s}\n", .{ sql, std.mem.span(c.duckdb_result_error(&r)) });
        return error.ReplFailed;
    }
}

fn readMetaOn(conn: c.duckdb_connection) !u64 {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, "SELECT lsn FROM _meta", &r) != c.DuckDBSuccess) return fail("không đọc được _meta");
    return @intCast(c.duckdb_value_int64(&r, 0, 0));
}

fn hasTableOn(conn: c.duckdb_connection, name: []const u8) !bool {
    const q = try std.fmt.allocPrintSentinel(gpa, "SELECT count(*) FROM information_schema.tables WHERE table_name = '{s}'", .{name}, 0);
    defer gpa.free(q);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(conn, q.ptr, &res) != c.DuckDBSuccess) return fail("không kiểm tra được bảng partition");
    return c.duckdb_value_int64(&res, 0, 0) > 0;
}

pub fn releaseTables(ps: *PartSink) void {
    for (ps.sink.tables) |*t| releaseTable(t);
}

fn closePartDb(ps: *PartSink) void {
    for (ps.sink.tables) |*t| releaseTable(t);
    if (ps.sink.app_table != null) _ = c.duckdb_appender_destroy(&ps.sink.app);
    ps.sink.app_table = null;
    c.duckdb_disconnect(&ps.sink.db);
    c.duckdb_close(&ps.database);
}

fn closePartHandles(ps: *PartSink) void {
    closePartDb(ps);
    gpa.free(ps.sink.tables);
    gpa.free(ps.id);
    gpa.free(ps.path);
    gpa.destroy(ps);
}

pub var g_repl: ?*Repl = null;

pub const Repl = struct {
    pg: *c.PGconn = undefined,
    sqlc: *c.PGconn = undefined,
    has_conns: bool = false,
    main: Sink,
    sink: *Sink,
    parts: []PartCfg = &.{},
    open_parts: std.StringHashMapUnmanaged(*PartSink) = .empty,
    ddl_enabled: bool = false,
    sql_part_writes: bool = false,
    db_dir: []const u8 = ".",
    main_path: []const u8 = "",
    txn_lsn: u64 = 0,
    tick: u64 = 0,
    snapshotting: bool = false,
    group_max: u64,
    endpos: u64,
    group_open: bool = false,
    group_opened_ms: i64 = 0,
    group_rows: u64 = 0,
    in_txn: bool = false,
    last_end: u64 = 0,
    durable: u64 = 0,
    total_rows: u64 = 0,
    done: bool = false,
    arena: std.heap.ArenaAllocator,

    fn exec(self: *Repl, sql: []const u8) !void {
        const z = zstr(sql);
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(self.sink.db, z.ptr, &r) != c.DuckDBSuccess) {
            std.debug.print("lỗi SQL [{s}]: {s}\n", .{ sql, std.mem.span(c.duckdb_result_error(&r)) });
            return error.ReplFailed;
        }
    }

    fn rememberCols(self: *Repl, ti: usize, cols: []const pgo.Column) !void {
        if (self.main.tables[ti].part == null) return;
        self.main.tables[ti].cols = try dupCols(cols);
        self.main.tables[ti].cat = try loadColumns(self.sqlc, self.main.tables[ti].name);
    }

    fn execOn(self: *Repl, s: *Sink, sql: []const u8) !void {
        const saved = self.sink;
        self.sink = s;
        defer self.sink = saved;
        try self.exec(sql);
    }

    fn partFor(self: *Repl, ti: usize, vals: []const pgo.Value) !?*PartSink {
        const pi = self.main.tables[ti].part.?;
        const idx = keyIndex(self.main.tables[ti].cols, self.parts[pi].key) orelse return fail("bảng partition thiếu cột khóa");
        const b = switch (vals[idx]) {
            .binary => |x| x,
            .null => return fail("khóa partition là NULL"),
        };
        var kb: [32]u8 = undefined;
        const v: []const u8 = switch (self.main.tables[ti].kinds[idx]) {
            .i16v => try std.fmt.bufPrint(&kb, "{d}", .{std.mem.readInt(i16, b[0..2], .big)}),
            .i32v => try std.fmt.bufPrint(&kb, "{d}", .{std.mem.readInt(i32, b[0..4], .big)}),
            .i64v => try std.fmt.bufPrint(&kb, "{d}", .{std.mem.readInt(i64, b[0..8], .big)}),
            .text => b,
            else => return fail("kiểu cột khóa partition chưa hỗ trợ"),
        };
        if (!validKey(v)) return fail("giá trị khóa partition không hợp lệ");
        var buf: [96]u8 = undefined;
        const id = try std.fmt.bufPrint(&buf, "{d}:{s}", .{ pi, v });
        self.tick += 1;
        const ps = self.open_parts.get(id) orelse try self.openPart(pi, v, id);
        ps.last_used = self.tick;
        if (!self.snapshotting and self.txn_lsn <= ps.lsn) return null;
        return ps;
    }

    fn ensureBegin(self: *Repl, ps: *PartSink) !void {
        if (ps.in_group) return;
        try self.execOn(&ps.sink, "BEGIN");
        ps.in_group = true;
    }

    fn insertPart(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        const ps = (try self.partFor(ti, vals)) orelse return;
        try self.ensureBegin(ps);
        const saved = self.sink;
        self.sink = &ps.sink;
        defer self.sink = saved;
        if (!ps.sink.tables[ti].ready) try self.setupTableCat(ti, self.main.tables[ti].cols, self.main.tables[ti].cat);
        try self.appendRow(ti, vals);
    }

    fn routeRow(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        if (self.main.tables[ti].part != null) return self.insertPart(ti, vals);
        try self.appendRow(ti, vals);
    }

    pub fn partPath(self: *Repl, pi: usize, key: []const u8) ![]u8 {
        const rel = try std.mem.replaceOwned(u8, gpa, self.parts[pi].file, "{key}", key);
        defer gpa.free(rel);
        return std.fs.path.join(gpa, &.{ self.db_dir, rel });
    }

    pub fn openSink(self: *Repl, pi: usize, key: []const u8) ?*PartSink {
        var buf: [96]u8 = undefined;
        const id = std.fmt.bufPrint(&buf, "{d}:{s}", .{ pi, key }) catch return null;
        return self.open_parts.get(id);
    }

    pub fn releaseSink(self: *Repl, ps: *PartSink) bool {
        if (ps.in_group) return false;
        _ = self.open_parts.remove(ps.id);
        closePartHandles(ps);
        return true;
    }

    fn openPartDb(self: *Repl, ps: *PartSink) !void {
        _ = self;
        ps.database = null;
        ps.sink.db = null;
        if (!openDuck(ps.path, part_memory_limit, part_threads, false, &ps.database)) return fail("không mở được file partition");
        if (c.duckdb_connect(ps.database, &ps.sink.db) != c.DuckDBSuccess) {
            c.duckdb_close(&ps.database);
            return fail("không kết nối được file partition");
        }
    }

    fn openPart(self: *Repl, pi: usize, key: []const u8, id: []const u8) !*PartSink {
        const path = try self.partPath(pi, key);
        if (std.mem.eql(u8, path, self.main_path)) return fail("file partition trùng file DuckDB chính");
        if (std.fs.path.dirname(path)) |d| try makeDirs(d);
        const existed = fileExists(path);
        const ps = try gpa.create(PartSink);
        ps.* = .{ .id = try gpa.dupe(u8, id), .cfg = pi, .path = path, .sink = .{ .db = undefined, .tables = &.{} } };
        try self.openPartDb(ps);
        ps.sink.tables = try gpa.alloc(Table, self.main.tables.len);
        for (self.main.tables, ps.sink.tables) |mt, *t| t.* = .{ .name = mt.name, .writer = mt.writer };
        errdefer closePartHandles(ps);
        if (existed) {
            const mk = try markerOf(ps.sink.db, self.parts[pi].name);
            switch (mk) {
                .empty => {},
                .foreign => {
                    std.debug.print("file {s} không có dấu partition {s}\n", .{ path, self.parts[pi].name });
                    return error.ReplFailed;
                },
                .marked => |k| {
                    defer gpa.free(k);
                    if (!std.mem.eql(u8, k, key)) {
                        std.debug.print("file {s} mang khóa {s}, cần {s}\n", .{ path, k, key });
                        return error.ReplFailed;
                    }
                },
            }
            if (self.snapshotting) {
                closePartDb(ps);
                unlinkPart(path);
                try self.openPartDb(ps);
            }
        }
        const db = ps.sink.db;
        try execDb(db, "CREATE TABLE IF NOT EXISTS _meta(lsn BIGINT)");
        try execDb(db, "INSERT INTO _meta SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM _meta)");
        try execDb(db, "CREATE TABLE IF NOT EXISTS _partition(name VARCHAR, key VARCHAR)");
        const mark = try std.fmt.allocPrint(gpa, "INSERT INTO _partition SELECT '{s}', '{s}' WHERE NOT EXISTS (SELECT 1 FROM _partition)", .{ self.parts[pi].name, key });
        defer gpa.free(mark);
        try execDb(db, mark);
        ps.lsn = try readMetaOn(db);
        try execDb(db, "BEGIN");
        ps.in_group = true;
        if (self.ddl_enabled) try self.replayDdl(ps);
        try self.open_parts.put(gpa, ps.id, ps);
        return ps;
    }

    fn replayDdl(self: *Repl, ps: *PartSink) !void {
        var buf: [96]u8 = undefined;
        const q = try std.fmt.bufPrint(&buf, "SELECT stmt FROM _ddl WHERE lsn > {d} ORDER BY seq", .{ps.lsn});
        var res: c.duckdb_result = undefined;
        if (c.duckdb_query(self.main.db, zstr(q).ptr, &res) != c.DuckDBSuccess) return fail("không đọc được _ddl");
        defer c.duckdb_destroy_result(&res);
        const n = c.duckdb_row_count(&res);
        var i: u64 = 0;
        while (i < n) : (i += 1) {
            const sv = c.duckdb_value_varchar(&res, 0, i);
            defer c.duckdb_free(sv);
            try self.applyDdlPart(ps, std.mem.span(sv));
        }
    }

    pub fn applyDdlPart(self: *Repl, ps: *PartSink, sql: []const u8) !void {
        var hit = false;
        for (self.main.tables) |mt| {
            if (mt.part == null) continue;
            if (!ddlTargets(sql, mt.name)) continue;
            if (try hasTableOn(ps.sink.db, mt.name)) hit = true;
        }
        if (hit) try execDb(ps.sink.db, sql);
        releaseTables(ps);
    }

    pub fn sqlOpenPart(self: *Repl, pi: usize, key: []const u8) !*PartSink {
        if (!validKey(key)) return fail("giá trị khóa partition không hợp lệ");
        var buf: [96]u8 = undefined;
        const id = try std.fmt.bufPrint(&buf, "{d}:{s}", .{ pi, key });
        self.tick += 1;
        const ps = self.open_parts.get(id) orelse try self.openPart(pi, key, id);
        ps.last_used = self.tick;
        if (!ps.in_group) {
            try execDb(ps.sink.db, "BEGIN");
            ps.in_group = true;
        }
        return ps;
    }

    pub fn sqlEndPart(self: *Repl, ps: *PartSink, commit: bool) bool {
        _ = self;
        if (!ps.in_group) return true;
        ps.in_group = false;
        execDb(ps.sink.db, if (commit) "COMMIT" else "ROLLBACK") catch {
            if (commit) execDb(ps.sink.db, "ROLLBACK") catch {};
            return false;
        };
        return true;
    }

    pub fn capParts(self: *Repl, pi: usize) void {
        while (true) {
            var count: usize = 0;
            var lru: ?*PartSink = null;
            var it = self.open_parts.valueIterator();
            while (it.next()) |pp| {
                if (pp.*.cfg != pi) continue;
                count += 1;
                if (pp.*.in_group) continue;
                if (lru == null or pp.*.last_used < lru.?.last_used) lru = pp.*;
            }
            if (count <= self.parts[pi].max_open) return;
            const ps = lru orelse return;
            _ = self.open_parts.remove(ps.id);
            closePartHandles(ps);
        }
    }

    fn recordDdl(self: *Repl, sql: []const u8) !void {
        const esc = try std.mem.replaceOwned(u8, gpa, sql, "'", "''");
        const q = try std.fmt.allocPrint(gpa, "INSERT INTO _ddl SELECT COALESCE(MAX(seq), 0) + 1, {d}, '{s}' FROM _ddl", .{ self.txn_lsn, esc });
        try self.exec(q);
    }

    fn flushPart(self: *Repl, ps: *PartSink) !void {
        const saved = self.sink;
        self.sink = &ps.sink;
        defer self.sink = saved;
        for (ps.sink.tables, 0..) |_, ti| try self.flushAll(ti);
        try self.leaveAppender();
    }

    fn commitPart(self: *Repl, ps: *PartSink, lsn: u64) !void {
        try self.flushPart(ps);
        const saved = self.sink;
        self.sink = &ps.sink;
        defer self.sink = saved;
        var b: [96]u8 = undefined;
        const meta = try std.fmt.bufPrint(&b, "UPDATE _meta SET lsn = {d}", .{lsn});
        try self.exec(meta);
        try self.exec("COMMIT");
        ps.lsn = lsn;
        ps.in_group = false;
    }

    fn commitParts(self: *Repl, lsn: u64) !usize {
        var n: usize = 0;
        var it = self.open_parts.valueIterator();
        while (it.next()) |pp| if (pp.*.in_group) {
            try self.commitPart(pp.*, lsn);
            n += 1;
        };
        return n;
    }

    fn evictPart(self: *Repl, ps: *PartSink, end: u64) !void {
        if (ps.in_group) try self.commitPart(ps, end);
        _ = self.open_parts.remove(ps.id);
        closePartHandles(ps);
    }

    fn enforceCap(self: *Repl, end: u64) !void {
        const locked = !self.group_open;
        if (locked) dblock.lock();
        defer if (locked) dblock.unlock();
        for (self.parts, 0..) |pc, pi| {
            while (true) {
                var count: usize = 0;
                var lru: ?*PartSink = null;
                var it = self.open_parts.valueIterator();
                while (it.next()) |pp| {
                    if (pp.*.cfg != pi) continue;
                    count += 1;
                    if (lru == null or pp.*.last_used < lru.?.last_used) lru = pp.*;
                }
                if (count <= pc.max_open or lru == null) break;
                try self.evictPart(lru.?, end);
            }
        }
    }

    fn abortParts(self: *Repl) void {
        const locked = !self.group_open;
        if (locked) dblock.lock();
        defer if (locked) dblock.unlock();
        var it = self.open_parts.valueIterator();
        while (it.next()) |pp| closePartHandles(pp.*);
        self.open_parts.clearRetainingCapacity();
    }

    fn tableIndex(self: *Repl, name: []const u8) ?usize {
        for (self.sink.tables, 0..) |t, i| if (std.mem.eql(u8, t.name, name)) return i;
        return null;
    }

    fn byOid(self: *Repl, oid: u32) !usize {
        for (self.sink.tables, 0..) |t, i| if (t.ready and t.oid == oid) return i;
        return fail("thông điệp của bảng chưa được cấu hình hoặc chưa có relation");
    }

    fn setupTable(self: *Repl, ti: usize, cols: []const pgo.Column) !void {
        const t = &self.sink.tables[ti];
        if (t.ready) return;
        const cat = try loadColumns(self.sqlc, t.name);
        return self.setupTableCat(ti, cols, cat);
    }

    fn setupTableCat(self: *Repl, ti: usize, cols: []const pgo.Column, cat: []const pgo.Column) !void {
        const t = &self.sink.tables[ti];
        if (t.ready) return;
        const locked = !self.group_open;
        if (locked) dblock.lock();
        defer if (locked) dblock.unlock();
        const kinds = try gpa.alloc(Kind, cols.len);
        const names = try gpa.alloc([]const u8, cols.len);
        var ddl: std.ArrayList(u8) = .empty;
        try ddl.print(gpa, "CREATE TABLE IF NOT EXISTS \"{s}\"(", .{t.name});
        var key: std.ArrayList(usize) = .empty;
        for (cols, 0..) |col, i| {
            kinds[i] = kindOf(col.type_oid, col.typmod) orelse {
                std.debug.print("kiểu oid {d} của cột {s} chưa hỗ trợ\n", .{ col.type_oid, col.name });
                return error.ReplFailed;
            };
            names[i] = try gpa.dupe(u8, col.name);
            if (col.is_key) try key.append(gpa, i);
            if (i > 0) try ddl.appendSlice(gpa, ", ");
            try ddl.print(gpa, "\"{s}\" {s}", .{ col.name, sqlType(kinds[i]) });
            if (seqOf(cat, col.name)) |seq| {
                try self.exec(try std.fmt.allocPrint(gpa, "CREATE SEQUENCE IF NOT EXISTS \"{s}\"", .{seq}));
                try ddl.print(gpa, " DEFAULT nextval('{s}')", .{seq});
            }
        }
        if (t.writer == .bag) {
            for (cols, 0..) |_, i| try key.append(gpa, i);
        }
        if (t.writer == .sql) {
            if (key.items.len == 0) {
                std.debug.print("bảng {s} ghi bằng sql cần khóa chính\n", .{t.name});
                return error.ReplFailed;
            }
            try ddl.appendSlice(gpa, ", PRIMARY KEY(");
            for (key.items, 0..) |ki, n| {
                if (n > 0) try ddl.appendSlice(gpa, ", ");
                try ddl.print(gpa, "\"{s}\"", .{cols[ki].name});
            }
            try ddl.appendSlice(gpa, ")");
        }
        try ddl.appendSlice(gpa, ")");
        try self.exec(ddl.items);
        const deletable = t.writer == .sql or t.writer == .bag or (t.writer == .appender and key.items.len > 0);
        if (deletable) try self.setupDeleteTable(t, cols, kinds, key.items);

        const types = try gpa.alloc(c.duckdb_logical_type, cols.len);
        for (kinds, types) |k, *ty| ty.* = c.duckdb_create_logical_type(duckId(k));
        const chunk = c.duckdb_create_data_chunk(types.ptr, @intCast(cols.len));
        const vecs = try gpa.alloc(c.duckdb_vector, cols.len);
        for (vecs, 0..) |*v, i| v.* = c.duckdb_data_chunk_get_vector(chunk, @intCast(i));
        for (vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
        t.kinds = kinds;
        t.col_names = names;
        t.key = key.items;
        t.types = types;
        t.chunk = chunk;
        t.vecs = vecs;
        t.rows = 0;

        t.ready = true;
    }

    fn bagDeleteSql(name: []const u8, del_table: []const u8, cols: []const pgo.Column, key: []const usize) ![]u8 {
        var plain: std.ArrayList(u8) = .empty;
        var tq: std.ArrayList(u8) = .empty;
        var part: std.ArrayList(u8) = .empty;
        var tcond: std.ArrayList(u8) = .empty;
        var t2dg: std.ArrayList(u8) = .empty;
        for (key, 0..) |ki, n| {
            const cn = cols[ki].name;
            if (n > 0) {
                try plain.appendSlice(gpa, ", ");
                try tq.appendSlice(gpa, ", ");
                try part.appendSlice(gpa, ", ");
                try tcond.appendSlice(gpa, " AND ");
                try t2dg.appendSlice(gpa, " AND ");
            }
            try plain.print(gpa, "\"{s}\"", .{cn});
            try tq.print(gpa, "t.\"{s}\" AS \"{s}\"", .{ cn, cn });
            try part.print(gpa, "t.\"{s}\"", .{cn});
            try tcond.print(gpa, "tg.\"{s}\" IS NOT DISTINCT FROM dg.\"{s}\"", .{ cn, cn });
            try t2dg.print(gpa, "t.\"{s}\" IS NOT DISTINCT FROM dg.\"{s}\"", .{ cn, cn });
        }
        return std.fmt.allocPrint(gpa, "DELETE FROM \"{s}\" WHERE rowid IN (WITH dg AS (SELECT {s}, count(*) AS k FROM \"{s}\" GROUP BY {s}), tg AS (SELECT t.rowid AS rid, {s}, row_number() OVER (PARTITION BY {s}) AS rn FROM \"{s}\" t JOIN dg ON {s}) SELECT tg.rid FROM tg JOIN dg ON {s} WHERE tg.rn <= dg.k)", .{ name, plain.items, del_table, plain.items, tq.items, part.items, name, t2dg.items, tcond.items });
    }

    fn setupDeleteTable(self: *Repl, t: *Table, cols: []const pgo.Column, kinds: []const Kind, key: []const usize) !void {
        const del_table = try std.fmt.allocPrintSentinel(gpa, "__duck_del_{s}", .{t.name}, 0);
        var ddl: std.ArrayList(u8) = .empty;
        var cond: std.ArrayList(u8) = .empty;
        try ddl.print(gpa, "CREATE OR REPLACE TEMP TABLE \"{s}\"(", .{del_table});
        const types = try gpa.alloc(c.duckdb_logical_type, key.len);
        for (key, 0..) |ki, n| {
            if (n > 0) {
                try ddl.appendSlice(gpa, ", ");
                try cond.appendSlice(gpa, " AND ");
            }
            try ddl.print(gpa, "\"{s}\" {s}", .{ cols[ki].name, sqlType(kinds[ki]) });
            try cond.print(gpa, "d.\"{s}\" = \"{s}\".\"{s}\"", .{ cols[ki].name, t.name, cols[ki].name });
            types[n] = c.duckdb_create_logical_type(duckId(kinds[ki]));
        }
        try ddl.appendSlice(gpa, ")");
        try self.exec(ddl.items);
        const chunk = c.duckdb_create_data_chunk(types.ptr, @intCast(key.len));
        const vecs = try gpa.alloc(c.duckdb_vector, key.len);
        for (vecs, 0..) |*v, i| v.* = c.duckdb_data_chunk_get_vector(chunk, @intCast(i));
        for (vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
        t.del_table = del_table;
        t.del_sql = if (t.writer == .bag)
            try bagDeleteSql(t.name, del_table, cols, key)
        else
            try std.fmt.allocPrint(gpa, "DELETE FROM \"{s}\" WHERE EXISTS (SELECT 1 FROM \"{s}\" d WHERE {s})", .{ t.name, del_table, cond.items });
        t.del_clear = try std.fmt.allocPrint(gpa, "DELETE FROM \"{s}\"", .{del_table});
        t.del_chunk = chunk;
        t.del_vecs = vecs;
        t.del_types = types;
    }

    fn onRelation(self: *Repl, oid: u32, name: []const u8, cols: []const pgo.Column) !void {
        const ti = self.tableIndex(name) orelse {
            std.debug.print("bảng {s} nằm trong publication nhưng không được cấu hình\n", .{name});
            return error.ReplFailed;
        };
        try self.setupTable(ti, cols);
        try self.rememberCols(ti, cols);
        self.sink.tables[ti].oid = oid;
    }

    fn openGroup(self: *Repl) !void {
        if (self.group_open) return;
        dblock.lock();
        errdefer dblock.unlock();
        try self.exec("BEGIN");
        self.group_open = true;
        self.group_opened_ms = nowMs();
    }

    fn enterAppender(self: *Repl, ti: usize) !void {
        if (self.sink.app_table) |cur| {
            if (cur == ti) return;
        }
        try self.leaveAppender();
        const zname = zstr(self.sink.tables[ti].name);
        if (c.duckdb_appender_create(self.sink.db, null, zname.ptr, &self.sink.app) != c.DuckDBSuccess) {
            return fail("không mở được appender");
        }
        self.sink.app_table = ti;
    }

    fn flushChunk(self: *Repl) !void {
        const ti = self.sink.app_table orelse return;
        const t = &self.sink.tables[ti];
        if (t.rows == 0) return;
        c.duckdb_data_chunk_set_size(t.chunk, @intCast(t.rows));
        if (c.duckdb_append_data_chunk(self.sink.app, t.chunk) != c.DuckDBSuccess) {
            std.debug.print("lỗi append: {s}\n", .{std.mem.span(c.duckdb_appender_error(self.sink.app))});
            return error.ReplFailed;
        }
        c.duckdb_data_chunk_reset(t.chunk);
        t.rows = 0;
        for (t.vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
    }

    fn leaveAppender(self: *Repl) !void {
        if (self.sink.app_table == null) return;
        try self.flushChunk();
        if (c.duckdb_appender_flush(self.sink.app) != c.DuckDBSuccess) {
            std.debug.print("lỗi flush: {s}\n", .{std.mem.span(c.duckdb_appender_error(self.sink.app))});
            return error.ReplFailed;
        }
        _ = c.duckdb_appender_destroy(&self.sink.app);
        self.sink.app_table = null;
    }

    fn writeValue(self: *Repl, ti: usize, col: usize, row: usize, v: pgo.Value) void {
        const t = &self.sink.tables[ti];
        writeCell(t.vecs[col], t.kinds[col], row, v);
    }

    fn writeCell(vec: c.duckdb_vector, kind: Kind, row: usize, v: pgo.Value) void {
        const validity = c.duckdb_vector_get_validity(vec);
        switch (v) {
            .null => c.duckdb_validity_set_row_invalid(validity, @intCast(row)),
            .binary => |b| {
                c.duckdb_validity_set_row_valid(validity, @intCast(row));
                switch (kind) {
                    .i16v => dataAt(i16, vec)[row] = std.mem.readInt(i16, b[0..2], .big),
                    .i32v => dataAt(i32, vec)[row] = std.mem.readInt(i32, b[0..4], .big),
                    .i64v => dataAt(i64, vec)[row] = std.mem.readInt(i64, b[0..8], .big),
                    .f32v => dataAt(f64, vec)[row] = @as(f32, @bitCast(std.mem.readInt(u32, b[0..4], .big))),
                    .f64v => dataAt(f64, vec)[row] = @bitCast(std.mem.readInt(u64, b[0..8], .big)),
                    .boolv => dataAt(u8, vec)[row] = b[0],
                    .bit1 => dataAt(u8, vec)[row] = b[4] >> 7,
                    .tstz, .ts => dataAt(i64, vec)[row] = std.mem.readInt(i64, b[0..8], .big) + pg_epoch_us,
                    .text => c.duckdb_vector_assign_string_element_len(vec, @intCast(row), b.ptr, b.len),
                    .bytea => c.duckdb_vector_assign_string_element_len(vec, @intCast(row), b.ptr, b.len),
                    .uuid => {
                        var u: [36]u8 = undefined;
                        uuidText(b, &u);
                        c.duckdb_vector_assign_string_element_len(vec, @intCast(row), &u, u.len);
                    },
                    .json => c.duckdb_vector_assign_string_element_len(vec, @intCast(row), b[1..].ptr, b.len - 1),
                    .numeric => {
                        var buf: [16384]u8 = undefined;
                        const n = numericText(b, &buf) catch std.debug.panic("numeric vượt 16384 byte", .{});
                        c.duckdb_vector_assign_string_element_len(vec, @intCast(row), &buf, n);
                    },
                }
            },
        }
    }

    fn dataAt(comptime T: type, vec: c.duckdb_vector) [*]T {
        return @ptrCast(@alignCast(c.duckdb_vector_get_data(vec)));
    }

    fn appendRow(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        try self.enterAppender(ti);
        const t = &self.sink.tables[ti];
        for (vals, 0..) |v, col| self.writeValue(ti, col, t.rows, v);
        t.rows += 1;
        self.total_rows += 1;
        if (t.rows == vec_rows) try self.flushChunk();
    }

    fn countChange(self: *Repl) void {
        self.group_rows += 1;
    }

    fn dupRow(vals: []const pgo.Value) ![]pgo.Value {
        const out = try gpa.alloc(pgo.Value, vals.len);
        for (vals, out) |v, *o| {
            o.* = switch (v) {
                .null => .null,
                .binary => |b| .{ .binary = try gpa.dupe(u8, b) },
            };
        }
        return out;
    }

    fn freeRow(row: []pgo.Value) void {
        for (row) |v| switch (v) {
            .null => {},
            .binary => |b| gpa.free(b),
        };
        gpa.free(row);
    }

    fn keyBytes(t: *const Table, vals: []const pgo.Value) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        for (t.key) |ki| switch (vals[ki]) {
            .null => try out.append(gpa, 0),
            .binary => |b| {
                try out.appendSlice(gpa, &std.mem.toBytes(@as(u32, @intCast(b.len))));
                try out.appendSlice(gpa, b);
            },
        };
        return out.toOwnedSlice(gpa);
    }

    fn queueInsert(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        const t = &self.sink.tables[ti];
        const kb = try keyBytes(t, vals);
        try t.ins_keys.put(gpa, kb, {});
        try t.pend_ins.append(gpa, try dupRow(vals));
        if (t.pend_ins.items.len >= batch_flush_rows) try self.flushAll(ti);
    }

    fn queueDelete(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        const t = &self.sink.tables[ti];
        const kb = try keyBytes(t, vals);
        defer gpa.free(kb);
        if (t.ins_keys.contains(kb)) try self.flushAll(ti);
        try t.pend_del.append(gpa, try dupRow(vals));
        if (t.pend_del.items.len >= batch_flush_rows) try self.flushAll(ti);
    }

    fn appendDeleteChunk(app: c.duckdb_appender, t: *Table, rows: usize) !void {
        c.duckdb_data_chunk_set_size(t.del_chunk, @intCast(rows));
        if (c.duckdb_append_data_chunk(app, t.del_chunk) != c.DuckDBSuccess) {
            std.debug.print("lỗi append khóa xóa: {s}\n", .{std.mem.span(c.duckdb_appender_error(app))});
            return error.ReplFailed;
        }
        c.duckdb_data_chunk_reset(t.del_chunk);
        for (t.del_vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
    }

    fn execDelete(self: *Repl, t: *Table) !void {
        var app: c.duckdb_appender = null;
        if (c.duckdb_appender_create_ext(self.sink.db, "temp", "main", t.del_table.ptr, &app) != c.DuckDBSuccess) {
            _ = c.duckdb_appender_destroy(&app);
            return fail("không mở được appender khóa xóa");
        }
        defer _ = c.duckdb_appender_destroy(&app);
        var n: usize = 0;
        for (t.pend_del.items) |row| {
            for (t.key, t.del_vecs) |ki, vec| writeCell(vec, t.kinds[ki], n, row[ki]);
            n += 1;
            if (n == vec_rows) {
                try appendDeleteChunk(app, t, n);
                n = 0;
            }
        }
        if (n > 0) try appendDeleteChunk(app, t, n);
        if (c.duckdb_appender_flush(app) != c.DuckDBSuccess) {
            std.debug.print("lỗi flush khóa xóa: {s}\n", .{std.mem.span(c.duckdb_appender_error(app))});
            return error.ReplFailed;
        }
        try self.exec(t.del_sql);
        try self.exec(t.del_clear);
    }

    fn flushAll(self: *Repl, ti: usize) !void {
        const t = &self.sink.tables[ti];
        if (t.pend_del.items.len == 0 and t.pend_ins.items.len == 0) return;
        try self.leaveAppender();
        if (t.pend_del.items.len > 0) try self.execDelete(t);
        for (t.pend_del.items) |row| freeRow(row);
        t.pend_del.clearRetainingCapacity();
        for (t.pend_ins.items) |row| {
            try self.appendRow(ti, row);
            freeRow(row);
        }
        t.pend_ins.clearRetainingCapacity();
        var it = t.ins_keys.keyIterator();
        while (it.next()) |k| gpa.free(@constCast(k.*));
        t.ins_keys.clearRetainingCapacity();
        try self.leaveAppender();
    }

    fn applyInsert(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        try self.openGroup();
        self.countChange();
        if (self.main.tables[ti].part != null) return self.insertPart(ti, vals);
        if (self.sink.tables[ti].writer == .appender) {
            try self.appendRow(ti, vals);
            return;
        }
        try self.queueInsert(ti, vals);
    }

    fn applyDelete(self: *Repl, ti: usize, key: []const pgo.Value) !void {
        if (self.main.tables[ti].part != null) return partNoDml(self.main.tables[ti].name, "D");
        if (self.sink.tables[ti].del_sql.len == 0) {
            std.debug.print("thông điệp {s} cần khóa chính: bảng {s}\n", .{ "D", self.sink.tables[ti].name });
            return error.ReplFailed;
        }
        try self.openGroup();
        self.countChange();
        try self.queueDelete(ti, key);
    }

    fn applyDdl(self: *Repl, sql: []const u8) !void {
        try self.openGroup();
        for (self.main.tables, 0..) |_, ti| try self.flushAll(ti);
        try self.leaveAppender();
        try self.exec(sql);
        for (self.main.tables) |*t| t.ready = false;
        if (!self.ddl_enabled) return;
        try self.recordDdl(sql);
        var it = self.open_parts.valueIterator();
        while (it.next()) |pp| {
            try self.ensureBegin(pp.*);
            try self.flushPart(pp.*);
            try self.applyDdlPart(pp.*, sql);
        }
    }

    fn applyUpdate(self: *Repl, ti: usize, old_key: ?[]const pgo.Value, new: []const pgo.Value) !void {
        if (self.main.tables[ti].part != null) return partNoDml(self.main.tables[ti].name, "U");
        if (self.sink.tables[ti].del_sql.len == 0) {
            std.debug.print("thông điệp {s} cần khóa chính: bảng {s}\n", .{ "U", self.sink.tables[ti].name });
            return error.ReplFailed;
        }
        try self.openGroup();
        self.countChange();
        if (old_key) |k| try self.queueDelete(ti, k);
        try self.queueDelete(ti, new);
        try self.queueInsert(ti, new);
    }

    fn commitGroup(self: *Repl, end: u64) !void {
        if (!self.group_open) return;
        const parts_done = try self.commitParts(end);
        if (build_options.test_hooks and parts_done > 0) crashAfterParts();
        for (self.sink.tables, 0..) |_, ti| try self.flushAll(ti);
        try self.leaveAppender();
        var b: [96]u8 = undefined;
        const meta = try std.fmt.bufPrint(&b, "UPDATE _meta SET lsn = {d}", .{end});
        try self.exec(meta);
        try self.exec("COMMIT");
        dblock.unlock();
        self.durable = end;
        self.group_open = false;
        self.group_rows = 0;
        try self.sendStatus(end, false);
    }

    fn commitSnapshot(self: *Repl, lsn: u64) !void {
        _ = try self.commitParts(lsn);
        try self.leaveAppender();
        var b: [96]u8 = undefined;
        const meta = try std.fmt.bufPrint(&b, "UPDATE _meta SET lsn = {d}", .{lsn});
        try self.exec(meta);
        try self.exec("COMMIT");
        dblock.unlock();
        self.durable = lsn;
        self.group_open = false;
    }

    fn tupleEnd(d: []const u8, ncols: usize) !?usize {
        if (d.len < 2) return null;
        if (std.mem.readInt(u16, d[0..2], .big) != ncols) return fail("số trường COPY không khớp");
        var p: usize = 2;
        for (0..ncols) |_| {
            if (d.len < p + 4) return null;
            const len = std.mem.readInt(i32, d[p..][0..4], .big);
            p += 4;
            if (len == -1) continue;
            const l: usize = @intCast(len);
            if (d.len < p + l) return null;
            p += l;
        }
        return p;
    }

    fn fillCopy(d: []const u8, buf: []pgo.Value) void {
        var p: usize = 2;
        for (buf) |*v| {
            const len = std.mem.readInt(i32, d[p..][0..4], .big);
            p += 4;
            if (len == -1) {
                v.* = .null;
            } else {
                const l: usize = @intCast(len);
                v.* = .{ .binary = d[p .. p + l] };
                p += l;
            }
        }
    }

    fn loadCopy(self: *Repl, sqlc: *c.PGconn, ti: usize, ncols: usize) !void {
        const buf = try gpa.alloc(pgo.Value, ncols);
        var pending: std.ArrayList(u8) = .empty;
        var pos: usize = 0;
        var header = false;
        while (true) {
            var raw: [*c]u8 = null;
            const n = c.PQgetCopyData(sqlc, &raw, 0);
            if (n == -1) break;
            if (n < 0) return fail(std.mem.span(c.PQerrorMessage(sqlc)));
            try pending.appendSlice(gpa, raw[0..@intCast(n)]);
            c.PQfreemem(raw);
            if (!header and pending.items.len >= 19) {
                if (!std.mem.eql(u8, pending.items[0..11], copy_magic)) return fail("COPY không phải định dạng binary");
                const ext: usize = std.mem.readInt(u32, pending.items[15..19], .big);
                if (pending.items.len >= 19 + ext) {
                    pos = 19 + ext;
                    header = true;
                }
            }
            if (header) {
                while (true) {
                    const d = pending.items[pos..];
                    if (d.len >= 2 and std.mem.readInt(u16, d[0..2], .big) == 0xFFFF) {
                        pos = pending.items.len;
                        break;
                    }
                    const l = (try tupleEnd(d, ncols)) orelse break;
                    fillCopy(d, buf);
                    try self.routeRow(ti, buf);
                    pos += l;
                }
            }
            const rem = pending.items.len - pos;
            std.mem.copyForwards(u8, pending.items[0..rem], pending.items[pos..]);
            pending.shrinkRetainingCapacity(rem);
            pos = 0;
        }
    }

    fn sendStatus(self: *Repl, lsn: u64, reply: bool) !void {
        var msg: [34]u8 = undefined;
        msg[0] = 'r';
        std.mem.writeInt(u64, msg[1..9], lsn, .big);
        std.mem.writeInt(u64, msg[9..17], lsn, .big);
        std.mem.writeInt(u64, msg[17..25], lsn, .big);
        var ts: c.struct_timespec = undefined;
        _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
        const now_us: i64 = @as(i64, ts.tv_sec) * 1_000_000 + @divTrunc(ts.tv_nsec, 1000);
        std.mem.writeInt(u64, msg[25..33], @bitCast(now_us - pg_epoch_us), .big);
        msg[33] = if (reply) 1 else 0;
        if (c.PQputCopyData(self.pg, &msg, msg.len) != 1) return fail("không gửi được feedback");
        if (c.PQflush(self.pg) != 0) return fail("không flush được feedback");
    }

    fn handle(self: *Repl, raw: []const u8) !void {
        if (raw.len == 0) return;
        if (raw[0] == 'k') {
            if (raw.len < 18) return;
            const wal_end = std.mem.readInt(u64, raw[1..9], .big);
            const advance = !self.in_txn and !self.group_open and wal_end > self.durable;
            if (advance) self.durable = wal_end;
            if (advance or raw[17] == 1) try self.sendStatus(self.durable, false);
            return;
        }
        if (raw[0] != 'w' or raw.len < 25) return fail("gói WAL không hợp lệ");
        _ = self.arena.reset(.retain_capacity);
        const msg = pgo.parse(self.arena.allocator(), raw[25..]) catch return fail("không giải mã được pgoutput");
        switch (msg) {
            .begin => |b| {
                self.in_txn = true;
                self.txn_lsn = b.final_lsn;
            },
            .commit => |cm| {
                self.in_txn = false;
                self.last_end = cm.end_lsn;
                if (self.group_rows >= self.group_max or cm.end_lsn >= self.endpos) try self.commitGroup(cm.end_lsn);
                try self.enforceCap(cm.end_lsn);
                if (cm.end_lsn >= self.endpos) self.done = true;
            },
            .relation => |r| try self.onRelation(r.oid, r.name, r.cols),
            .insert => |m| try self.applyInsert(try self.byOid(m.rel_oid), m.new),
            .update => |m| try self.applyUpdate(try self.byOid(m.rel_oid), m.key, m.new),
            .delete => |m| try self.applyDelete(try self.byOid(m.rel_oid), m.key),
            .logical_message => |m| {
                if (std.mem.eql(u8, m.prefix, "duck_ddl")) try self.applyDdl(m.content);
            },
            .other => |k| {
                std.debug.print("thông điệp {c} chưa hỗ trợ\n", .{k});
                return error.ReplFailed;
            },
        }
    }

    fn closeConns(self: *Repl) void {
        if (!self.has_conns) return;
        c.PQfinish(self.pg);
        c.PQfinish(self.sqlc);
        self.has_conns = false;
    }

    fn abortAttempt(self: *Repl) void {
        self.sink = &self.main;
        self.abortParts();
        self.closeConns();
        if (self.sink.app_table != null) {
            _ = c.duckdb_appender_destroy(&self.sink.app);
            self.sink.app_table = null;
        }
        if (self.group_open) {
            var r: c.duckdb_result = undefined;
            _ = c.duckdb_query(self.sink.db, "ROLLBACK", &r);
            c.duckdb_destroy_result(&r);
            dblock.unlock();
            self.group_open = false;
        }
        for (self.sink.tables) |*t| {
            for (t.pend_ins.items) |row| freeRow(row);
            for (t.pend_del.items) |row| freeRow(row);
            t.pend_ins.clearRetainingCapacity();
            t.pend_del.clearRetainingCapacity();
            t.ins_keys.clearRetainingCapacity();
            t.rows = 0;
            t.ready = false;
        }
        self.group_rows = 0;
        self.in_txn = false;
    }

    fn stream(self: *Repl, cfg: Config) !void {
        self.sqlc = c.PQconnectdb(zstr(try std.fmt.allocPrint(gpa, "{s} application_name=duck_replicator", .{cfg.conn})).ptr) orelse return fail("PQconnectdb trả null");
        if (c.PQstatus(self.sqlc) != c.CONNECTION_OK) return fail(std.mem.span(c.PQerrorMessage(self.sqlc)));
        self.pg = c.PQconnectdb(zstr(try std.fmt.allocPrint(gpa, "{s} replication=database", .{cfg.conn})).ptr) orelse return fail("PQconnectdb trả null");
        if (c.PQstatus(self.pg) != c.CONNECTION_OK) return fail(std.mem.span(c.PQerrorMessage(self.pg)));
        self.has_conns = true;
        defer self.closeConns();

        var start_lsn: u64 = try self.readMeta();
        if (start_lsn == 0) {
            start_lsn = try self.snapshot(cfg);
        } else {
            const cres = c.PQexec(self.pg, zstr(try std.fmt.allocPrint(gpa, "CREATE_REPLICATION_SLOT {s} LOGICAL pgoutput", .{cfg.slot})).ptr) orelse return fail("PQexec trả null");
            if (c.PQresultStatus(cres) != c.PGRES_TUPLES_OK) {
                const msg = std.mem.span(c.PQresultErrorMessage(cres));
                if (std.mem.indexOf(u8, msg, "already exists") == null) return fail(msg);
            }
            c.PQclear(cres);
        }

        if (start_lsn >= cfg.endpos) {
            std.debug.print("đã đạt endpos, không có gì để stream\n", .{});
            return;
        }

        var lb: [32]u8 = undefined;
        const start_sql = try std.fmt.allocPrint(gpa, "START_REPLICATION SLOT {s} LOGICAL {s} (proto_version '1', publication_names '{s}', binary 'true', messages 'true')", .{ cfg.slot, lsnText(&lb, start_lsn), cfg.pub_name });
        const sres = c.PQexec(self.pg, zstr(start_sql).ptr) orelse return fail("PQexec trả null");
        try pqCheck(sres, c.PGRES_COPY_BOTH);
        c.PQclear(sres);
        self.durable = start_lsn;

        const t0 = nowMs();
        const rows_before = self.total_rows;
        while (!self.done) {
            if (cfg.should_stop) |stop| if (stop()) break;
            if (self.group_open and !self.in_txn and nowMs() - self.group_opened_ms >= max_group_age_ms) try self.commitGroup(self.last_end);
            var buf: [*c]u8 = null;
            const n = c.PQgetCopyData(self.pg, &buf, 1);
            if (n == 0) {
                if (self.group_open and !self.in_txn) try self.commitGroup(self.last_end);
                if (c.PQconsumeInput(self.pg) == 0) return fail(std.mem.span(c.PQerrorMessage(self.pg)));
                var pfd = c.struct_pollfd{ .fd = c.PQsocket(self.pg), .events = c.POLLIN, .revents = 0 };
                _ = c.poll(&pfd, 1, 50);
                continue;
            }
            if (n == -1) break;
            if (n < 0) return fail("kết nối replication bị lỗi");
            defer c.PQfreemem(buf);
            try self.handle(buf[0..@intCast(n)]);
        }
        if (self.group_open) try self.commitGroup(self.last_end);
        const streamed = self.total_rows - rows_before;
        const secs = @as(f64, @floatFromInt(nowMs() - t0)) / 1000.0;
        std.debug.print("stream: {d} dòng, {d:.3}s, {d:.0} dòng/s, lsn bền={X}/{X}\n", .{
            streamed, secs, @as(f64, @floatFromInt(streamed)) / secs, self.durable >> 32, self.durable & 0xffffffff,
        });
    }

    fn cleanStale(self: *Repl, pi: usize) !void {
        const pc = self.parts[pi];
        const pattern = try std.mem.replaceOwned(u8, gpa, pc.file, "{key}", "*");
        defer gpa.free(pattern);
        const full = try std.fs.path.join(gpa, &.{ self.db_dir, pattern });
        defer gpa.free(full);
        const q = try std.fmt.allocPrintSentinel(gpa, "SELECT file FROM glob('{s}') ORDER BY file", .{full}, 0);
        defer gpa.free(q);
        var res: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&res);
        if (c.duckdb_query(self.main.db, q.ptr, &res) != c.DuckDBSuccess) return fail("không liệt kê được file partition cũ");
        const prefix_len = self.db_dir.len + 1;
        var removed: usize = 0;
        var kept: usize = 0;
        var i: u64 = 0;
        while (i < c.duckdb_row_count(&res)) : (i += 1) {
            const v = c.duckdb_value_varchar(&res, 0, i);
            defer c.duckdb_free(v);
            const path = std.mem.span(v);
            if (path.len <= prefix_len or std.mem.eql(u8, path, self.main_path)) continue;
            const key = keyFromPath(pc.file, path[prefix_len..]) orelse continue;
            if (!self.staleOwned(path, pc.name, key)) {
                kept += 1;
                continue;
            }
            unlinkPart(path);
            removed += 1;
        }
        if (removed > 0 or kept > 0) std.debug.print("snapshot: xóa {d} file partition {s} cũ, giữ {d} file không có dấu partition\n", .{ removed, pc.name, kept });
    }

    fn staleOwned(self: *Repl, path: []const u8, name: []const u8, key: []const u8) bool {
        _ = self;
        var db: c.duckdb_database = null;
        if (!openDuck(path, part_memory_limit, part_threads, true, &db)) return false;
        defer c.duckdb_close(&db);
        var conn: c.duckdb_connection = null;
        if (c.duckdb_connect(db, &conn) != c.DuckDBSuccess) return false;
        defer c.duckdb_disconnect(&conn);
        const mk = markerOf(conn, name) catch return false;
        return switch (mk) {
            .marked => |k| blk: {
                defer gpa.free(k);
                break :blk std.mem.eql(u8, k, key);
            },
            else => false,
        };
    }

    fn readMeta(self: *Repl) !u64 {
        var meta_res: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&meta_res);
        if (c.duckdb_query(self.sink.db, "SELECT lsn FROM _meta", &meta_res) != c.DuckDBSuccess) return fail("không đọc được _meta");
        return @intCast(c.duckdb_value_int64(&meta_res, 0, 0));
    }

    fn snapshot(self: *Repl, cfg: Config) !u64 {
        self.snapshotting = true;
        self.txn_lsn = 0;
        defer self.snapshotting = false;
        self.abortParts();
        for (self.parts, 0..) |_, pi| try self.cleanStale(pi);
        try pqRun(self.sqlc, try std.fmt.allocPrint(gpa, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{s}'", .{cfg.slot}), c.PGRES_TUPLES_OK);
        const cres = c.PQexec(self.pg, zstr(try std.fmt.allocPrint(gpa, "CREATE_REPLICATION_SLOT {s} LOGICAL pgoutput EXPORT_SNAPSHOT", .{cfg.slot})).ptr) orelse return fail("PQexec trả null");
        try pqCheck(cres, c.PGRES_TUPLES_OK);
        const consistent = try gpa.dupe(u8, cell(cres, 0, 1));
        const snap = try gpa.dupe(u8, cell(cres, 0, 2));
        c.PQclear(cres);

        const ncols = try gpa.alloc(usize, self.sink.tables.len);
        const collist = try gpa.alloc([]const u8, self.sink.tables.len);
        for (self.sink.tables, 0..) |t, ti| {
            const cols = try loadColumns(self.sqlc, t.name);
            ncols[ti] = cols.len;
            collist[ti] = try copyColumnList(cols);
            try self.setupTable(ti, cols);
            try self.rememberCols(ti, cols);
        }
        const t0 = nowMs();
        try pqRun(self.sqlc, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", c.PGRES_COMMAND_OK);
        try pqRun(self.sqlc, try std.fmt.allocPrint(gpa, "SET TRANSACTION SNAPSHOT '{s}'", .{snap}), c.PGRES_COMMAND_OK);
        try self.openGroup();
        for (self.sink.tables, 0..) |t, ti| {
            const cp = c.PQexec(self.sqlc, zstr(try std.fmt.allocPrint(gpa, "COPY (SELECT {s} FROM \"{s}\") TO STDOUT (FORMAT binary)", .{ collist[ti], t.name })).ptr) orelse return fail("PQexec trả null");
            try pqCheck(cp, c.PGRES_COPY_OUT);
            c.PQclear(cp);
            try self.loadCopy(self.sqlc, ti, ncols[ti]);
        }
        try pqRun(self.sqlc, "COMMIT", c.PGRES_COMMAND_OK);
        const snap_lsn = try parseLsn(consistent);
        try self.commitSnapshot(snap_lsn);
        try self.enforceCap(snap_lsn);
        const secs = @as(f64, @floatFromInt(nowMs() - t0)) / 1000.0;
        std.debug.print("snapshot: {d} dòng, {d:.3}s, {d:.0} dòng/s, từ {s}\n", .{ self.total_rows, secs, @as(f64, @floatFromInt(self.total_rows)) / secs, consistent });
        return snap_lsn;
    }
};

pub fn parseLsn(s: []const u8) !u64 {
    const i = std.mem.indexOfScalar(u8, s, '/') orelse return fail("lsn sai định dạng");
    const hi = std.fmt.parseInt(u64, s[0..i], 16) catch return fail("lsn sai");
    const lo = std.fmt.parseInt(u64, s[i + 1 ..], 16) catch return fail("lsn sai");
    return (hi << 32) | lo;
}

fn lsnText(buf: []u8, lsn: u64) []const u8 {
    return std.fmt.bufPrint(buf, "{X}/{X}", .{ lsn >> 32, lsn & 0xffffffff }) catch unreachable;
}

// Danh sách cột "a", "b", ... theo đúng thứ tự loadColumns, để COPY không kéo generated column.
fn copyColumnList(cols: []const pgo.Column) ![]const u8 {
    var list: std.ArrayList(u8) = .empty;
    for (cols, 0..) |col, i| {
        if (i > 0) try list.appendSlice(gpa, ", ");
        try list.print(gpa, "\"{s}\"", .{col.name});
    }
    return list.items;
}

fn seqOf(cat: []const pgo.Column, name: []const u8) ?[]const u8 {
    for (cat) |col| if (std.mem.eql(u8, col.name, name)) return col.seq;
    return null;
}

fn seqName(dflt: []const u8) !?[]const u8 {
    const prefix = "nextval('";
    if (!std.mem.startsWith(u8, dflt, prefix)) return null;
    const rest = dflt[prefix.len..];
    const end = std.mem.indexOfScalar(u8, rest, '\'') orelse return null;
    return try gpa.dupe(u8, rest[0..end]);
}

fn loadColumns(sqlc: *c.PGconn, table: []const u8) ![]pgo.Column {
    const q = try std.fmt.allocPrint(gpa, "SELECT a.attname::text, a.atttypid::int8, a.atttypmod::int4, EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = a.attrelid AND i.indisprimary AND a.attnum = ANY (i.indkey::int2[])), COALESCE((SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum), '') FROM pg_attribute a WHERE a.attrelid = '\"{s}\"'::regclass AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' ORDER BY a.attnum", .{table});
    const res = c.PQexec(sqlc, zstr(q).ptr) orelse return fail("PQexec trả null");
    defer c.PQclear(res);
    try pqCheck(res, c.PGRES_TUPLES_OK);
    const n: usize = @intCast(c.PQntuples(res));
    const cols = try gpa.alloc(pgo.Column, n);
    for (cols, 0..) |*col, i| {
        const ri: c_int = @intCast(i);
        const oid = std.fmt.parseInt(u32, cell(res, ri, 1), 10) catch return fail("oid sai");
        const dflt = cell(res, ri, 4);
        col.* = .{
            .name = try gpa.dupe(u8, cell(res, ri, 0)),
            .type_oid = oid,
            .typmod = std.fmt.parseInt(i32, cell(res, ri, 2), 10) catch return fail("typmod sai"),
            .is_key = cell(res, ri, 3)[0] == 't',
            .seq = try seqName(dflt),
        };
    }
    return cols;
}

fn parseTables(spec: []const u8) ![]Table {
    var list: std.ArrayList(Table) = .empty;
    var it = std.mem.splitScalar(u8, spec, ',');
    while (it.next()) |item| {
        const colon = std.mem.indexOfScalar(u8, item, ':') orelse return fail("tables phải có dạng tên:writer");
        const w = item[colon + 1 ..];
        const writer: Writer = if (std.mem.eql(u8, w, "appender")) .appender else if (std.mem.eql(u8, w, "sql")) .sql else if (std.mem.eql(u8, w, "bag")) .bag else return fail("writer phải là appender, sql hoặc bag");
        try list.append(gpa, .{ .name = item[0..colon], .writer = writer });
    }
    if (list.items.len == 0) return fail("tables trống");
    return list.items;
}

pub const Tok = struct { text: []const u8, quoted: bool, word: bool };

fn lexSql(sql: []const u8, out: []Tok) usize {
    var lx: Lexer = .{ .sql = sql };
    var n: usize = 0;
    while (n < out.len) {
        out[n] = lx.next() orelse break;
        n += 1;
    }
    return n;
}

pub const Lexer = struct {
    sql: []const u8,
    i: usize = 0,

    pub fn next(self: *Lexer) ?Tok {
        const sql = self.sql;
        var i = self.i;
        defer self.i = i;
        while (i < sql.len) {
            const ch = sql[i];
            if (std.ascii.isWhitespace(ch)) {
                i += 1;
            } else if (ch == '-' and i + 1 < sql.len and sql[i + 1] == '-') {
                while (i < sql.len and sql[i] != '\n') i += 1;
            } else if (ch == '/' and i + 1 < sql.len and sql[i + 1] == '*') {
                const e = std.mem.indexOfPos(u8, sql, i + 2, "*/") orelse sql.len;
                i = @min(sql.len, e + 2);
            } else break;
        }
        if (i >= sql.len) return null;
        const ch = sql[i];
        if (ch == '"' or ch == '\'') {
            var j = i + 1;
            while (j < sql.len) : (j += 1) {
                if (sql[j] == ch) {
                    if (j + 1 < sql.len and sql[j + 1] == ch) {
                        j += 1;
                        continue;
                    }
                    break;
                }
            }
            const t: Tok = if (ch == '"')
                .{ .text = sql[i + 1 .. @min(j, sql.len)], .quoted = true, .word = true }
            else
                .{ .text = sql[i..@min(j + 1, sql.len)], .quoted = false, .word = false };
            i = @min(j + 1, sql.len);
            return t;
        }
        if (std.ascii.isAlphanumeric(ch) or ch == '_' or ch >= 0x80) {
            var j = i;
            while (j < sql.len and (std.ascii.isAlphanumeric(sql[j]) or sql[j] == '_' or sql[j] == '$' or sql[j] >= 0x80)) j += 1;
            const t: Tok = .{ .text = sql[i..j], .quoted = false, .word = true };
            i = j;
            return t;
        }
        i += 1;
        return .{ .text = sql[i - 1 .. i], .quoted = false, .word = false };
    }
};

pub fn kw(t: Tok, word: []const u8) bool {
    return t.word and !t.quoted and std.ascii.eqlIgnoreCase(t.text, word);
}

pub fn identIs(t: Tok, name: []const u8) bool {
    if (!t.word) return false;
    if (t.quoted) return std.mem.eql(u8, t.text, name);
    return std.ascii.eqlIgnoreCase(t.text, name);
}

pub fn qualifiedName(toks: []const Tok, pos: *usize) ?Tok {
    if (pos.* >= toks.len or !toks[pos.*].word) return null;
    var last = toks[pos.*];
    pos.* += 1;
    while (pos.* + 1 < toks.len and std.mem.eql(u8, toks[pos.*].text, ".") and !toks[pos.*].word and toks[pos.* + 1].word) {
        last = toks[pos.* + 1];
        pos.* += 2;
    }
    return last;
}

fn skipWords(toks: []const Tok, pos: *usize, words: []const []const u8) void {
    while (pos.* < toks.len) {
        var hit = false;
        for (words) |w| if (kw(toks[pos.*], w)) {
            hit = true;
        };
        if (!hit) return;
        pos.* += 1;
    }
}

pub fn ddlTargets(sql: []const u8, table: []const u8) bool {
    var buf: [256]Tok = undefined;
    const toks = buf[0..lexSql(sql, &buf)];
    if (toks.len < 3) return false;
    var pos: usize = 0;
    if (kw(toks[0], "ALTER") and kw(toks[1], "TABLE")) {
        pos = 2;
        skipWords(toks, &pos, &.{ "IF", "EXISTS", "ONLY" });
        const t = qualifiedName(toks, &pos) orelse return false;
        return identIs(t, table);
    }
    if (kw(toks[0], "DROP") and kw(toks[1], "TABLE")) {
        pos = 2;
        skipWords(toks, &pos, &.{ "IF", "EXISTS" });
        while (true) {
            const t = qualifiedName(toks, &pos) orelse return false;
            if (identIs(t, table)) return true;
            if (pos >= toks.len or !std.mem.eql(u8, toks[pos].text, ",") or toks[pos].word) return false;
            pos += 1;
        }
    }
    if (!kw(toks[0], "CREATE")) return false;
    pos = 1;
    skipWords(toks, &pos, &.{ "OR", "REPLACE", "UNIQUE", "TEMP", "TEMPORARY", "UNLOGGED" });
    if (pos >= toks.len) return false;
    if (kw(toks[pos], "TABLE")) {
        pos += 1;
        skipWords(toks, &pos, &.{ "IF", "NOT", "EXISTS" });
        const t = qualifiedName(toks, &pos) orelse return false;
        return identIs(t, table);
    }
    if (kw(toks[pos], "INDEX")) {
        while (pos < toks.len and !kw(toks[pos], "ON")) pos += 1;
        if (pos >= toks.len) return false;
        pos += 1;
        skipWords(toks, &pos, &.{"ONLY"});
        const t = qualifiedName(toks, &pos) orelse return false;
        return identIs(t, table);
    }
    return false;
}

fn crashAfterParts() void {
    const p = std.c.getenv("DUCK_TEST_CRASH_AFTER_PARTS") orelse return;
    if (std.c.access(p, 0) != 0) return;
    _ = std.c.unlink(p);
    std.debug.print("duck: test hook dừng tiến trình sau commit partition\n", .{});
    _ = std.c.kill(std.c.getpid(), .KILL);
}

fn partNoDml(table: []const u8, kind: []const u8) Fail {
    std.debug.print("thông điệp {s} trên bảng partition {s}: chỉ hỗ trợ INSERT\n", .{ kind, table });
    return error.ReplFailed;
}

fn parsePartitions(spec: []const u8) ![]PartCfg {
    var list: std.ArrayList(PartCfg) = .empty;
    if (spec.len == 0) return list.items;
    var it = std.mem.splitScalar(u8, spec, ';');
    while (it.next()) |item| {
        var f = std.mem.splitScalar(u8, item, '|');
        const name = f.next() orelse return fail("partition sai");
        const key = f.next() orelse return fail("partition sai");
        const file = f.next() orelse return fail("partition sai");
        const max = f.next() orelse return fail("partition sai");
        const w = f.next() orelse "appender";
        if (f.next() != null) return fail("partition sai");
        const n = std.fmt.parseInt(usize, max, 10) catch return fail("max-open-files sai");
        if (n < 1) return fail("max-open-files sai");
        const writer: PartWriter = if (std.mem.eql(u8, w, "appender")) .appender else if (std.mem.eql(u8, w, "insert")) .insert else return fail("writer của partition phải là insert hoặc appender");
        try list.append(gpa, .{ .name = name, .key = key, .file = file, .max_open = n, .writer = writer });
    }
    return list.items;
}

fn parseBindings(self: *Repl, spec: []const u8) !void {
    if (spec.len == 0) return;
    var it = std.mem.splitScalar(u8, spec, ';');
    while (it.next()) |item| {
        var f = std.mem.splitScalar(u8, item, '|');
        const table = f.next() orelse return fail("binding sai");
        const part = f.next() orelse return fail("binding sai");
        const read = f.next() orelse return fail("binding sai");
        if (f.next() != null) return fail("binding sai");
        const ti = self.tableIndex(table) orelse return fail("binding tham chiếu bảng không có trong tables");
        if (self.main.tables[ti].writer != .appender) return fail("bảng partition phải ghi bằng appender");
        self.main.tables[ti].part = partIndex(self.parts, part) orelse return fail("binding tham chiếu partition không tồn tại");
        if (!std.mem.eql(u8, read, part)) return fail("partition đọc phải trùng partition ghi");
        self.main.tables[ti].read_part = self.main.tables[ti].part;
    }
}

pub const Config = struct {
    conn: []const u8,
    slot: []const u8,
    pub_name: []const u8,
    tables_spec: []const u8,
    partitions_spec: []const u8,
    bindings_spec: []const u8,
    db_path: []const u8,
    group_max: u64,
    endpos: u64,
    sql_listen: ?[]const u8,
    token: ?[]const u8,
    should_stop: ?*const fn () bool = null,
    duckdb_only: bool = false,
};

fn sleepUnlessStopped(cfg: Config, seconds: u32) void {
    var i: u32 = 0;
    while (i < seconds * 10) : (i += 1) {
        if (cfg.should_stop) |stop| if (stop()) return;
        var ts = c.struct_timespec{ .tv_sec = 0, .tv_nsec = 100_000_000 };
        _ = c.nanosleep(&ts, null);
    }
}

pub fn run(cfg: Config) !void {
    dblock.init();
    var db: c.duckdb_database = undefined;
    if (c.duckdb_open(zstr(cfg.db_path).ptr, &db) != c.DuckDBSuccess) return fail("không mở được file duckdb");
    var dbc: c.duckdb_connection = undefined;
    if (c.duckdb_connect(db, &dbc) != c.DuckDBSuccess) return fail("không kết nối được duckdb");
    const db_dir = std.fs.path.dirname(cfg.db_path) orelse ".";
    var repl = Repl{
        .main = .{ .db = dbc, .tables = try parseTables(cfg.tables_spec) },
        .sink = undefined,
        .parts = try parsePartitions(cfg.partitions_spec),
        .db_dir = db_dir,
        .main_path = try std.fs.path.join(gpa, &.{ db_dir, std.fs.path.basename(cfg.db_path) }),
        .group_max = cfg.group_max,
        .endpos = cfg.endpos,
        .arena = std.heap.ArenaAllocator.init(gpa),
    };
    repl.sink = &repl.main;
    try parseBindings(&repl, cfg.bindings_spec);
    repl.ddl_enabled = repl.parts.len > 0;
    repl.sql_part_writes = cfg.duckdb_only;
    try repl.exec("CREATE TABLE IF NOT EXISTS _meta(lsn BIGINT)");
    try repl.exec("INSERT INTO _meta SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM _meta)");
    if (repl.ddl_enabled) try repl.exec("CREATE TABLE IF NOT EXISTS _ddl(seq BIGINT, lsn BIGINT, stmt VARCHAR)");
    g_repl = &repl;
    defer {
        dblock.lock();
        g_repl = null;
        dblock.unlock();
    }
    if (cfg.sql_listen) |listen| {
        const token = cfg.token orelse return fail("sql= cần token");
        const colon = std.mem.lastIndexOfScalar(u8, listen, ':') orelse return fail("sql= phải có dạng host:port");
        const port = std.fmt.parseInt(u16, listen[colon + 1 ..], 10) catch return fail("cổng sql sai");
        sqlendpoint.start(.{ .host = listen[0..colon], .port = port, .token = token, .db = db });
    }

    while (true) {
        if (cfg.should_stop) |stop| if (stop()) return;
        repl.stream(cfg) catch |err| {
            std.debug.print("duck: stream dừng với lỗi {s}, thử lại sau {d} giây\n", .{ @errorName(err), retry_seconds });
            repl.abortAttempt();
            sleepUnlessStopped(cfg, retry_seconds);
            continue;
        };
        return;
    }
}
