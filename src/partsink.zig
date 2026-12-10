const std = @import("std");
const c = @import("c");
const pgo = @import("pgoutput.zig");
const sqllex = @import("sqllex.zig");

pub const gpa = std.heap.c_allocator;
pub const vec_rows: usize = 2048;
pub const batch_flush_rows: usize = 10000;
pub const pg_epoch_us: i64 = 946684800 * 1_000_000;
pub const part_memory_limit = "256MB";
pub const part_threads = "1";
pub const Fail = error{ReplFailed};
pub const Kind = enum { i16v, i32v, i64v, f32v, f64v, boolv, bit1, tstz, ts, text, bytea, uuid, json, numeric };

pub const Table = struct {
    name: []const u8,
    bag: bool = false,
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

pub fn zstr(s: []const u8) [:0]u8 {
    return std.fmt.allocPrintSentinel(gpa, "{s}", .{s}, 0) catch @panic("hết bộ nhớ");
}

pub fn fail(msg: []const u8) Fail {
    std.debug.print("lỗi: {s}\n", .{msg});
    return error.ReplFailed;
}

pub const Sink = struct {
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

pub fn keyIndex(cols: []const pgo.Column, name: []const u8) ?usize {
    for (cols, 0..) |col, i| if (std.mem.eql(u8, col.name, name)) return i;
    return null;
}

pub fn partIndex(parts: []const PartCfg, name: []const u8) ?usize {
    for (parts, 0..) |p, i| if (std.mem.eql(u8, p.name, name)) return i;
    return null;
}

pub fn dupCols(cols: []const pgo.Column) ![]pgo.Column {
    const out = try gpa.alloc(pgo.Column, cols.len);
    for (cols, out) |col, *o| {
        o.* = col;
        o.name = try gpa.dupe(u8, col.name);
        o.seq = if (col.seq) |q| try gpa.dupe(u8, q) else null;
    }
    return out;
}

pub fn makeDirs(dir: []const u8) !void {
    var i: usize = 1;
    while (i <= dir.len) : (i += 1) {
        if (i < dir.len and dir[i] != '/') continue;
        const part = dir[0..i];
        if (part.len == 0) continue;
        if (std.c.mkdir(zstr(part).ptr, 0o755) != 0 and std.c._errno().* != @backingInt(std.c.E.EXIST)) return fail("không tạo được thư mục partition");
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

pub fn unlinkPart(path: []const u8) void {
    const z = zstr(path);
    defer gpa.free(z);
    _ = std.c.unlink(z.ptr);
    const w = std.fmt.allocPrintSentinel(gpa, "{s}.wal", .{path}, 0) catch return;
    defer gpa.free(w);
    _ = std.c.unlink(w.ptr);
}

pub const Marker = union(enum) { empty, foreign, marked: []u8 };

pub fn markerOf(conn: c.duckdb_connection, name: []const u8) !Marker {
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

pub fn releaseTable(t: *Table) void {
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
    for (t.pend_ins.items) |row| freeRow(row);
    for (t.pend_del.items) |row| freeRow(row);
    t.pend_ins.deinit(gpa);
    t.pend_del.deinit(gpa);
    var it = t.ins_keys.keyIterator();
    while (it.next()) |k| gpa.free(@constCast(k.*));
    t.ins_keys.deinit(gpa);
    if (t.del_table.len > 0) gpa.free(t.del_table);
    gpa.free(t.del_sql);
    gpa.free(t.del_clear);
    t.* = .{ .name = t.name, .part = t.part, .read_part = t.read_part };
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

pub fn readMetaOn(conn: c.duckdb_connection) !u64 {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, "SELECT lsn FROM _meta", &r) != c.DuckDBSuccess) return fail("không đọc được _meta");
    return @intCast(c.duckdb_value_int64(&r, 0, 0));
}

pub fn hasTableOn(conn: c.duckdb_connection, name: []const u8) !bool {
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

pub fn closePartDb(ps: *PartSink) void {
    for (ps.sink.tables) |*t| releaseTable(t);
    if (ps.sink.app_table != null) _ = c.duckdb_appender_destroy(&ps.sink.app);
    ps.sink.app_table = null;
    c.duckdb_disconnect(&ps.sink.db);
    c.duckdb_close(&ps.database);
}

pub fn closePartHandles(ps: *PartSink) void {
    closePartDb(ps);
    gpa.free(ps.sink.tables);
    gpa.free(ps.id);
    gpa.free(ps.path);
    gpa.destroy(ps);
}

pub fn partNoDml(table: []const u8, kind: []const u8) Fail {
    std.debug.print("thông điệp {s} trên bảng partition {s}: chỉ hỗ trợ INSERT\n", .{ kind, table });
    return error.ReplFailed;
}

pub fn parsePartitions(spec: []const u8) ![]PartCfg {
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

pub fn freeRow(row: []pgo.Value) void {
    for (row) |v| switch (v) {
        .null => {},
        .binary => |b| gpa.free(b),
    };
    gpa.free(row);
}

pub fn kindOf(oid: u32, typmod: i32) ?Kind {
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

pub fn sqlType(k: Kind) []const u8 {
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
            const txt: []const u8 = if (g == 0) trimLeadingZeros(&s) else &s;
            if (o + txt.len > out.len) return error.Overflow;
            @memcpy(out[o..][0..txt.len], txt);
            o += txt.len;
        }
    }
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

pub fn seqOf(cat: []const pgo.Column, name: []const u8) ?[]const u8 {
    for (cat) |col| if (std.mem.eql(u8, col.name, name)) return col.seq;
    return null;
}

pub fn exec(s: *Sink, sql: []const u8) !void {
    try execDb(s.db, sql);
}

fn catKey(cat: []const pgo.Column, name: []const u8) bool {
    for (cat) |cc| if (std.mem.eql(u8, cc.name, name)) return cc.is_key;
    return false;
}

pub fn setupTable(s: *Sink, ti: usize, cols: []const pgo.Column, cat: []const pgo.Column) !void {
    const t = &s.tables[ti];
    if (t.ready) return;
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
        if (catKey(cat, col.name)) try key.append(gpa, i);
        if (i > 0) try ddl.appendSlice(gpa, ", ");
        try ddl.print(gpa, "\"{s}\" {s}", .{ col.name, sqlType(kinds[i]) });
        if (seqOf(cat, col.name)) |seq| {
            try exec(s, try std.fmt.allocPrint(gpa, "CREATE SEQUENCE IF NOT EXISTS \"{s}\"", .{seq}));
            try ddl.print(gpa, " DEFAULT nextval('{s}')", .{seq});
        }
    }
    t.bag = key.items.len == 0;
    if (!t.bag) {
        try ddl.appendSlice(gpa, ", PRIMARY KEY(");
        for (key.items, 0..) |ki, n| {
            if (n > 0) try ddl.appendSlice(gpa, ", ");
            try ddl.print(gpa, "\"{s}\"", .{cols[ki].name});
        }
        try ddl.appendSlice(gpa, ")");
    } else {
        for (cols, 0..) |_, i| try key.append(gpa, i);
    }
    try ddl.appendSlice(gpa, ")");
    try exec(s, ddl.items);
    try setupDeleteTable(s, t, cols, kinds, key.items);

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

fn setupDeleteTable(s: *Sink, t: *Table, cols: []const pgo.Column, kinds: []const Kind, key: []const usize) !void {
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
    try exec(s, ddl.items);
    const chunk = c.duckdb_create_data_chunk(types.ptr, @intCast(key.len));
    const vecs = try gpa.alloc(c.duckdb_vector, key.len);
    for (vecs, 0..) |*v, i| v.* = c.duckdb_data_chunk_get_vector(chunk, @intCast(i));
    for (vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
    t.del_table = del_table;
    t.del_sql = if (t.bag)
        try bagDeleteSql(t.name, del_table, cols, key)
    else
        try std.fmt.allocPrint(gpa, "DELETE FROM \"{s}\" WHERE EXISTS (SELECT 1 FROM \"{s}\" d WHERE {s})", .{ t.name, del_table, cond.items });
    t.del_clear = try std.fmt.allocPrint(gpa, "DELETE FROM \"{s}\"", .{del_table});
    t.del_chunk = chunk;
    t.del_vecs = vecs;
    t.del_types = types;
}

fn enterAppender(s: *Sink, ti: usize) !void {
    if (s.app_table) |cur| {
        if (cur == ti) return;
    }
    try leaveAppender(s);
    const zname = zstr(s.tables[ti].name);
    if (c.duckdb_appender_create(s.db, null, zname.ptr, &s.app) != c.DuckDBSuccess) {
        return fail("không mở được appender");
    }
    s.app_table = ti;
}

fn flushChunk(s: *Sink) !void {
    const ti = s.app_table orelse return;
    const t = &s.tables[ti];
    if (t.rows == 0) return;
    c.duckdb_data_chunk_set_size(t.chunk, @intCast(t.rows));
    if (c.duckdb_append_data_chunk(s.app, t.chunk) != c.DuckDBSuccess) {
        std.debug.print("lỗi append: {s}\n", .{std.mem.span(c.duckdb_appender_error(s.app))});
        return error.ReplFailed;
    }
    c.duckdb_data_chunk_reset(t.chunk);
    t.rows = 0;
    for (t.vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
}

pub fn leaveAppender(s: *Sink) !void {
    if (s.app_table == null) return;
    try flushChunk(s);
    if (c.duckdb_appender_flush(s.app) != c.DuckDBSuccess) {
        std.debug.print("lỗi flush: {s}\n", .{std.mem.span(c.duckdb_appender_error(s.app))});
        return error.ReplFailed;
    }
    _ = c.duckdb_appender_destroy(&s.app);
    s.app_table = null;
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

pub fn appendRow(s: *Sink, ti: usize, vals: []const pgo.Value) !void {
    try enterAppender(s, ti);
    const t = &s.tables[ti];
    for (vals, 0..) |v, col| writeCell(t.vecs[col], t.kinds[col], t.rows, v);
    t.rows += 1;
    if (t.rows == vec_rows) try flushChunk(s);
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

pub fn queueInsert(s: *Sink, ti: usize, vals: []const pgo.Value) !usize {
    const t = &s.tables[ti];
    const kb = try keyBytes(t, vals);
    const gop = try t.ins_keys.getOrPut(gpa, kb);
    if (gop.found_existing) gpa.free(kb);
    try t.pend_ins.append(gpa, try dupRow(vals));
    if (t.pend_ins.items.len >= batch_flush_rows) return flushAll(s, ti);
    return 0;
}

pub fn queueDelete(s: *Sink, ti: usize, vals: []const pgo.Value) !usize {
    const t = &s.tables[ti];
    const kb = try keyBytes(t, vals);
    defer gpa.free(kb);
    var n: usize = 0;
    if (t.ins_keys.contains(kb)) n += try flushAll(s, ti);
    try t.pend_del.append(gpa, try dupRow(vals));
    if (t.pend_del.items.len >= batch_flush_rows) n += try flushAll(s, ti);
    return n;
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

fn execDelete(s: *Sink, t: *Table) !void {
    var app: c.duckdb_appender = null;
    if (c.duckdb_appender_create_ext(s.db, "temp", "main", t.del_table.ptr, &app) != c.DuckDBSuccess) {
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
    try exec(s, t.del_sql);
    try exec(s, t.del_clear);
}

pub fn flushAll(s: *Sink, ti: usize) !usize {
    const t = &s.tables[ti];
    if (t.pend_del.items.len == 0 and t.pend_ins.items.len == 0) return 0;
    try leaveAppender(s);
    if (t.pend_del.items.len > 0) try execDelete(s, t);
    for (t.pend_del.items) |row| freeRow(row);
    t.pend_del.clearRetainingCapacity();
    var n: usize = 0;
    for (t.pend_ins.items) |row| {
        try appendRow(s, ti, row);
        n += 1;
        freeRow(row);
    }
    t.pend_ins.clearRetainingCapacity();
    var it = t.ins_keys.keyIterator();
    while (it.next()) |k| gpa.free(@constCast(k.*));
    t.ins_keys.clearRetainingCapacity();
    try leaveAppender(s);
    return n;
}

pub fn flushSink(s: *Sink) !usize {
    var n: usize = 0;
    for (s.tables, 0..) |_, ti| n += try flushAll(s, ti);
    try leaveAppender(s);
    return n;
}

pub fn writeLsn(s: *Sink, lsn: u64) !void {
    var b: [96]u8 = undefined;
    const meta = try std.fmt.bufPrint(&b, "UPDATE _meta SET lsn = {d}", .{lsn});
    try exec(s, meta);
}

pub const OpenParts = std.StringHashMapUnmanaged(*PartSink);

pub const Ctx = struct {
    main: *Sink,
    parts: []const PartCfg,
    open_parts: *OpenParts,
    db_dir: []const u8,
    main_path: []const u8,
    sql_part_writes: bool,
    open_sql: *const fn (pi: usize, key: []const u8) anyerror!*PartSink,

    pub fn openSql(self: *Ctx, pi: usize, key: []const u8) !*PartSink {
        return self.open_sql(pi, key);
    }
};

pub var g_ctx: ?*Ctx = null;

pub fn partId(buf: []u8, pi: usize, key: []const u8) ![]u8 {
    return std.fmt.bufPrint(buf, "{d}:{s}", .{ pi, key });
}

pub fn partPath(cfg: PartCfg, db_dir: []const u8, key: []const u8) ![]u8 {
    const rel = try std.mem.replaceOwned(u8, gpa, cfg.file, "{key}", key);
    defer gpa.free(rel);
    return std.fs.path.join(gpa, &.{ db_dir, rel });
}

pub fn keyText(kind: Kind, v: pgo.Value, buf: []u8) ![]const u8 {
    const b = switch (v) {
        .binary => |x| x,
        .null => return fail("khóa partition là NULL"),
    };
    const out: []const u8 = switch (kind) {
        .i16v => try std.fmt.bufPrint(buf, "{d}", .{std.mem.readInt(i16, b[0..2], .big)}),
        .i32v => try std.fmt.bufPrint(buf, "{d}", .{std.mem.readInt(i32, b[0..4], .big)}),
        .i64v => try std.fmt.bufPrint(buf, "{d}", .{std.mem.readInt(i64, b[0..8], .big)}),
        .text => b,
        else => return fail("kiểu cột khóa partition chưa hỗ trợ"),
    };
    if (!validKey(out)) return fail("giá trị khóa partition không hợp lệ");
    return out;
}

pub fn findOpen(open: *OpenParts, pi: usize, key: []const u8) ?*PartSink {
    var buf: [96]u8 = undefined;
    const id = partId(&buf, pi, key) catch return null;
    return open.get(id);
}

pub fn dropPart(open: *OpenParts, ps: *PartSink) void {
    _ = open.remove(ps.id);
    closePartHandles(ps);
}

pub fn releaseIdle(open: *OpenParts, ps: *PartSink) bool {
    if (ps.in_group) return false;
    dropPart(open, ps);
    return true;
}

pub fn closeAll(open: *OpenParts) void {
    var it = open.valueIterator();
    while (it.next()) |pp| closePartHandles(pp.*);
    open.clearRetainingCapacity();
}

fn openPartDb(ps: *PartSink) !void {
    ps.database = null;
    ps.sink.db = null;
    if (!openDuck(ps.path, part_memory_limit, part_threads, false, &ps.database)) return fail("không mở được file partition");
    if (c.duckdb_connect(ps.database, &ps.sink.db) != c.DuckDBSuccess) {
        c.duckdb_close(&ps.database);
        return fail("không kết nối được file partition");
    }
}

pub const DdlSource = struct { db: c.duckdb_connection, tables: []const Table };

pub const OpenSpec = struct {
    cfg: PartCfg,
    pi: usize,
    key: []const u8,
    id: []const u8,
    path: []u8,
    tables: []const Table,
    fresh: bool,
    ddl: ?DdlSource,
};

pub fn openPart(spec: OpenSpec) !*PartSink {
    const path = spec.path;
    if (std.fs.path.dirname(path)) |d| try makeDirs(d);
    const existed = fileExists(path);
    const ps = try gpa.create(PartSink);
    ps.* = .{ .id = try gpa.dupe(u8, spec.id), .cfg = spec.pi, .path = path, .sink = .{ .db = undefined, .tables = &.{} } };
    try openPartDb(ps);
    ps.sink.tables = try gpa.alloc(Table, spec.tables.len);
    for (spec.tables, ps.sink.tables) |mt, *t| t.* = .{ .name = mt.name };
    errdefer closePartHandles(ps);
    if (existed) {
        const mk = try markerOf(ps.sink.db, spec.cfg.name);
        switch (mk) {
            .empty => {},
            .foreign => {
                std.debug.print("file {s} không có dấu partition {s}\n", .{ path, spec.cfg.name });
                return error.ReplFailed;
            },
            .marked => |k| {
                defer gpa.free(k);
                if (!std.mem.eql(u8, k, spec.key)) {
                    std.debug.print("file {s} mang khóa {s}, cần {s}\n", .{ path, k, spec.key });
                    return error.ReplFailed;
                }
            },
        }
        if (spec.fresh) {
            closePartDb(ps);
            unlinkPart(path);
            try openPartDb(ps);
        }
    }
    const db = ps.sink.db;
    try execDb(db, "CREATE TABLE IF NOT EXISTS _meta(lsn BIGINT)");
    try execDb(db, "INSERT INTO _meta SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM _meta)");
    try execDb(db, "CREATE TABLE IF NOT EXISTS _partition(name VARCHAR, key VARCHAR)");
    const mark = try std.fmt.allocPrint(gpa, "INSERT INTO _partition SELECT '{s}', '{s}' WHERE NOT EXISTS (SELECT 1 FROM _partition)", .{ spec.cfg.name, spec.key });
    defer gpa.free(mark);
    try execDb(db, mark);
    ps.lsn = try readMetaOn(db);
    try execDb(db, "BEGIN");
    ps.in_group = true;
    if (spec.ddl) |src| try replayDdl(ps, src);
    return ps;
}

pub fn replayDdl(ps: *PartSink, src: DdlSource) !void {
    var buf: [96]u8 = undefined;
    const q = try std.fmt.bufPrint(&buf, "SELECT stmt FROM _ddl WHERE lsn > {d} ORDER BY seq", .{ps.lsn});
    var res: c.duckdb_result = undefined;
    if (c.duckdb_query(src.db, zstr(q).ptr, &res) != c.DuckDBSuccess) return fail("không đọc được _ddl");
    defer c.duckdb_destroy_result(&res);
    const n = c.duckdb_row_count(&res);
    var i: u64 = 0;
    while (i < n) : (i += 1) {
        const sv = c.duckdb_value_varchar(&res, 0, i);
        defer c.duckdb_free(sv);
        try applyDdlPart(ps, src.tables, std.mem.span(sv));
    }
}

pub fn applyDdlPart(ps: *PartSink, tables: []const Table, sql: []const u8) !void {
    var hit = false;
    for (tables) |mt| {
        if (mt.part == null) continue;
        if (!sqllex.ddlTargets(sql, mt.name)) continue;
        if (try hasTableOn(ps.sink.db, mt.name)) hit = true;
    }
    if (hit) try execDb(ps.sink.db, sql);
    releaseTables(ps);
}

pub fn beginPart(ps: *PartSink) !void {
    if (ps.in_group) return;
    try execDb(ps.sink.db, "BEGIN");
    ps.in_group = true;
}

pub fn endPart(ps: *PartSink, commit: bool) bool {
    if (!ps.in_group) return true;
    ps.in_group = false;
    execDb(ps.sink.db, if (commit) "COMMIT" else "ROLLBACK") catch {
        if (commit) execDb(ps.sink.db, "ROLLBACK") catch {};
        return false;
    };
    return true;
}

pub fn insertRow(ps: *PartSink, ti: usize, main: *const Table, vals: []const pgo.Value) !void {
    try beginPart(ps);
    if (!ps.sink.tables[ti].ready) try setupTable(&ps.sink, ti, main.cols, main.cat);
    try appendRow(&ps.sink, ti, vals);
}

pub fn flushPart(ps: *PartSink) !usize {
    return flushSink(&ps.sink);
}

pub fn commitPart(ps: *PartSink, lsn: u64) !usize {
    const n = try flushPart(ps);
    try writeLsn(&ps.sink, lsn);
    try exec(&ps.sink, "COMMIT");
    ps.lsn = lsn;
    ps.in_group = false;
    return n;
}

pub fn evictPart(open: *OpenParts, ps: *PartSink, lsn: u64) !usize {
    const n = if (ps.in_group) try commitPart(ps, lsn) else 0;
    dropPart(open, ps);
    return n;
}

pub const Lru = struct { count: usize, victim: ?*PartSink };

pub fn lruOf(open: *OpenParts, pi: usize, idle_only: bool) Lru {
    var out: Lru = .{ .count = 0, .victim = null };
    var it = open.valueIterator();
    while (it.next()) |pp| {
        if (pp.*.cfg != pi) continue;
        out.count += 1;
        if (idle_only and pp.*.in_group) continue;
        if (out.victim == null or pp.*.last_used < out.victim.?.last_used) out.victim = pp.*;
    }
    return out;
}

pub fn capParts(open: *OpenParts, cfgs: []const PartCfg, pi: usize) void {
    while (true) {
        const l = lruOf(open, pi, true);
        if (l.count <= cfgs[pi].max_open) return;
        dropPart(open, l.victim orelse return);
    }
}

pub const PartFile = struct { path: []const u8, key: []const u8 };

pub fn listPartFiles(conn: c.duckdb_connection, cfg: PartCfg, db_dir: []const u8, main_path: []const u8, a: std.mem.Allocator) ![]PartFile {
    const pattern = try std.mem.replaceOwned(u8, a, cfg.file, "{key}", "*");
    const full = try std.fs.path.join(a, &.{ db_dir, pattern });
    const q = try std.fmt.allocPrintSentinel(a, "SELECT file FROM glob('{s}') ORDER BY file", .{full}, 0);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(conn, q.ptr, &res) != c.DuckDBSuccess) return error.ReplFailed;
    const prefix_len = db_dir.len + 1;
    var out: std.ArrayList(PartFile) = .empty;
    var i: u64 = 0;
    while (i < c.duckdb_row_count(&res)) : (i += 1) {
        const v = c.duckdb_value_varchar(&res, 0, i);
        if (v == null) continue;
        defer c.duckdb_free(v);
        const path = try a.dupe(u8, std.mem.span(v));
        if (path.len <= prefix_len or std.mem.eql(u8, path, main_path)) continue;
        const key = keyFromPath(cfg.file, path[prefix_len..]) orelse continue;
        try out.append(a, .{ .path = path, .key = key });
    }
    return out.items;
}

pub fn ownedBy(path: []const u8, name: []const u8, key: []const u8) bool {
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
