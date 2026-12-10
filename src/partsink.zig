const std = @import("std");
const c = @import("c");
const pgo = @import("pgoutput.zig");

pub const gpa = std.heap.c_allocator;
pub const Fail = error{ReplFailed};
pub const Kind = enum { i16v, i32v, i64v, f32v, f64v, boolv, bit1, tstz, ts, text, bytea, uuid, json, numeric };

pub const Writer = enum { appender, sql, bag };

pub const Table = struct {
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
