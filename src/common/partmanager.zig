const std = @import("std");
const c = @import("c");
const pgo = @import("pgoutput.zig");

pub const gpa = std.heap.c_allocator;

pub const Fail = error{ReplFailed};

pub const Kind = enum { i16v, i32v, i64v, f32v, f64v, boolv, bit1, tstz, ts, text, bytea, uuid, json, numeric };

pub const Table = struct {
    name: []const u8,
    bag: bool = false,
    part: ?usize = null,
    read_part: ?usize = null,
    only: bool = false,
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
    return std.fmt.allocPrintSentinel(gpa, "{s}", .{s}, 0) catch @panic("out of memory");
}

pub fn fail(msg: []const u8) Fail {
    std.debug.print("error: {s}\n", .{msg});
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
    pins: usize = 0,
};

pub fn validKey(v: []const u8) bool {
    if (v.len == 0 or v.len > 64) return false;
    for (v) |ch| if (!(std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '-')) return false;
    return true;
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
        if (!ok) std.debug.print("open error {s}: {s}\n", .{ path, std.mem.span(err) });
        c.duckdb_free(err);
    }
    return ok;
}

pub fn fileExists(path: []const u8) bool {
    const z = zstr(path);
    defer gpa.free(z);
    return std.c.access(z.ptr, 0) == 0;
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

pub fn freeRow(row: []pgo.Value) void {
    for (row) |v| switch (v) {
        .null => {},
        .binary => |b| gpa.free(b),
    };
    gpa.free(row);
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

    pub fn writable(self: *const Ctx, t: Table) bool {
        return self.sql_part_writes or t.only;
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
    if (ps.in_group or ps.pins > 0) return false;
    dropPart(open, ps);
    return true;
}

pub fn closeAll(open: *OpenParts) void {
    var keep: std.ArrayList(*PartSink) = .empty;
    defer keep.deinit(gpa);
    var it = open.valueIterator();
    while (it.next()) |pp| {
        const ps = pp.*;
        if (ps.pins == 0) {
            closePartHandles(ps);
            continue;
        }
        if (ps.sink.app_table != null) _ = c.duckdb_appender_destroy(&ps.sink.app);
        ps.sink.app_table = null;
        if (ps.in_group) {
            var r: c.duckdb_result = undefined;
            _ = c.duckdb_query(ps.sink.db, "ROLLBACK", &r);
            c.duckdb_destroy_result(&r);
            ps.in_group = false;
        }
        releaseTables(ps);
        keep.append(gpa, ps) catch closePartHandles(ps);
    }
    open.clearRetainingCapacity();
    for (keep.items) |ps| open.put(gpa, ps.id, ps) catch closePartHandles(ps);
}
