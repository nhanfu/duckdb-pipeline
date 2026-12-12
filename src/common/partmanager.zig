const std = @import("std");
const c = @import("c");
const pgo = @import("pgoutput.zig");
const os = @import("os.zig");
const pghash = @import("pghash.zig");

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

pub const file_alias = "duckfile";
pub const parquet_key_name = "duck_temp";
pub const plaintext_marker = "A key is explicitly specified, but database";

pub var enc_key: []const u8 = "";
var parquet_key_buf: [44]u8 = undefined;
var parquet_key: []const u8 = "";
pub var mem_temp_base: []const u8 = "";
var mem_temp_seq = std.atomic.Value(u64).init(0);

pub fn setKey(hex: []const u8) bool {
    if (hex.len != 64) return false;
    var raw: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &raw);
    _ = std.fmt.hexToBytes(&raw, hex) catch return false;
    parquet_key = std.base64.standard.Encoder.encode(&parquet_key_buf, &raw);
    enc_key = hex;
    return true;
}

pub fn parquetWriteOpts() []const u8 {
    return if (enc_key.len > 0) ", ENCRYPTION_CONFIG {footer_key: '" ++ parquet_key_name ++ "'}" else "";
}

pub fn parquetReadOpts() []const u8 {
    return if (enc_key.len > 0) ", encryption_config = {footer_key: '" ++ parquet_key_name ++ "'}" else "";
}

fn sharesWindow(msg: []const u8, key: []const u8) bool {
    const w = 8;
    if (key.len < w) return key.len > 0 and std.mem.indexOf(u8, msg, key) != null;
    var i: usize = 0;
    while (i + w <= key.len) : (i += 1) {
        if (std.mem.indexOf(u8, msg, key[i .. i + w]) != null) return true;
    }
    return false;
}

pub fn hasKeyMaterial(msg: []const u8) bool {
    return sharesWindow(msg, enc_key) or sharesWindow(msg, parquet_key);
}

threadlocal var t_err: [1024]u8 = undefined;

fn runText(conn: c.duckdb_connection, sql: []const u8) ?[]const u8 {
    const z = std.fmt.allocPrintSentinel(gpa, "{s}", .{sql}, 0) catch return "out of memory";
    defer {
        std.crypto.secureZero(u8, z);
        gpa.free(z);
    }
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, z.ptr, &r) == c.DuckDBSuccess) return null;
    const e = c.duckdb_result_error(&r);
    if (e == null) return "DuckDB error";
    const msg = std.mem.span(e);
    if (hasKeyMaterial(msg)) return "DuckDB error (text withheld because it contains key material)";
    const n = @min(msg.len, t_err.len);
    @memcpy(t_err[0..n], msg[0..n]);
    return t_err[0..n];
}

threadlocal var t_attach: [512]u8 = undefined;

pub fn attachFile(conn: c.duckdb_connection, path: []const u8, alias: []const u8, read_only: bool) ?[]const u8 {
    const esc = std.mem.replaceOwned(u8, gpa, path, "'", "''") catch return "out of memory";
    defer gpa.free(esc);
    if (enc_key.len > 0) {
        const sql = std.fmt.allocPrint(gpa, "ATTACH '{s}' AS {s} (ENCRYPTION_KEY '{s}'{s})", .{ esc, alias, enc_key, if (read_only) ", READ_ONLY" else "" }) catch return "out of memory";
        defer {
            std.crypto.secureZero(u8, sql);
            gpa.free(sql);
        }
        const e = runText(conn, sql) orelse return null;
        if (std.mem.indexOf(u8, e, plaintext_marker) == null) {
            std.debug.print("duck: cannot attach {s}: {s}\n", .{ path, e });
            return std.fmt.bufPrint(&t_attach, "cannot attach {s}: wrong encryption key or not a DuckDB file", .{path}) catch "cannot attach the file: wrong encryption key or not a DuckDB file";
        }
    }
    const sql = std.fmt.allocPrint(gpa, "ATTACH '{s}' AS {s}{s}", .{ esc, alias, if (read_only) " (READ_ONLY)" else "" }) catch return "out of memory";
    defer gpa.free(sql);
    return runText(conn, sql);
}

pub fn connectFile(db: c.duckdb_database, out_conn: *c.duckdb_connection) bool {
    if (c.duckdb_connect(db, out_conn) != c.DuckDBSuccess) return false;
    if (runText(out_conn.*, "USE " ++ file_alias)) |e| {
        std.debug.print("duck: cannot select the database file: {s}\n", .{e});
        c.duckdb_disconnect(out_conn);
        return false;
    }
    return true;
}

fn addParquetKey(conn: c.duckdb_connection) ?[]const u8 {
    if (parquet_key.len == 0) return null;
    const sql = std.fmt.allocPrint(gpa, "PRAGMA add_parquet_key('{s}', '{s}')", .{ parquet_key_name, parquet_key }) catch return "out of memory";
    defer gpa.free(sql);
    return runText(conn, sql);
}

var limit_buf: [32]u8 = undefined;
var limit_text: [:0]const u8 = "256MB";

pub fn instanceLimit() [:0]const u8 {
    return limit_text;
}

pub fn configureMemory(budget: u64, slots: u64) void {
    const per = @max(budget / @max(slots, 1), 64 * 1024 * 1024);
    const text = std.fmt.bufPrint(limit_buf[0 .. limit_buf.len - 1], "{d}MB", .{per / (1024 * 1024)}) catch return;
    limit_buf[text.len] = 0;
    limit_text = limit_buf[0..text.len :0];
}

pub fn openDuck(path: []const u8, memory: [:0]const u8, threads: [:0]const u8, read_only: bool, out: *c.duckdb_database) bool {
    const is_file = !std.mem.eql(u8, path, ":memory:");
    var cfg: c.duckdb_config = null;
    if (c.duckdb_create_config(&cfg) != c.DuckDBSuccess) return false;
    defer c.duckdb_destroy_config(&cfg);
    if (memory.len > 0) _ = c.duckdb_set_config(cfg, "memory_limit", memory.ptr);
    if (threads.len > 0) _ = c.duckdb_set_config(cfg, "threads", threads.ptr);
    const tmp = if (is_file)
        std.fmt.allocPrintSentinel(gpa, "{s}.tmp", .{path}, 0) catch return false
    else if (mem_temp_base.len > 0)
        std.fmt.allocPrintSentinel(gpa, "{s}.m{d}.tmp", .{ mem_temp_base, mem_temp_seq.fetchAdd(1, .monotonic) }, 0) catch return false
    else
        null;
    defer if (tmp) |t| gpa.free(t);
    if (tmp) |t| _ = c.duckdb_set_config(cfg, "temp_directory", t.ptr);
    if (enc_key.len > 0 and c.duckdb_set_config(cfg, "temp_file_encryption", "true") != c.DuckDBSuccess) {
        std.debug.print("open error {s}: cannot enable temp_file_encryption\n", .{path});
        return false;
    }
    var err: [*c]u8 = null;
    const ok = c.duckdb_open_ext(":memory:", out, cfg, &err) == c.DuckDBSuccess;
    if (err != null) {
        if (!ok) std.debug.print("open error {s}: {s}\n", .{ path, std.mem.span(err) });
        c.duckdb_free(err);
    }
    if (!ok) return false;
    var conn: c.duckdb_connection = null;
    if (c.duckdb_connect(out.*, &conn) != c.DuckDBSuccess) {
        c.duckdb_close(out);
        return false;
    }
    defer c.duckdb_disconnect(&conn);
    const e = addParquetKey(conn) orelse (if (is_file) attachFile(conn, path, file_alias, read_only) else null) orelse (if (!pghash.registerHashes(conn)) @as(?[]const u8, "cannot register the Postgres hash functions") else null);
    if (e) |msg| {
        std.debug.print("open error {s}: {s}\n", .{ path, msg });
        c.duckdb_disconnect(&conn);
        c.duckdb_close(out);
        return false;
    }
    return true;
}

pub fn fileExists(path: []const u8) bool {
    const z = zstr(path);
    defer gpa.free(z);
    return os.fileExists(z.ptr);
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
