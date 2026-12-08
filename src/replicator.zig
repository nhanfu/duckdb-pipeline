const std = @import("std");
const c = @import("c");
const pgo = @import("pgoutput.zig");
const dblock = @import("dblock.zig");
const sqlendpoint = @import("sqlendpoint.zig");

const gpa = std.heap.c_allocator;
const vec_rows: usize = 2048;
const sql_batch_max: usize = 1000;
const batch_flush_rows: usize = 10000;
const pg_epoch_us: i64 = 946684800 * 1_000_000;
const copy_magic = "PGCOPY\n\xff\r\n\x00";

const Kind = enum { i16v, i32v, i64v, f64v, boolv, tstz, text };

fn kindOf(oid: u32) ?Kind {
    return switch (oid) {
        21 => .i16v,
        23 => .i32v,
        20 => .i64v,
        701 => .f64v,
        16 => .boolv,
        1184 => .tstz,
        25, 1043 => .text,
        else => null,
    };
}

fn sqlType(k: Kind) []const u8 {
    return switch (k) {
        .i16v => "SMALLINT",
        .i32v => "INTEGER",
        .i64v => "BIGINT",
        .f64v => "DOUBLE",
        .boolv => "BOOLEAN",
        .tstz => "TIMESTAMPTZ",
        .text => "VARCHAR",
    };
}

fn duckId(k: Kind) c.duckdb_type {
    return switch (k) {
        .i16v => c.DUCKDB_TYPE_SMALLINT,
        .i32v => c.DUCKDB_TYPE_INTEGER,
        .i64v => c.DUCKDB_TYPE_BIGINT,
        .f64v => c.DUCKDB_TYPE_DOUBLE,
        .boolv => c.DUCKDB_TYPE_BOOLEAN,
        .tstz => c.DUCKDB_TYPE_TIMESTAMP_TZ,
        .text => c.DUCKDB_TYPE_VARCHAR,
    };
}

const Writer = enum { appender, sql };

const Table = struct {
    name: []const u8,
    writer: Writer,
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

fn fail(msg: []const u8) noreturn {
    std.debug.print("lỗi: {s}\n", .{msg});
    std.process.exit(1);
}

fn pqCheck(res: *c.PGresult, want: c.ExecStatusType) void {
    if (c.PQresultStatus(res) != want) fail(std.mem.span(c.PQresultErrorMessage(res)));
}

fn pqRun(conn: *c.PGconn, sql: []const u8, want: c.ExecStatusType) void {
    const res = c.PQexec(conn, zstr(sql).ptr) orelse fail("PQexec trả null");
    defer c.PQclear(res);
    pqCheck(res, want);
}

fn bindAt(stmt: c.duckdb_prepared_statement, idx: usize, kind: Kind, v: pgo.Value) void {
    const i = idx + 1;
    switch (v) {
        .null => _ = c.duckdb_bind_null(stmt, @intCast(i)),
        .binary => |b| switch (kind) {
            .i16v => _ = c.duckdb_bind_int16(stmt, @intCast(i), std.mem.readInt(i16, b[0..2], .big)),
            .i32v => _ = c.duckdb_bind_int32(stmt, @intCast(i), std.mem.readInt(i32, b[0..4], .big)),
            .i64v => _ = c.duckdb_bind_int64(stmt, @intCast(i), std.mem.readInt(i64, b[0..8], .big)),
            .f64v => _ = c.duckdb_bind_double(stmt, @intCast(i), @bitCast(std.mem.readInt(u64, b[0..8], .big))),
            .boolv => _ = c.duckdb_bind_boolean(stmt, @intCast(i), b[0] != 0),
            .tstz => _ = c.duckdb_bind_timestamp_tz(stmt, @intCast(i), .{ .micros = std.mem.readInt(i64, b[0..8], .big) + pg_epoch_us }),
            .text => _ = c.duckdb_bind_varchar_length(stmt, @intCast(i), b.ptr, @intCast(b.len)),
        },
    }
}

const Repl = struct {
    pg: *c.PGconn = undefined,
    db: c.duckdb_connection,
    tables: []Table,
    group_max: u64,
    endpos: u64,
    app: c.duckdb_appender = null,
    app_table: ?usize = null,
    group_open: bool = false,
    group_rows: u64 = 0,
    in_txn: bool = false,
    last_end: u64 = 0,
    durable: u64 = 0,
    total_rows: u64 = 0,
    done: bool = false,
    arena: std.heap.ArenaAllocator,

    fn exec(self: *Repl, sql: []const u8) void {
        const z = zstr(sql);
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(self.db, z.ptr, &r) != c.DuckDBSuccess) {
            std.debug.print("lỗi SQL [{s}]: {s}\n", .{ sql, std.mem.span(c.duckdb_result_error(&r)) });
            std.process.exit(1);
        }
    }

    fn prepare(self: *Repl, sql: []const u8, out: *c.duckdb_prepared_statement) void {
        if (c.duckdb_prepare(self.db, zstr(sql).ptr, out) != c.DuckDBSuccess) {
            std.debug.print("lỗi chuẩn bị [{s}]: {s}\n", .{ sql, std.mem.span(c.duckdb_prepare_error(out.*)) });
            std.process.exit(1);
        }
    }

    fn run(self: *Repl, stmt: c.duckdb_prepared_statement) void {
        _ = self;
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_execute_prepared(stmt, &r) != c.DuckDBSuccess) {
            std.debug.print("lỗi thực thi: {s}\n", .{std.mem.span(c.duckdb_result_error(&r))});
            std.process.exit(1);
        }
    }

    fn tableIndex(self: *Repl, name: []const u8) ?usize {
        for (self.tables, 0..) |t, i| if (std.mem.eql(u8, t.name, name)) return i;
        return null;
    }

    fn byOid(self: *Repl, oid: u32) usize {
        for (self.tables, 0..) |t, i| if (t.ready and t.oid == oid) return i;
        fail("thông điệp của bảng chưa được cấu hình hoặc chưa có relation");
    }

    fn setupTable(self: *Repl, ti: usize, cols: []const pgo.Column) void {
        const t = &self.tables[ti];
        if (t.ready) return;
        const locked = !self.group_open;
        if (locked) dblock.lock();
        defer if (locked) dblock.unlock();
        const kinds = gpa.alloc(Kind, cols.len) catch fail("hết bộ nhớ");
        const names = gpa.alloc([]const u8, cols.len) catch fail("hết bộ nhớ");
        var ddl: std.ArrayList(u8) = .empty;
        ddl.print(gpa, "CREATE TABLE IF NOT EXISTS \"{s}\"(", .{t.name}) catch fail("hết bộ nhớ");
        var key: std.ArrayList(usize) = .empty;
        for (cols, 0..) |col, i| {
            kinds[i] = kindOf(col.type_oid) orelse {
                std.debug.print("kiểu oid {d} của cột {s} chưa hỗ trợ\n", .{ col.type_oid, col.name });
                std.process.exit(1);
            };
            names[i] = gpa.dupe(u8, col.name) catch fail("hết bộ nhớ");
            if (col.is_key) key.append(gpa, i) catch fail("hết bộ nhớ");
            if (i > 0) ddl.appendSlice(gpa, ", ") catch fail("hết bộ nhớ");
            ddl.print(gpa, "\"{s}\" {s}", .{ col.name, sqlType(kinds[i]) }) catch fail("hết bộ nhớ");
        }
        if (t.writer == .sql) {
            if (key.items.len == 0) {
                std.debug.print("bảng {s} ghi bằng sql cần khóa chính\n", .{t.name});
                std.process.exit(1);
            }
            ddl.appendSlice(gpa, ", PRIMARY KEY(") catch fail("hết bộ nhớ");
            for (key.items, 0..) |ki, n| {
                if (n > 0) ddl.appendSlice(gpa, ", ") catch fail("hết bộ nhớ");
                ddl.print(gpa, "\"{s}\"", .{cols[ki].name}) catch fail("hết bộ nhớ");
            }
            ddl.appendSlice(gpa, ")") catch fail("hết bộ nhớ");
        }
        ddl.appendSlice(gpa, ")") catch fail("hết bộ nhớ");
        self.exec(ddl.items);

        const types = gpa.alloc(c.duckdb_logical_type, cols.len) catch fail("hết bộ nhớ");
        for (kinds, types) |k, *ty| ty.* = c.duckdb_create_logical_type(duckId(k));
        const chunk = c.duckdb_create_data_chunk(types.ptr, @intCast(cols.len));
        const vecs = gpa.alloc(c.duckdb_vector, cols.len) catch fail("hết bộ nhớ");
        for (vecs, 0..) |*v, i| v.* = c.duckdb_data_chunk_get_vector(chunk, @intCast(i));
        for (vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
        t.kinds = kinds;
        t.col_names = names;
        t.key = key.items;
        t.types = types;
        t.chunk = chunk;
        t.vecs = vecs;

        t.ready = true;
    }

    fn onRelation(self: *Repl, oid: u32, name: []const u8, cols: []const pgo.Column) void {
        const ti = self.tableIndex(name) orelse {
            std.debug.print("bảng {s} nằm trong publication nhưng không được cấu hình\n", .{name});
            std.process.exit(1);
        };
        self.setupTable(ti, cols);
        self.tables[ti].oid = oid;
    }

    fn openGroup(self: *Repl) void {
        if (self.group_open) return;
        dblock.lock();
        self.exec("BEGIN");
        self.group_open = true;
    }

    fn enterAppender(self: *Repl, ti: usize) void {
        if (self.app_table) |cur| {
            if (cur == ti) return;
        }
        self.leaveAppender();
        const zname = zstr(self.tables[ti].name);
        if (c.duckdb_appender_create(self.db, null, zname.ptr, &self.app) != c.DuckDBSuccess) {
            fail("không mở được appender");
        }
        self.app_table = ti;
    }

    fn flushChunk(self: *Repl) void {
        const ti = self.app_table orelse return;
        const t = &self.tables[ti];
        if (t.rows == 0) return;
        c.duckdb_data_chunk_set_size(t.chunk, @intCast(t.rows));
        if (c.duckdb_append_data_chunk(self.app, t.chunk) != c.DuckDBSuccess) {
            std.debug.print("lỗi append: {s}\n", .{std.mem.span(c.duckdb_appender_error(self.app))});
            std.process.exit(1);
        }
        c.duckdb_data_chunk_reset(t.chunk);
        t.rows = 0;
        for (t.vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
    }

    fn leaveAppender(self: *Repl) void {
        if (self.app_table == null) return;
        self.flushChunk();
        if (c.duckdb_appender_flush(self.app) != c.DuckDBSuccess) {
            std.debug.print("lỗi flush: {s}\n", .{std.mem.span(c.duckdb_appender_error(self.app))});
            std.process.exit(1);
        }
        _ = c.duckdb_appender_destroy(&self.app);
        self.app_table = null;
    }

    fn writeValue(self: *Repl, ti: usize, col: usize, row: usize, v: pgo.Value) void {
        const t = &self.tables[ti];
        const vec = t.vecs[col];
        const validity = c.duckdb_vector_get_validity(vec);
        switch (v) {
            .null => c.duckdb_validity_set_row_invalid(validity, @intCast(row)),
            .binary => |b| {
                c.duckdb_validity_set_row_valid(validity, @intCast(row));
                switch (t.kinds[col]) {
                    .i16v => dataAt(i16, vec)[row] = std.mem.readInt(i16, b[0..2], .big),
                    .i32v => dataAt(i32, vec)[row] = std.mem.readInt(i32, b[0..4], .big),
                    .i64v => dataAt(i64, vec)[row] = std.mem.readInt(i64, b[0..8], .big),
                    .f64v => dataAt(f64, vec)[row] = @bitCast(std.mem.readInt(u64, b[0..8], .big)),
                    .boolv => dataAt(u8, vec)[row] = b[0],
                    .tstz => dataAt(i64, vec)[row] = std.mem.readInt(i64, b[0..8], .big) + pg_epoch_us,
                    .text => c.duckdb_vector_assign_string_element_len(vec, @intCast(row), b.ptr, b.len),
                }
            },
        }
    }

    fn dataAt(comptime T: type, vec: c.duckdb_vector) [*]T {
        return @ptrCast(@alignCast(c.duckdb_vector_get_data(vec)));
    }

    fn appendRow(self: *Repl, ti: usize, vals: []const pgo.Value) void {
        self.enterAppender(ti);
        const t = &self.tables[ti];
        for (vals, 0..) |v, col| self.writeValue(ti, col, t.rows, v);
        t.rows += 1;
        self.total_rows += 1;
        if (t.rows == vec_rows) self.flushChunk();
    }

    fn countChange(self: *Repl) void {
        self.group_rows += 1;
    }

    fn dupRow(vals: []const pgo.Value) []pgo.Value {
        const out = gpa.alloc(pgo.Value, vals.len) catch fail("hết bộ nhớ");
        for (vals, out) |v, *o| {
            o.* = switch (v) {
                .null => .null,
                .binary => |b| .{ .binary = gpa.dupe(u8, b) catch fail("hết bộ nhớ") },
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

    fn keyBytes(t: *const Table, vals: []const pgo.Value) []u8 {
        var out: std.ArrayList(u8) = .empty;
        for (t.key) |ki| switch (vals[ki]) {
            .null => out.append(gpa, 0) catch fail("hết bộ nhớ"),
            .binary => |b| {
                out.appendSlice(gpa, &std.mem.toBytes(@as(u32, @intCast(b.len)))) catch fail("hết bộ nhớ");
                out.appendSlice(gpa, b) catch fail("hết bộ nhớ");
            },
        };
        return out.toOwnedSlice(gpa) catch fail("hết bộ nhớ");
    }

    fn queueInsert(self: *Repl, ti: usize, vals: []const pgo.Value) void {
        const t = &self.tables[ti];
        const kb = keyBytes(t, vals);
        t.ins_keys.put(gpa, kb, {}) catch fail("hết bộ nhớ");
        t.pend_ins.append(gpa, dupRow(vals)) catch fail("hết bộ nhớ");
        if (t.pend_ins.items.len >= batch_flush_rows) self.flushAll(ti);
    }

    fn queueDelete(self: *Repl, ti: usize, vals: []const pgo.Value) void {
        const t = &self.tables[ti];
        const kb = keyBytes(t, vals);
        defer gpa.free(kb);
        if (t.ins_keys.contains(kb)) self.flushAll(ti);
        t.pend_del.append(gpa, dupRow(vals)) catch fail("hết bộ nhớ");
        if (t.pend_del.items.len >= batch_flush_rows) self.flushAll(ti);
    }

    fn execDelete(self: *Repl, t: *Table, rows: [][]pgo.Value) void {
        var sql: std.ArrayList(u8) = .empty;
        if (t.key.len == 1) {
            sql.print(gpa, "DELETE FROM \"{s}\" WHERE \"{s}\" IN (", .{ t.name, t.col_names[t.key[0]] }) catch fail("hết bộ nhớ");
            for (rows, 0..) |_, r| {
                if (r > 0) sql.appendSlice(gpa, ", ") catch fail("hết bộ nhớ");
                sql.appendSlice(gpa, "?") catch fail("hết bộ nhớ");
            }
            sql.appendSlice(gpa, ")") catch fail("hết bộ nhớ");
        } else {
            sql.print(gpa, "DELETE FROM \"{s}\" WHERE ", .{t.name}) catch fail("hết bộ nhớ");
            for (rows, 0..) |_, r| {
                if (r > 0) sql.appendSlice(gpa, " OR ") catch fail("hết bộ nhớ");
                sql.appendSlice(gpa, "(") catch fail("hết bộ nhớ");
                for (t.key, 0..) |ki, n| {
                    if (n > 0) sql.appendSlice(gpa, " AND ") catch fail("hết bộ nhớ");
                    sql.print(gpa, "\"{s}\" = ?", .{t.col_names[ki]}) catch fail("hết bộ nhớ");
                }
                sql.appendSlice(gpa, ")") catch fail("hết bộ nhớ");
            }
        }
        var stmt: c.duckdb_prepared_statement = null;
        self.prepare(sql.items, &stmt);
        var idx: usize = 0;
        for (rows) |row| for (t.key) |ki| {
            bindAt(stmt, idx, t.kinds[ki], row[ki]);
            idx += 1;
        };
        self.run(stmt);
        c.duckdb_destroy_prepare(&stmt);
    }

    fn flushAll(self: *Repl, ti: usize) void {
        const t = &self.tables[ti];
        if (t.pend_del.items.len == 0 and t.pend_ins.items.len == 0) return;
        self.leaveAppender();
        var start: usize = 0;
        while (start < t.pend_del.items.len) : (start += sql_batch_max) {
            const end = @min(start + sql_batch_max, t.pend_del.items.len);
            self.execDelete(t, t.pend_del.items[start..end]);
        }
        for (t.pend_del.items) |row| freeRow(row);
        t.pend_del.clearRetainingCapacity();
        for (t.pend_ins.items) |row| {
            self.appendRow(ti, row);
            freeRow(row);
        }
        t.pend_ins.clearRetainingCapacity();
        var it = t.ins_keys.keyIterator();
        while (it.next()) |k| gpa.free(@constCast(k.*));
        t.ins_keys.clearRetainingCapacity();
        self.leaveAppender();
    }

    fn applyInsert(self: *Repl, ti: usize, vals: []const pgo.Value) void {
        self.openGroup();
        self.countChange();
        if (self.tables[ti].writer == .appender) {
            self.appendRow(ti, vals);
            return;
        }
        self.queueInsert(ti, vals);
    }

    fn applyDelete(self: *Repl, ti: usize, key: []const pgo.Value) void {
        const t = &self.tables[ti];
        if (t.writer == .appender) {
            std.debug.print("thông điệp D chưa hỗ trợ: bảng {s} là append-only\n", .{t.name});
            std.process.exit(1);
        }
        self.openGroup();
        self.countChange();
        self.queueDelete(ti, key);
    }

    fn applyDdl(self: *Repl, sql: []const u8) void {
        self.openGroup();
        for (self.tables, 0..) |_, ti| self.flushAll(ti);
        self.leaveAppender();
        self.exec(sql);
        for (self.tables) |*t| t.ready = false;
    }

    fn applyUpdate(self: *Repl, ti: usize, old_key: ?[]const pgo.Value, new: []const pgo.Value) void {
        const t = &self.tables[ti];
        if (t.writer == .appender) {
            std.debug.print("thông điệp U chưa hỗ trợ: bảng {s} là append-only\n", .{t.name});
            std.process.exit(1);
        }
        self.openGroup();
        self.countChange();
        if (old_key) |k| self.queueDelete(ti, k);
        self.queueDelete(ti, new);
        self.queueInsert(ti, new);
    }

    fn commitGroup(self: *Repl, end: u64) void {
        if (!self.group_open) return;
        for (self.tables, 0..) |_, ti| self.flushAll(ti);
        self.leaveAppender();
        var b: [96]u8 = undefined;
        const meta = std.fmt.bufPrint(&b, "UPDATE _meta SET lsn = {d}", .{end}) catch fail("sql");
        self.exec(meta);
        self.exec("COMMIT");
        dblock.unlock();
        self.durable = end;
        self.group_open = false;
        self.group_rows = 0;
        self.sendStatus(end, false);
    }

    fn commitSnapshot(self: *Repl, lsn: u64) void {
        self.leaveAppender();
        var b: [96]u8 = undefined;
        const meta = std.fmt.bufPrint(&b, "UPDATE _meta SET lsn = {d}", .{lsn}) catch fail("sql");
        self.exec(meta);
        self.exec("COMMIT");
        dblock.unlock();
        self.durable = lsn;
        self.group_open = false;
    }

    fn tupleEnd(d: []const u8, ncols: usize) ?usize {
        if (d.len < 2) return null;
        if (std.mem.readInt(u16, d[0..2], .big) != ncols) fail("số trường COPY không khớp");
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

    fn loadCopy(self: *Repl, sqlc: *c.PGconn, ti: usize, ncols: usize) void {
        const buf = gpa.alloc(pgo.Value, ncols) catch fail("hết bộ nhớ");
        var pending: std.ArrayList(u8) = .empty;
        var pos: usize = 0;
        var header = false;
        while (true) {
            var raw: [*c]u8 = null;
            const n = c.PQgetCopyData(sqlc, &raw, 0);
            if (n == -1) break;
            if (n < 0) fail(std.mem.span(c.PQerrorMessage(sqlc)));
            pending.appendSlice(gpa, raw[0..@intCast(n)]) catch fail("hết bộ nhớ");
            c.PQfreemem(raw);
            if (!header and pending.items.len >= 19) {
                if (!std.mem.eql(u8, pending.items[0..11], copy_magic)) fail("COPY không phải định dạng binary");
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
                    const l = tupleEnd(d, ncols) orelse break;
                    fillCopy(d, buf);
                    self.appendRow(ti, buf);
                    pos += l;
                }
            }
            const rem = pending.items.len - pos;
            std.mem.copyForwards(u8, pending.items[0..rem], pending.items[pos..]);
            pending.shrinkRetainingCapacity(rem);
            pos = 0;
        }
    }

    fn sendStatus(self: *Repl, lsn: u64, reply: bool) void {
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
        if (c.PQputCopyData(self.pg, &msg, msg.len) != 1) fail("không gửi được feedback");
        if (c.PQflush(self.pg) != 0) fail("không flush được feedback");
    }

    fn handle(self: *Repl, raw: []const u8) void {
        if (raw.len == 0) return;
        if (raw[0] == 'k') {
            if (raw.len >= 18 and raw[17] == 1) self.sendStatus(self.durable, false);
            return;
        }
        if (raw[0] != 'w' or raw.len < 25) fail("gói WAL không hợp lệ");
        _ = self.arena.reset(.retain_capacity);
        const msg = pgo.parse(self.arena.allocator(), raw[25..]) catch fail("không giải mã được pgoutput");
        switch (msg) {
            .begin => self.in_txn = true,
            .commit => |cm| {
                self.in_txn = false;
                self.last_end = cm.end_lsn;
                if (self.group_rows >= self.group_max or cm.end_lsn >= self.endpos) self.commitGroup(cm.end_lsn);
                if (cm.end_lsn >= self.endpos) self.done = true;
            },
            .relation => |r| self.onRelation(r.oid, r.name, r.cols),
            .insert => |m| self.applyInsert(self.byOid(m.rel_oid), m.new),
            .update => |m| self.applyUpdate(self.byOid(m.rel_oid), m.key, m.new),
            .delete => |m| self.applyDelete(self.byOid(m.rel_oid), m.key),
            .logical_message => |m| {
                if (std.mem.eql(u8, m.prefix, "duck_ddl")) self.applyDdl(m.content);
            },
            .other => |k| {
                std.debug.print("thông điệp {c} chưa hỗ trợ\n", .{k});
                std.process.exit(1);
            },
        }
    }
};

pub fn parseLsn(s: []const u8) u64 {
    const i = std.mem.indexOfScalar(u8, s, '/') orelse fail("lsn sai định dạng");
    const hi = std.fmt.parseInt(u64, s[0..i], 16) catch fail("lsn sai");
    const lo = std.fmt.parseInt(u64, s[i + 1 ..], 16) catch fail("lsn sai");
    return (hi << 32) | lo;
}

fn lsnText(buf: []u8, lsn: u64) []const u8 {
    return std.fmt.bufPrint(buf, "{X}/{X}", .{ lsn >> 32, lsn & 0xffffffff }) catch unreachable;
}

fn loadColumns(sqlc: *c.PGconn, table: []const u8) []pgo.Column {
    const q = std.fmt.allocPrint(gpa, "SELECT a.attname::text, a.atttypid::int8, EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = a.attrelid AND i.indisprimary AND a.attnum = ANY (i.indkey::int2[])) FROM pg_attribute a WHERE a.attrelid = '{s}'::regclass AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum", .{table}) catch fail("hết bộ nhớ");
    const res = c.PQexec(sqlc, zstr(q).ptr) orelse fail("PQexec trả null");
    defer c.PQclear(res);
    pqCheck(res, c.PGRES_TUPLES_OK);
    const n: usize = @intCast(c.PQntuples(res));
    const cols = gpa.alloc(pgo.Column, n) catch fail("hết bộ nhớ");
    for (cols, 0..) |*col, i| {
        const ri: c_int = @intCast(i);
        const oid = std.fmt.parseInt(u32, cell(res, ri, 1), 10) catch fail("oid sai");
        col.* = .{
            .name = gpa.dupe(u8, cell(res, ri, 0)) catch fail("hết bộ nhớ"),
            .type_oid = oid,
            .is_key = cell(res, ri, 2)[0] == 't',
        };
    }
    return cols;
}

fn parseTables(spec: []const u8) []Table {
    var list: std.ArrayList(Table) = .empty;
    var it = std.mem.splitScalar(u8, spec, ',');
    while (it.next()) |item| {
        const colon = std.mem.indexOfScalar(u8, item, ':') orelse fail("tables phải có dạng tên:writer");
        const w = item[colon + 1 ..];
        const writer: Writer = if (std.mem.eql(u8, w, "appender")) .appender else if (std.mem.eql(u8, w, "sql")) .sql else fail("writer phải là appender hoặc sql");
        list.append(gpa, .{ .name = item[0..colon], .writer = writer }) catch fail("hết bộ nhớ");
    }
    if (list.items.len == 0) fail("tables trống");
    return list.items;
}

pub const Config = struct {
    conn: []const u8,
    slot: []const u8,
    pub_name: []const u8,
    tables_spec: []const u8,
    db_path: []const u8,
    group_max: u64,
    endpos: u64,
    sql_listen: ?[]const u8,
    token: ?[]const u8,
    should_stop: ?*const fn () bool = null,
};

pub fn run(cfg: Config) !void {
    dblock.init();
    const conn_s = cfg.conn;
    const slot = cfg.slot;
    const pub_name = cfg.pub_name;
    const tables_spec = cfg.tables_spec;
    const db_path = cfg.db_path;
    const group_max = cfg.group_max;
    const endpos = cfg.endpos;
    const sql_listen = cfg.sql_listen;
    var db: c.duckdb_database = undefined;
    if (c.duckdb_open(zstr(db_path).ptr, &db) != c.DuckDBSuccess) fail("không mở được file duckdb");
    var dbc: c.duckdb_connection = undefined;
    if (c.duckdb_connect(db, &dbc) != c.DuckDBSuccess) fail("không kết nối được duckdb");
    if (sql_listen) |listen| {
        const token = cfg.token orelse fail("sql= cần token");
        const colon = std.mem.lastIndexOfScalar(u8, listen, ':') orelse fail("sql= phải có dạng host:port");
        const port = std.fmt.parseInt(u16, listen[colon + 1 ..], 10) catch fail("cổng sql sai");
        sqlendpoint.start(.{ .host = listen[0..colon], .port = port, .token = token, .db = db });
    }
    var repl = Repl{
        .db = dbc,
        .tables = parseTables(tables_spec),
        .group_max = group_max,
        .endpos = endpos,
        .arena = std.heap.ArenaAllocator.init(gpa),
    };
    repl.exec("CREATE TABLE IF NOT EXISTS _meta(lsn BIGINT)");
    repl.exec("INSERT INTO _meta SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM _meta)");
    var meta_res: c.duckdb_result = undefined;
    if (c.duckdb_query(dbc, "SELECT lsn FROM _meta", &meta_res) != c.DuckDBSuccess) fail("không đọc được _meta");
    var start_lsn: u64 = @intCast(c.duckdb_value_int64(&meta_res, 0, 0));
    c.duckdb_destroy_result(&meta_res);

    const sqlc = c.PQconnectdb(zstr(conn_s).ptr) orelse fail("PQconnectdb trả null");
    if (c.PQstatus(sqlc) != c.CONNECTION_OK) fail(std.mem.span(c.PQerrorMessage(sqlc)));
    const pg = c.PQconnectdb(zstr(try std.fmt.allocPrint(gpa, "{s} replication=database", .{conn_s})).ptr) orelse fail("PQconnectdb trả null");
    if (c.PQstatus(pg) != c.CONNECTION_OK) fail(std.mem.span(c.PQerrorMessage(pg)));
    repl.pg = pg;

    if (start_lsn == 0) {
        pqRun(sqlc, try std.fmt.allocPrint(gpa, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{s}'", .{slot}), c.PGRES_TUPLES_OK);
        const cres = c.PQexec(pg, zstr(try std.fmt.allocPrint(gpa, "CREATE_REPLICATION_SLOT {s} LOGICAL pgoutput EXPORT_SNAPSHOT", .{slot})).ptr) orelse fail("PQexec trả null");
        pqCheck(cres, c.PGRES_TUPLES_OK);
        const consistent = gpa.dupe(u8, cell(cres, 0, 1)) catch fail("hết bộ nhớ");
        const snap = gpa.dupe(u8, cell(cres, 0, 2)) catch fail("hết bộ nhớ");
        c.PQclear(cres);

        var ncols = gpa.alloc(usize, repl.tables.len) catch fail("hết bộ nhớ");
        for (repl.tables, 0..) |t, ti| {
            const cols = loadColumns(sqlc, t.name);
            ncols[ti] = cols.len;
            repl.setupTable(ti, cols);
        }
        const t0 = nowMs();
        pqRun(sqlc, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", c.PGRES_COMMAND_OK);
        pqRun(sqlc, try std.fmt.allocPrint(gpa, "SET TRANSACTION SNAPSHOT '{s}'", .{snap}), c.PGRES_COMMAND_OK);
        repl.openGroup();
        for (repl.tables, 0..) |t, ti| {
            const cp = c.PQexec(sqlc, zstr(try std.fmt.allocPrint(gpa, "COPY (SELECT * FROM \"{s}\") TO STDOUT (FORMAT binary)", .{t.name})).ptr) orelse fail("PQexec trả null");
            pqCheck(cp, c.PGRES_COPY_OUT);
            c.PQclear(cp);
            repl.loadCopy(sqlc, ti, ncols[ti]);
        }
        pqRun(sqlc, "COMMIT", c.PGRES_COMMAND_OK);
        const snap_lsn = parseLsn(consistent);
        repl.commitSnapshot(snap_lsn);
        const secs = @as(f64, @floatFromInt(nowMs() - t0)) / 1000.0;
        std.debug.print("snapshot: {d} dòng, {d:.3}s, {d:.0} dòng/s, từ {s}\n", .{ repl.total_rows, secs, @as(f64, @floatFromInt(repl.total_rows)) / secs, consistent });
        start_lsn = snap_lsn;
    } else {
        const cres = c.PQexec(pg, zstr(try std.fmt.allocPrint(gpa, "CREATE_REPLICATION_SLOT {s} LOGICAL pgoutput", .{slot})).ptr) orelse fail("PQexec trả null");
        if (c.PQresultStatus(cres) != c.PGRES_TUPLES_OK) {
            const msg = std.mem.span(c.PQresultErrorMessage(cres));
            if (std.mem.indexOf(u8, msg, "already exists") == null) fail(msg);
        }
        c.PQclear(cres);
    }

    if (start_lsn >= endpos) {
        std.debug.print("đã đạt endpos, không có gì để stream\n", .{});
        return;
    }

    var lb: [32]u8 = undefined;
    const start_sql = try std.fmt.allocPrint(gpa, "START_REPLICATION SLOT {s} LOGICAL {s} (proto_version '1', publication_names '{s}', binary 'true', messages 'true')", .{ slot, lsnText(&lb, start_lsn), pub_name });
    const sres = c.PQexec(pg, zstr(start_sql).ptr) orelse fail("PQexec trả null");
    pqCheck(sres, c.PGRES_COPY_BOTH);
    c.PQclear(sres);
    repl.durable = start_lsn;

    const t0 = nowMs();
    const rows_before = repl.total_rows;
    while (!repl.done) {
        if (cfg.should_stop) |stop| if (stop()) break;
        var buf: [*c]u8 = null;
        const n = c.PQgetCopyData(pg, &buf, 1);
        if (n == 0) {
            if (repl.group_open and !repl.in_txn) repl.commitGroup(repl.last_end);
            if (c.PQconsumeInput(pg) == 0) fail(std.mem.span(c.PQerrorMessage(pg)));
            var pfd = c.struct_pollfd{ .fd = c.PQsocket(pg), .events = c.POLLIN, .revents = 0 };
            _ = c.poll(&pfd, 1, 50);
            continue;
        }
        if (n == -1) break;
        if (n < 0) fail("kết nối replication bị lỗi");
        if (cfg.should_stop) |stop| if (stop()) break;
        defer c.PQfreemem(buf);
        repl.handle(buf[0..@intCast(n)]);
    }
    if (repl.group_open) repl.commitGroup(repl.last_end);
    const streamed = repl.total_rows - rows_before;
    const secs = @as(f64, @floatFromInt(nowMs() - t0)) / 1000.0;
    std.debug.print("stream: {d} dòng, {d:.3}s, {d:.0} dòng/s, lsn bền={X}/{X}\n", .{
        streamed, secs, @as(f64, @floatFromInt(streamed)) / secs, repl.durable >> 32, repl.durable & 0xffffffff,
    });
}
