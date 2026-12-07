const std = @import("std");
const pgtext = @import("pgtext.zig");
const c = @import("c");
const wire = @import("client/wire.zig");
const append_mod = @import("append.zig");
const Allocator = std.mem.Allocator;

const stage_name = "__duck_stage";
pub const io_timeout_s: c_long = 5;

fn isRead(req: *const wire.Request) bool {
    if (req.op == wire.op_stream) return true;
    if (req.op != wire.op_query) return false;
    const reads = [_][]const u8{ "SELECT", "WITH", "SET search_path", "SHOW" };
    for (reads) |prefix| if (std.mem.startsWith(u8, req.sql, prefix)) return true;
    return false;
}

const Mutex = struct {
    m: c.pthread_mutex_t = undefined,
    fn init(self: *Mutex) void {
        _ = c.pthread_mutex_init(&self.m, null);
    }
    fn deinit(self: *Mutex) void {
        _ = c.pthread_mutex_destroy(&self.m);
    }
    fn lock(self: *Mutex) void {
        _ = c.pthread_mutex_lock(&self.m);
    }
    fn unlock(self: *Mutex) void {
        _ = c.pthread_mutex_unlock(&self.m);
    }
};

/// Một DuckDB, nhiều kết nối: một kết nối ghi (mọi lệnh ghi và transaction, bảo vệ bằng `wmu`),
/// mỗi request đọc dùng kết nối riêng nên không chờ transaction ghi và không xếp hàng.
pub const Server = struct {
    gpa: Allocator,
    in_txn: bool = false,
    db: c.duckdb_database = null,
    wconn: c.duckdb_connection = null,
    wmu: Mutex = .{},
    token: []const u8,
    active: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),

    pub fn open(gpa: Allocator, path: [:0]const u8, token: []const u8) !Server {
        var s = Server{ .gpa = gpa, .token = token };
        errdefer s.close();
        if (c.duckdb_open(path.ptr, &s.db) != c.DuckDBSuccess) return error.OpenFailed;
        if (c.duckdb_connect(s.db, &s.wconn) != c.DuckDBSuccess) return error.OpenFailed;
        s.wmu.init();
        return s;
    }

    pub fn close(self: *Server) void {
        if (self.wconn != null) c.duckdb_disconnect(&self.wconn);
        if (self.db != null) c.duckdb_close(&self.db);
        self.wmu.deinit();
    }

    fn readerConn(self: *Server) ?c.duckdb_connection {
        var conn: c.duckdb_connection = null;
        if (c.duckdb_connect(self.db, &conn) != c.DuckDBSuccess) return null;
        return conn;
    }

    fn respond(self: *Server, fd: c_int, list: *std.ArrayList(u8)) void {
        _ = self;
        wire.writeAll(fd, list.items) catch {};
    }

    pub fn handle(self: *Server, fd: c_int) void {
        var req = wire.readRequest(self.gpa, fd) catch return;
        defer req.deinit();
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(self.gpa);

        if (!std.mem.eql(u8, req.token, self.token)) {
            wire.encodeErr(self.gpa, &out, "không được phép: token sai") catch return;
            return self.respond(fd, &out);
        }
        if (req.op == wire.op_stream) {
            const conn = self.readerConn() orelse return sendStreamErr(fd, "không mở được kết nối đọc");
            defer { var cc = conn; c.duckdb_disconnect(&cc); }
            return stream(fd, &req, conn, self.gpa);
        }
        if (wire.isAppendStreamOp(req.op)) return self.appendStream(fd, &req);
        if (req.op == wire.op_append or req.op == wire.op_append_upsert) {
            self.wmu.lock();
            defer self.wmu.unlock();
            return self.append(fd, &req);
        }
        if (req.op == wire.op_txn) {
            self.wmu.lock();
            defer self.wmu.unlock();
            return self.txn(fd, &req);
        }
        if (isRead(&req)) {
            const conn = self.readerConn() orelse {
                wire.encodeErr(self.gpa, &out, "không mở được kết nối đọc") catch return;
                return self.respond(fd, &out);
            };
            defer { var cc = conn; c.duckdb_disconnect(&cc); }
            return self.runQuery(fd, conn, &req, false);
        }
        self.wmu.lock();
        defer self.wmu.unlock();
        self.runQuery(fd, self.wconn, &req, true);
    }

    fn runQuery(self: *Server, fd: c_int, conn: c.duckdb_connection, req: *wire.Request, track: bool) void {
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(self.gpa);
        const z = self.gpa.dupeSentinel(u8, req.sql, 0) catch return;
        defer self.gpa.free(z);
        var r: c.duckdb_result = std.mem.zeroes(c.duckdb_result);
        defer c.duckdb_destroy_result(&r);
        const query_ok = c.duckdb_query(conn, z.ptr, &r) == c.DuckDBSuccess;
        if (track) self.trackTxn(req.sql, query_ok);
        if (!query_ok) {
            const m = c.duckdb_result_error(&r);
            wire.encodeErr(self.gpa, &out, if (m != null) std.mem.span(m) else "lỗi không rõ") catch return;
            return self.respond(fd, &out);
        }
        const ncols: usize = @intCast(c.duckdb_column_count(&r));
        const nrows: usize = @intCast(c.duckdb_row_count(&r));
        const total = ncols * nrows;
        const cells = self.gpa.alloc(?[*:0]u8, total) catch return;
        defer self.gpa.free(cells);
        defer for (cells) |cell| if (cell) |p| c.duckdb_free(p);
        for (cells, 0..) |*slot, i| {
            const col = i % ncols;
            const row = i / ncols;
            if (c.duckdb_value_is_null(&r, @intCast(col), @intCast(row))) {
                slot.* = null;
            } else {
                slot.* = c.duckdb_value_varchar(&r, @intCast(col), @intCast(row));
            }
        }
        const view = CellView{ .cells = cells };
        wire.encodeOk(self.gpa, &out, ncols, nrows, view) catch return;
        self.respond(fd, &out);
    }

    fn wexec(self: *Server, fd: c_int, sql: []const u8) bool {
        const z = self.gpa.dupeSentinel(u8, sql, 0) catch return false;
        defer self.gpa.free(z);
        var r: c.duckdb_result = std.mem.zeroes(c.duckdb_result);
        defer c.duckdb_destroy_result(&r);
        const ok = c.duckdb_query(self.wconn, z.ptr, &r) == c.DuckDBSuccess;
        self.trackTxn(sql, ok);
        if (ok) return true;
        const m = c.duckdb_result_error(&r);
        sendStreamErr(fd, if (m != null) std.mem.span(m) else "lỗi không rõ");
        return false;
    }

    fn wscalar(self: *Server, sql: []const u8, col: usize) ?[]u8 {
        const z = self.gpa.dupeSentinel(u8, sql, 0) catch return null;
        defer self.gpa.free(z);
        var r: c.duckdb_result = std.mem.zeroes(c.duckdb_result);
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(self.wconn, z.ptr, &r) != c.DuckDBSuccess) return null;
        if (c.duckdb_row_count(&r) == 0) return self.gpa.alloc(u8, 0) catch null;
        if (c.duckdb_value_is_null(&r, @intCast(col), 0)) return self.gpa.alloc(u8, 0) catch null;
        const p = c.duckdb_value_varchar(&r, @intCast(col), 0) orelse return null;
        defer c.duckdb_free(p);
        return self.gpa.dupe(u8, std.mem.span(p)) catch null;
    }

    fn validIdent(s: []const u8) bool {
        if (s.len == 0) return false;
        for (s) |ch| if (!(std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '.')) return false;
        return true;
    }

    fn validSid(s: []const u8) bool {
        for (s) |ch| if (!(std.ascii.isAlphanumeric(ch) or ch == '-')) return false;
        return true;
    }

    fn txn(self: *Server, fd: c_int, req: *wire.Request) void {
        var parts: [4][]const u8 = undefined;
        var n: usize = 0;
        var it = std.mem.splitScalar(u8, req.sql, 0);
        while (it.next()) |p| {
            if (n == parts.len) return sendStreamErr(fd, "lệnh điều khiển không hợp lệ");
            parts[n] = p;
            n += 1;
        }
        if (n == 0 or parts[0].len != 1) return sendStreamErr(fd, "lệnh điều khiển không hợp lệ");
        switch (parts[0][0]) {
            'P' => wire.writeFrame(fd, wire.frame_end, "") catch {},
            'S' => {
                if (n != 4) return sendStreamErr(fd, "lệnh ghi offset thiếu tham số");
                const lsn = std.fmt.parseInt(u64, parts[1], 10) catch return sendStreamErr(fd, "lsn không hợp lệ");
                if (!validIdent(parts[2]) or !validSid(parts[3])) return sendStreamErr(fd, "tên bảng hoặc stream_id không hợp lệ");
                const upd = std.fmt.allocPrint(self.gpa, "UPDATE {s} SET lsn = {d}, stream_id = '{s}'", .{ parts[2], lsn, parts[3] }) catch return;
                defer self.gpa.free(upd);
                if (!self.wexec(fd, upd)) return;
                wire.writeFrame(fd, wire.frame_end, "") catch {};
            },
            'I' => {
                if (n != 2 or !validIdent(parts[1])) return sendStreamErr(fd, "tên bảng offset không hợp lệ");
                const create = std.fmt.allocPrint(self.gpa, "CREATE TABLE IF NOT EXISTS {s}(lsn UBIGINT, stream_id VARCHAR)", .{parts[1]}) catch return;
                defer self.gpa.free(create);
                if (!self.wexec(fd, create)) return;
                const cnt_sql = std.fmt.allocPrint(self.gpa, "SELECT count(*)::VARCHAR FROM {s}", .{parts[1]}) catch return;
                defer self.gpa.free(cnt_sql);
                const cnt = self.wscalar(cnt_sql, 0) orelse return sendStreamErr(fd, "không đếm được offset");
                defer self.gpa.free(cnt);
                if (std.mem.eql(u8, cnt, "0")) {
                    const ins = std.fmt.allocPrint(self.gpa, "INSERT INTO {s} VALUES (0, '')", .{parts[1]}) catch return;
                    defer self.gpa.free(ins);
                    if (!self.wexec(fd, ins)) return;
                }
                wire.writeFrame(fd, wire.frame_end, "") catch {};
            },
            'O' => {
                if (n != 2 or !validIdent(parts[1])) return sendStreamErr(fd, "tên bảng offset không hợp lệ");
                const q = std.fmt.allocPrint(self.gpa, "SELECT lsn::VARCHAR, stream_id FROM {s} LIMIT 1", .{parts[1]}) catch return;
                defer self.gpa.free(q);
                const lsn = self.wscalar(q, 0) orelse return sendStreamErr(fd, "không đọc được offset");
                defer self.gpa.free(lsn);
                const sid = self.wscalar(q, 1) orelse return sendStreamErr(fd, "không đọc được offset");
                defer self.gpa.free(sid);
                var out: std.ArrayList(u8) = .empty;
                defer out.deinit(self.gpa);
                if (lsn.len > 0) {
                    out.appendSlice(self.gpa, lsn) catch return;
                    out.append(self.gpa, 0) catch return;
                    out.appendSlice(self.gpa, sid) catch return;
                }
                wire.writeFrame(fd, wire.frame_end, out.items) catch {};
            },
            else => sendStreamErr(fd, "lệnh điều khiển không hợp lệ"),
        }
    }

    fn trackTxn(self: *Server, sql: []const u8, ok: bool) void {
        if (std.mem.eql(u8, sql, "BEGIN")) {
            if (ok) self.in_txn = true;
        } else if (std.mem.eql(u8, sql, "COMMIT") or std.mem.eql(u8, sql, "ROLLBACK")) {
            self.in_txn = false;
        }
    }

    fn sendStreamErr(fd: c_int, msg: []const u8) void {
        wire.writeFrame(fd, wire.frame_err, msg[0..@min(msg.len, 4096)]) catch {};
    }

    fn stream(fd: c_int, req: *wire.Request, conn: c.duckdb_connection, gpa: Allocator) void {
        const z = gpa.dupeSentinel(u8, req.sql, 0) catch return;
        defer gpa.free(z);
        var r: c.duckdb_result = std.mem.zeroes(c.duckdb_result);
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) {
            const m = c.duckdb_result_error(&r);
            return sendStreamErr(fd, if (m != null) std.mem.span(m) else "lỗi không rõ");
        }
        const ncols: usize = @intCast(c.duckdb_column_count(&r));
        const nrows: usize = @intCast(c.duckdb_row_count(&r));
        if (ncols != req.oids.len) return sendStreamErr(fd, "số cột không khớp với kế hoạch của Postgres");
        var batch: std.ArrayList(u8) = .empty;
        defer batch.deinit(gpa);
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(gpa);
        var row: usize = 0;
        while (row < nrows) : (row += 1) {
            body.clearRetainingCapacity();
            wire.appendU16(&body, gpa, @intCast(ncols)) catch return;
            for (0..ncols) |col| {
                if (c.duckdb_value_is_null(&r, @intCast(col), @intCast(row))) {
                    wire.appendU32(&body, gpa, std.math.maxInt(u32)) catch return;
                    continue;
                }
                const p = c.duckdb_value_varchar(&r, @intCast(col), @intCast(row)) orelse {
                    wire.appendU32(&body, gpa, std.math.maxInt(u32)) catch return;
                    continue;
                };
                defer c.duckdb_free(p);
                var text: []const u8 = std.mem.span(p);
                if (req.oids[col] == wire.oid_bool) text = if (std.mem.eql(u8, text, "true")) "t" else "f";
                wire.appendU32(&body, gpa, @intCast(text.len)) catch return;
                body.appendSlice(gpa, text) catch return;
            }
            wire.appendU32(&batch, gpa, @intCast(body.items.len)) catch return;
            batch.appendSlice(gpa, body.items) catch return;
            if (batch.items.len >= wire.stream_batch_bytes) {
                wire.writeFrame(fd, wire.frame_batch, batch.items) catch return;
                batch.clearRetainingCapacity();
            }
        }
        if (batch.items.len > 0) wire.writeFrame(fd, wire.frame_batch, batch.items) catch return;
        var total: [8]u8 = undefined;
        std.mem.writeInt(u64, &total, @intCast(nrows), .big);
        wire.writeFrame(fd, wire.frame_end, &total) catch {};
    }


    fn appendFail(fd: c_int, app: *c.duckdb_appender, fallback: []const u8) void {
        var buf: [4096]u8 = undefined;
        const m = c.duckdb_appender_error(app.*);
        const src = if (m != null) std.mem.span(m) else fallback;
        const n = @min(src.len, buf.len);
        @memcpy(buf[0..n], src[0..n]);
        _ = c.duckdb_appender_destroy(app);
        sendStreamErr(fd, buf[0..n]);
    }

    fn quoteIdent(gpa: Allocator, s: []const u8) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(gpa);
        try out.append(gpa, '"');
        for (s) |ch| {
            if (ch == '"') try out.append(gpa, '"');
            try out.append(gpa, ch);
        }
        try out.append(gpa, '"');
        return out.toOwnedSlice(gpa);
    }

    fn execOrFail(self: *Server, fd: c_int, sql: []const u8) bool {
        const z = self.gpa.dupeSentinel(u8, sql, 0) catch return false;
        defer self.gpa.free(z);
        var r: c.duckdb_result = std.mem.zeroes(c.duckdb_result);
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(self.wconn, z.ptr, &r) == c.DuckDBSuccess) return true;
        const m = c.duckdb_result_error(&r);
        sendStreamErr(fd, if (m != null) std.mem.span(m) else "lỗi không rõ");
        return false;
    }

    fn failAppend(fd: c_int, app: *c.duckdb_appender, msg: []const u8) bool {
        appendFail(fd, app, msg);
        return false;
    }

    fn writeArray(fd: c_int, app: *c.duckdb_appender, list_type: c.duckdb_logical_type, arena: *std.heap.ArenaAllocator, cell: []const u8) bool {
        _ = arena.reset(.retain_capacity);
        const aa = arena.allocator();
        var elems: std.ArrayList(?[]const u8) = .empty;
        pgtext.parseText(aa, cell, &elems) catch return failAppend(fd, app, "mảng không hợp lệ");
        const dvals = aa.alloc(c.duckdb_value, elems.items.len) catch return false;
        for (elems.items, dvals) |e, *d| {
            d.* = if (e) |t| c.duckdb_create_varchar_length(t.ptr, t.len) else c.duckdb_create_null_value();
        }
        const lv = c.duckdb_create_list_value(list_type, dvals.ptr, @intCast(dvals.len));
        for (dvals) |*v| c.duckdb_destroy_value(v);
        var lv_mut = lv;
        const ok = c.duckdb_append_value(app.*, lv) == c.DuckDBSuccess;
        c.duckdb_destroy_value(&lv_mut);
        return ok or failAppend(fd, app, "append");
    }

    /// Ghi mọi dòng của khối vào appender. Khi lỗi, đã gửi lỗi cho client và hủy appender.
    fn writeRows(self: *Server, fd: c_int, app: *c.duckdb_appender, rows: *wire.Block) bool {
        var list_type: c.duckdb_logical_type = c.duckdb_create_logical_type(c.DUCKDB_TYPE_VARCHAR);
        defer c.duckdb_destroy_logical_type(&list_type);
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        for (0..rows.nrows) |r| {
            if (c.duckdb_appender_begin_row(app.*) != c.DuckDBSuccess) return failAppend(fd, app, "append");
            for (0..rows.ncols) |col| {
                const cell = rows.at(col, r);
                if (cell == null) {
                    if (c.duckdb_append_null(app.*) != c.DuckDBSuccess) return failAppend(fd, app, "append");
                    continue;
                }
                if (rows.kinds[col] == append_mod.kind_text_array) {
                    if (!writeArray(fd, app, list_type, &arena, cell.?)) return false;
                } else if (c.duckdb_append_varchar_length(app.*, cell.?.ptr, cell.?.len) != c.DuckDBSuccess) {
                    return failAppend(fd, app, "append");
                }
            }
            if (c.duckdb_appender_end_row(app.*) != c.DuckDBSuccess) return failAppend(fd, app, "append");
        }
        return true;
    }

    /// Kiểm tra số cột, ghi dòng, flush rồi hủy appender. Khi lỗi, đã gửi lỗi cho client.
    fn fillAndFlush(self: *Server, fd: c_int, app: *c.duckdb_appender, rows: *wire.Block) bool {
        if (rows.ncols != @as(usize, @intCast(c.duckdb_appender_column_count(app.*)))) {
            return failAppend(fd, app, "số cột không khớp với bảng");
        }
        if (!self.writeRows(fd, app, rows)) return false;
        if (c.duckdb_appender_flush(app.*) != c.DuckDBSuccess) return failAppend(fd, app, "flush");
        _ = c.duckdb_appender_destroy(app);
        return true;
    }

    fn sendTotal(fd: c_int, n: usize) void {
        var total: [8]u8 = undefined;
        std.mem.writeInt(u64, &total, @intCast(n), .big);
        wire.writeFrame(fd, wire.frame_end, &total) catch {};
    }

    fn appendDirect(self: *Server, fd: c_int, rows: *wire.Block, schema: []const u8, table: []const u8) void {
        const zs = self.gpa.dupeSentinel(u8, schema, 0) catch return;
        defer self.gpa.free(zs);
        const zt = self.gpa.dupeSentinel(u8, table, 0) catch return;
        defer self.gpa.free(zt);
        var app: c.duckdb_appender = null;
        if (c.duckdb_appender_create(self.wconn, zs.ptr, zt.ptr, &app) != c.DuckDBSuccess) {
            return appendFail(fd, &app, "không mở được appender");
        }
        if (!self.fillAndFlush(fd, &app, rows)) return;
        sendTotal(fd, rows.nrows);
    }

    /// Upsert: ghi vào bảng tạm rồi `INSERT OR REPLACE` vào bảng đích trong một lệnh.
    fn appendUpsert(self: *Server, fd: c_int, rows: *wire.Block, schema: []const u8, table: []const u8) void {
        const qschema = quoteIdent(self.gpa, schema) catch return;
        defer self.gpa.free(qschema);
        const qtable = quoteIdent(self.gpa, table) catch return;
        defer self.gpa.free(qtable);
        const target = std.fmt.allocPrint(self.gpa, "{s}.{s}", .{ qschema, qtable }) catch return;
        defer self.gpa.free(target);
        const stage_sql = std.fmt.allocPrint(self.gpa, "CREATE OR REPLACE TEMP TABLE {s} AS SELECT * FROM {s} LIMIT 0", .{ stage_name, target }) catch return;
        defer self.gpa.free(stage_sql);
        if (!self.execOrFail(fd, stage_sql)) return;
        var app: c.duckdb_appender = null;
        if (c.duckdb_appender_create(self.wconn, null, stage_name, &app) != c.DuckDBSuccess) {
            return appendFail(fd, &app, "không mở được appender");
        }
        if (!self.fillAndFlush(fd, &app, rows)) return;
        const ins = std.fmt.allocPrint(self.gpa, "INSERT OR REPLACE INTO {s} SELECT * FROM {s}", .{ target, stage_name }) catch return;
        defer self.gpa.free(ins);
        if (!self.execOrFail(fd, ins)) return;
        if (!self.execOrFail(fd, "DROP TABLE IF EXISTS " ++ stage_name)) return;
        sendTotal(fd, rows.nrows);
    }

    fn append(self: *Server, fd: c_int, req: *wire.Request) void {
        const rows = &(req.block orelse return sendStreamErr(fd, "thiếu dòng để append"));
        const sep = std.mem.indexOfScalar(u8, req.sql, 0) orelse return sendStreamErr(fd, "tên bảng không hợp lệ");
        const schema = req.sql[0..sep];
        const table = req.sql[sep + 1 ..];
        if (req.op == wire.op_append_upsert) return self.appendUpsert(fd, rows, schema, table);
        self.appendDirect(fd, rows, schema, table);
    }


    /// Append theo luồng: header rồi nhiều frame `R` (mỗi frame một chunk dòng), kết thúc bằng `C`.
    /// Mỗi chunk được ghi vào appender ngay khi nhận nên node không giữ cả lô trong bộ nhớ.
    fn appendStream(self: *Server, fd: c_int, req: *wire.Request) void {
        self.wmu.lock();
        defer self.wmu.unlock();
        const sep = std.mem.indexOfScalar(u8, req.sql, 0) orelse return sendStreamErr(fd, "tên bảng không hợp lệ");
        const schema = req.sql[0..sep];
        const table = req.sql[sep + 1 ..];
        const upsert = req.op == wire.op_append_stream_upsert;
        const ncols = req.stream_ncols;
        const kinds = req.stream_kinds;
        const qschema = quoteIdent(self.gpa, schema) catch return;
        defer self.gpa.free(qschema);
        const qtable = quoteIdent(self.gpa, table) catch return;
        defer self.gpa.free(qtable);
        const target = std.fmt.allocPrint(self.gpa, "{s}.{s}", .{ qschema, qtable }) catch return;
        defer self.gpa.free(target);
        var app: c.duckdb_appender = null;
        if (upsert) {
            const stage_sql = std.fmt.allocPrint(self.gpa, "CREATE OR REPLACE TEMP TABLE {s} AS SELECT * FROM {s} LIMIT 0", .{ stage_name, target }) catch return;
            defer self.gpa.free(stage_sql);
            if (!self.execOrFail(fd, stage_sql)) return;
            if (c.duckdb_appender_create(self.wconn, null, stage_name, &app) != c.DuckDBSuccess) return appendFail(fd, &app, "không mở được appender");
        } else {
            const zs = self.gpa.dupeSentinel(u8, schema, 0) catch return;
            defer self.gpa.free(zs);
            const zt = self.gpa.dupeSentinel(u8, table, 0) catch return;
            defer self.gpa.free(zt);
            if (c.duckdb_appender_create(self.wconn, zs.ptr, zt.ptr, &app) != c.DuckDBSuccess) return appendFail(fd, &app, "không mở được appender");
        }
        var total: usize = 0;
        while (true) {
            const f = wire.readFrame(self.gpa, fd) catch {
                _ = c.duckdb_appender_destroy(&app);
                return;
            };
            if (f.kind == wire.frame_end) {
                self.gpa.free(f.payload);
                break;
            }
            if (f.kind != wire.frame_rows) {
                self.gpa.free(f.payload);
                _ = c.duckdb_appender_destroy(&app);
                return sendStreamErr(fd, "frame không hợp lệ trong append stream");
            }
            // decodeRowsFrame nhận quyền sở hữu payload, kể cả khi lỗi.
            var block = wire.decodeRowsFrame(self.gpa, f.payload, ncols, kinds) catch {
                _ = c.duckdb_appender_destroy(&app);
                return sendStreamErr(fd, "chunk dòng không hợp lệ");
            };
            defer block.deinit();
            if (!self.writeRows(fd, &app, &block)) return;
            total += block.nrows;
        }
        if (c.duckdb_appender_flush(app) != c.DuckDBSuccess) return appendFail(fd, &app, "flush");
        _ = c.duckdb_appender_destroy(&app);
        if (upsert) {
            const ins = std.fmt.allocPrint(self.gpa, "INSERT OR REPLACE INTO {s} SELECT * FROM {s}", .{ target, stage_name }) catch return;
            defer self.gpa.free(ins);
            if (!self.execOrFail(fd, ins)) return;
            if (!self.execOrFail(fd, "DROP TABLE IF EXISTS " ++ stage_name)) return;
        }
        sendTotal(fd, total);
    }

    fn execLoop_removed() void {}

    pub fn serve(self: *Server, lfd: c_int, limit: ?usize) !void {
        var accepted: usize = 0;
        while (limit == null or accepted < limit.?) {
            const fd = c.accept(lfd, null, null);
            if (fd < 0) continue;
            accepted += 1;
            var tv = c.struct_timeval{ .tv_sec = io_timeout_s, .tv_usec = 0 };
            _ = c.setsockopt(fd, c.SOL_SOCKET, c.SO_RCVTIMEO, &tv, @sizeOf(c.struct_timeval));
            _ = self.active.fetchAdd(1, .acq_rel);
            const th = std.Thread.spawn(.{}, connThread, .{ self, fd }) catch {
                _ = self.active.fetchSub(1, .acq_rel);
                _ = c.close(fd);
                continue;
            };
            th.detach();
        }
        while (self.active.load(.acquire) > 0) _ = c.usleep(1000);
    }
};

fn connThread(srv: *Server, fd: c_int) void {
    defer {
        _ = c.close(fd);
        _ = srv.active.fetchSub(1, .acq_rel);
    }
    srv.handle(fd);
}

const CellView = struct {
    cells: []const ?[*:0]u8,
    pub fn at(self: CellView, i: usize) ?[]const u8 {
        const p = self.cells[i] orelse return null;
        return std.mem.span(p);
    }
};

pub fn listen(port: u16) !c_int {
    const fd = c.socket(c.AF_INET, c.SOCK_STREAM, 0);
    if (fd < 0) return error.ListenFailed;
    errdefer _ = c.close(fd);
    var one: c_int = 1;
    _ = c.setsockopt(fd, c.SOL_SOCKET, c.SO_REUSEADDR, &one, @sizeOf(c_int));
    var addr = std.mem.zeroes(c.struct_sockaddr_in);
    addr.sin_family = c.AF_INET;
    addr.sin_port = std.mem.nativeToBig(u16, port);
    addr.sin_addr.s_addr = std.mem.nativeToBig(u32, 0x7f000001);
    if (c.bind(fd, @ptrCast(&addr), @sizeOf(c.struct_sockaddr_in)) != 0) return error.ListenFailed;
    if (c.listen(fd, 64) != 0) return error.ListenFailed;
    return fd;
}

test "máy chủ trả kết quả SQL, từ chối token sai" {
    const gpa = std.testing.allocator;
    var srv = try Server.open(gpa, ":memory:", "tok");
    defer srv.close();
    var fds: [2]c_int = undefined;
    try std.testing.expect(c.socketpair(c.AF_UNIX, c.SOCK_STREAM, 0, &fds) == 0);
    defer _ = c.close(fds[0]);
    defer _ = c.close(fds[1]);

    var req: std.ArrayList(u8) = .empty;
    defer req.deinit(gpa);
    try wire.encodeRequest(gpa, &req, "tok", "CREATE TABLE t(a INT, b VARCHAR); INSERT INTO t VALUES (1,'x'),(2,NULL); SELECT a, b FROM t ORDER BY a");
    try wire.writeAll(fds[0], req.items);
    srv.handle(fds[1]);

    var resp = try wire.readResponse(gpa, fds[0]);
    defer switch (resp) {
        .rows => |*r| r.deinit(),
        .err => |m| gpa.free(m),
    };
    const rows = switch (resp) {
        .rows => |r| r,
        .err => return error.RemoteFailed,
    };
    try std.testing.expectEqual(@as(usize, 2), rows.nrows);
    try std.testing.expectEqualStrings("1", rows.at(0, 0).?);
    try std.testing.expectEqualStrings("x", rows.at(1, 0).?);
    try std.testing.expect(rows.at(1, 1) == null);
}

test "token sai bị từ chối" {
    const gpa = std.testing.allocator;
    var srv = try Server.open(gpa, ":memory:", "tok");
    defer srv.close();
    var fds: [2]c_int = undefined;
    try std.testing.expect(c.socketpair(c.AF_UNIX, c.SOCK_STREAM, 0, &fds) == 0);
    defer _ = c.close(fds[0]);
    defer _ = c.close(fds[1]);
    var req: std.ArrayList(u8) = .empty;
    defer req.deinit(gpa);
    try wire.encodeRequest(gpa, &req, "sai", "SELECT 1");
    try wire.writeAll(fds[0], req.items);
    srv.handle(fds[1]);
    var resp = try wire.readResponse(gpa, fds[0]);
    defer switch (resp) {
        .rows => |*r| r.deinit(),
        .err => |m| gpa.free(m),
    };
    try std.testing.expect(std.mem.indexOf(u8, resp.err, "token") != null);
}

const Client = struct {
    port: u16,
    id: usize,
    ok: bool = false,

    fn run(self: *Client) void {
        const gpa = std.heap.c_allocator;
        const fd = wire.connectTcp(.{ 127, 0, 0, 1 }, self.port) catch return;
        defer _ = c.close(fd);
        var sql_buf: [128]u8 = undefined;
        const sql = std.fmt.bufPrint(&sql_buf, "INSERT INTO t VALUES ({d})", .{self.id}) catch return;
        var req: std.ArrayList(u8) = .empty;
        defer req.deinit(gpa);
        wire.encodeRequest(gpa, &req, "tok", sql) catch return;
        wire.writeAll(fd, req.items) catch return;
        var resp = wire.readResponse(gpa, fd) catch return;
        defer switch (resp) {
            .rows => |*r| r.deinit(),
            .err => |m| gpa.free(m),
        };
        self.ok = switch (resp) {
            .rows => true,
            .err => false,
        };
    }
};

fn serveThread(srv: *Server, lfd: c_int, n: usize) void {
    srv.serve(lfd, n) catch {};
}

test "nhiều client đồng thời, mọi request đều được thực thi qua một hàng đợi" {
    const gpa = std.testing.allocator;
    var srv = try Server.open(gpa, ":memory:", "tok");
    defer srv.close();
    var setup: std.ArrayList(u8) = .empty;
    defer setup.deinit(gpa);
    const lfd = try listen(19503);
    defer _ = c.close(lfd);
    const n = 24;
    const th = try std.Thread.spawn(.{}, serveThread, .{ &srv, lfd, @as(usize, n) });

    const seed = try wire.connectTcp(.{ 127, 0, 0, 1 }, 19503);
    try wire.encodeRequest(gpa, &setup, "tok", "CREATE TABLE t(id INT)");
    try wire.writeAll(seed, setup.items);
    var seed_resp = try wire.readResponse(gpa, seed);
    _ = c.close(seed);
    switch (seed_resp) {
        .rows => |*r| r.deinit(),
        .err => |m| {
            gpa.free(m);
            return error.RemoteFailed;
        },
    }

    var clients: [n - 1]Client = undefined;
    var threads: [n - 1]std.Thread = undefined;
    for (&clients, 0..) |*cl, i| {
        cl.* = .{ .port = 19503, .id = i };
        threads[i] = try std.Thread.spawn(.{}, Client.run, .{cl});
    }
    for (&threads) |*t| t.join();
    th.join();

    for (clients) |cl| try std.testing.expect(cl.ok);
    var r: c.duckdb_result = std.mem.zeroes(c.duckdb_result);
    defer c.duckdb_destroy_result(&r);
    try std.testing.expect(c.duckdb_query(srv.wconn, "SELECT count(*) FROM t", &r) == c.DuckDBSuccess);
    const cnt = c.duckdb_value_varchar(&r, 0, 0);
    defer c.duckdb_free(cnt);
    try std.testing.expectEqualStrings("23", std.mem.span(cnt));
}

fn oneRequest(srv: *Server, bytes: []const u8) ![2]c_int {
    var fds: [2]c_int = undefined;
    if (c.socketpair(c.AF_UNIX, c.SOCK_STREAM, 0, &fds) != 0) return error.IoFailed;
    try wire.writeAll(fds[0], bytes);
    srv.handle(fds[1]);
    _ = c.close(fds[1]);
    return fds;
}

fn sqlCount(srv: *Server, gpa: Allocator, sql: []const u8) ![]u8 {
    var req: std.ArrayList(u8) = .empty;
    defer req.deinit(gpa);
    try wire.encodeRequest(gpa, &req, "tok", sql);
    const fds = try oneRequest(srv, req.items);
    defer _ = c.close(fds[0]);
    var resp = try wire.readResponse(gpa, fds[0]);
    switch (resp) {
        .rows => |*r| {
            defer r.deinit();
            return gpa.dupe(u8, r.at(0, 0) orelse "NULL");
        },
        .err => |m| {
            defer gpa.free(m);
            return error.RemoteFailed;
        },
    }
}

fn execSql(srv: *Server, gpa: Allocator, sql: []const u8) !void {
    var req: std.ArrayList(u8) = .empty;
    defer req.deinit(gpa);
    try wire.encodeRequest(gpa, &req, "tok", sql);
    const fds = try oneRequest(srv, req.items);
    defer _ = c.close(fds[0]);
    var resp = try wire.readResponse(gpa, fds[0]);
    switch (resp) {
        .rows => |*r| r.deinit(),
        .err => |m| {
            defer gpa.free(m);
            return error.RemoteFailed;
        },
    }
}

test "append: trong transaction, ép kiểu từ text, rollback xóa sạch" {
    const gpa = std.testing.allocator;
    var srv = try Server.open(gpa, ":memory:", "tok");
    defer srv.close();
    _ = c.duckdb_query(srv.wconn, "CREATE SCHEMA s", null);
    _ = c.duckdb_query(srv.wconn, "CREATE TABLE s.t(id BIGINT PRIMARY KEY, ts TIMESTAMP, b BOOLEAN, v DOUBLE, name VARCHAR)", null);
    const rows = [_][]const ?[]const u8{
        &.{ "1", "2024-01-02 03:04:05", "t", "1.5", null },
        &.{ "2", null, "false", "2", "x" },
    };
    try execSql(&srv, gpa, "BEGIN");

    var app: std.ArrayList(u8) = .empty;
    defer app.deinit(gpa);
    try wire.encodeAppendRequest(gpa, &app, "tok", "s", "t", 5, &rows, false, &.{ 0, 0, 0, 0, 0 });
    const a_fds = try oneRequest(&srv, app.items);
    var f = try wire.readFrame(gpa, a_fds[0]);
    defer f.deinit();
    _ = c.close(a_fds[0]);
    try std.testing.expectEqual(wire.frame_end, f.kind);
    try std.testing.expectEqual(@as(u64, 2), std.mem.readInt(u64, f.payload[0..8], .big));

    const during = try sqlCount(&srv, gpa, "SELECT count(*) FROM s.t");
    defer gpa.free(during);
    try std.testing.expectEqualStrings("0", during);
    try execSql(&srv, gpa, "ROLLBACK");
    const after = try sqlCount(&srv, gpa, "SELECT count(*) FROM s.t");
    defer gpa.free(after);
    try std.testing.expectEqualStrings("0", after);

    try execSql(&srv, gpa, "BEGIN");
    const a2 = try oneRequest(&srv, app.items);
    _ = c.close(a2[0]);
    try execSql(&srv, gpa, "COMMIT");
    const ts = try sqlCount(&srv, gpa, "SELECT ts::VARCHAR FROM s.t WHERE id = 1");
    defer gpa.free(ts);
    try std.testing.expectEqualStrings("2024-01-02 03:04:05", ts);
    const nul = try sqlCount(&srv, gpa, "SELECT coalesce(ts::VARCHAR, 'NULL') FROM s.t WHERE id = 2");
    defer gpa.free(nul);
    try std.testing.expectEqualStrings("NULL", nul);
}

test "append upsert: khóa trùng được thay bằng staging, bảng tạm bị xóa" {
    const gpa = std.testing.allocator;
    var srv = try Server.open(gpa, ":memory:", "tok");
    defer srv.close();
    _ = c.duckdb_query(srv.wconn, "CREATE SCHEMA s", null);
    _ = c.duckdb_query(srv.wconn, "CREATE TABLE s.t(id BIGINT PRIMARY KEY, v VARCHAR)", null);
    _ = c.duckdb_query(srv.wconn, "INSERT INTO s.t VALUES (1, 'cu'), (9, 'giu')", null);
    const rows = [_][]const ?[]const u8{ &.{ "1", "moi" }, &.{ "2", null } };
    try execSql(&srv, gpa, "BEGIN");
    var app: std.ArrayList(u8) = .empty;
    defer app.deinit(gpa);
    try wire.encodeAppendRequest(gpa, &app, "tok", "s", "t", 2, &rows, true, &.{ 0, 0 });
    const fds = try oneRequest(&srv, app.items);
    var f = try wire.readFrame(gpa, fds[0]);
    defer f.deinit();
    _ = c.close(fds[0]);
    try std.testing.expectEqual(wire.frame_end, f.kind);
    try execSql(&srv, gpa, "COMMIT");
    const cnt = try sqlCount(&srv, gpa, "SELECT count(*) FROM s.t");
    defer gpa.free(cnt);
    try std.testing.expectEqualStrings("3", cnt);
    const v1 = try sqlCount(&srv, gpa, "SELECT v FROM s.t WHERE id = 1");
    defer gpa.free(v1);
    try std.testing.expectEqualStrings("moi", v1);
    const left = try sqlCount(&srv, gpa, "SELECT count(*) FROM duckdb_tables() WHERE table_name = '__duck_stage'");
    defer gpa.free(left);
    try std.testing.expectEqualStrings("0", left);
}

test "append: cột LIST nhận chuỗi list DuckDB như varchar" {
    const gpa = std.testing.allocator;
    var srv = try Server.open(gpa, ":memory:", "tok");
    defer srv.close();
    _ = c.duckdb_query(srv.wconn, "CREATE TABLE l(id BIGINT, tags VARCHAR[])", null);
    var app: c.duckdb_appender = null;
    _ = c.duckdb_appender_create(srv.wconn, null, "l", &app);
    const cells = [_][]const u8{ "['a', 'b']", "[]", "['x', NULL]" };
    for (cells, 0..) |cell, i| {
        _ = c.duckdb_appender_begin_row(app);
        var idb: [8]u8 = undefined;
        const id = std.fmt.bufPrint(&idb, "{d}", .{i}) catch unreachable;
        _ = c.duckdb_append_varchar_length(app, id.ptr, id.len);
        _ = c.duckdb_append_varchar_length(app, cell.ptr, cell.len);
        _ = c.duckdb_appender_end_row(app);
    }
    const st = c.duckdb_appender_flush(app);
    _ = c.duckdb_appender_destroy(&app);
    try std.testing.expect(st == c.DuckDBSuccess);
    const v = try sqlCount(&srv, gpa, "SELECT array_to_string(tags, '|') FROM l ORDER BY id");
    defer gpa.free(v);
    try std.testing.expectEqualStrings("a|b", v[0..3]);
}

test "append stream: nhiều chunk ghi vào cùng một lần gọi, đếm đúng và kết thúc bằng C" {
    const gpa = std.testing.allocator;
    var srv = try Server.open(gpa, ":memory:", "tok");
    defer srv.close();
    _ = c.duckdb_query(srv.wconn, "CREATE SCHEMA s", null);
    _ = c.duckdb_query(srv.wconn, "CREATE TABLE s.t(id BIGINT, v VARCHAR)", null);
    const lfd = try listen(19511);
    defer _ = c.close(lfd);
    const th = try std.Thread.spawn(.{}, serveThread, .{ &srv, lfd, @as(usize, 1) });

    const fd = try wire.connectTcp(.{ 127, 0, 0, 1 }, 19511);
    defer _ = c.close(fd);
    var hdr: std.ArrayList(u8) = .empty;
    defer hdr.deinit(gpa);
    try wire.encodeAppendStreamHeader(gpa, &hdr, "tok", "s", "t", 2, false, &.{ 0, 0 });
    try wire.writeAll(fd, hdr.items);
    var payload: std.ArrayList(u8) = .empty;
    defer payload.deinit(gpa);
    const r1 = [_][]const ?[]const u8{ &.{ "1", "a" }, &.{ "2", null } };
    try wire.encodeRowsFrame(gpa, &payload, 2, &r1);
    try wire.writeFrame(fd, wire.frame_rows, payload.items);
    const r2 = [_][]const ?[]const u8{&.{ "3", "c" }};
    try wire.encodeRowsFrame(gpa, &payload, 2, &r2);
    try wire.writeFrame(fd, wire.frame_rows, payload.items);
    try wire.writeFrame(fd, wire.frame_end, &.{});
    var f = try wire.readFrame(gpa, fd);
    defer f.deinit();
    th.join();
    try std.testing.expectEqual(wire.frame_end, f.kind);
    try std.testing.expectEqual(@as(u64, 3), std.mem.readInt(u64, f.payload[0..8], .big));
    const cnt = try sqlCount(&srv, gpa, "SELECT count(*) FROM s.t WHERE v IS NULL");
    defer gpa.free(cnt);
    try std.testing.expectEqualStrings("1", cnt);
}
