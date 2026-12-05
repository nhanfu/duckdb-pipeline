const std = @import("std");
const c = @import("c");
const config = @import("../config.zig");
const append_mod = @import("../append.zig");
const wire = @import("wire.zig");
const Allocator = std.mem.Allocator;

pub const catalog = "node";

pub const Error = error{ OpenFailed, QueryFailed } || Allocator.Error;

pub const Offset = struct {
    lsn: u64 = 0,
    stream_id_buf: [48]u8 = undefined,
    stream_id_len: usize = 0,

    pub fn streamId(self: *const Offset) []const u8 {
        return self.stream_id_buf[0..self.stream_id_len];
    }
};

const heap = std.heap.c_allocator;

const ResultT = struct {
    local: c.duckdb_result = std.mem.zeroes(c.duckdb_result),
    remote: ?wire.Rows = null,
    is_remote: bool = false,

    pub fn deinit(self: *ResultT) void {
        if (self.is_remote) {
            if (self.remote) |*r| r.deinit();
            self.remote = null;
        } else {
            c.duckdb_destroy_result(&self.local);
        }
    }

    pub fn rows(self: *ResultT) usize {
        if (self.is_remote) return if (self.remote) |r| r.nrows else 0;
        return @intCast(c.duckdb_row_count(&self.local));
    }

    pub fn cols(self: *ResultT) usize {
        if (self.is_remote) return if (self.remote) |r| r.ncols else 0;
        return @intCast(c.duckdb_column_count(&self.local));
    }

    pub fn isNull(self: *ResultT, col: usize, row: usize) bool {
        if (self.is_remote) return self.remote.?.at(col, row) == null;
        return c.duckdb_value_is_null(&self.local, col, row);
    }

    pub fn text(self: *ResultT, col: usize, row: usize) ?[]u8 {
        if (self.is_remote) return self.remote.?.at(col, row);
        if (self.isNull(col, row)) return null;
        const p = c.duckdb_value_varchar(&self.local, col, row) orelse return null;
        return std.mem.span(p);
    }

    pub fn freeText(self: *ResultT, s: []u8) void {
        if (self.is_remote) return;
        c.duckdb_free(s.ptr);
    }
};

pub const Node = struct {
    pub const Result = ResultT;
    db: c.duckdb_database = null,
    conn: c.duckdb_connection = null,
    remote: bool = false,
    appender: bool = false,
    uri: []const u8 = "",
    token: ?[]const u8 = null,
    host: [4]u8 = .{ 0, 0, 0, 0 },
    port: u16 = 0,
    err: [512]u8 = undefined,
    err_len: usize = 0,

    pub fn lastError(self: *const Node) []const u8 {
        return self.err[0..self.err_len];
    }

    fn setErr(self: *Node, msg: []const u8) void {
        const n = @min(msg.len, self.err.len);
        @memcpy(self.err[0..n], msg[0..n]);
        self.err_len = n;
    }

    pub fn close(self: *Node) void {
        if (self.conn != null) c.duckdb_disconnect(&self.conn);
        if (self.db != null) c.duckdb_close(&self.db);
    }

    pub fn sqlCatalog(self: *const Node) []const u8 {
        return if (self.remote) "" else catalog;
    }

    fn runLocal(self: *Node, sql: []const u8, out: *ResultT) Error!void {
        const z = heap.dupeSentinel(u8, sql, 0) catch return error.OutOfMemory;
        defer heap.free(z);
        out.* = .{};
        if (c.duckdb_query(self.conn, z.ptr, &out.local) != c.DuckDBSuccess) {
            const m = c.duckdb_result_error(&out.local);
            self.setErr(if (m != null) std.mem.span(m) else "lỗi không rõ");
            c.duckdb_destroy_result(&out.local);
            out.* = .{};
            return error.QueryFailed;
        }
    }

    fn runRemote(self: *Node, sql: []const u8, out: *ResultT) Error!void {
        const fd = wire.connectTcp(self.host, self.port) catch {
            self.setErr("không kết nối được node");
            return error.QueryFailed;
        };
        defer _ = c.close(fd);
        var req: std.ArrayList(u8) = .empty;
        defer req.deinit(heap);
        wire.encodeRequest(heap, &req, self.token orelse "", sql) catch return error.OutOfMemory;
        wire.writeAll(fd, req.items) catch {
            self.setErr("không gửi được truy vấn tới node");
            return error.QueryFailed;
        };
        const resp = wire.readResponse(heap, fd) catch {
            self.setErr("không đọc được phản hồi của node");
            return error.QueryFailed;
        };
        switch (resp) {
            .err => |m| {
                self.setErr(m);
                heap.free(m);
                return error.QueryFailed;
            },
            .rows => |rows| out.* = .{ .is_remote = true, .remote = rows },
        }
    }

    pub fn run(self: *Node, sql: []const u8, out: *ResultT) Error!void {
        if (self.remote) return self.runRemote(sql, out);
        return self.runLocal(sql, out);
    }

    pub fn exec(self: *Node, sql: []const u8) Error!void {
        var res: ResultT = .{};
        try self.run(sql, &res);
        res.deinit();
    }

    pub fn canSpanTxn(self: *const Node) bool {
        return !self.remote;
    }

    pub fn execNode(self: *Node, sql: []const u8) Error!void {
        try self.exec(sql);
    }

    pub fn query(self: *Node, sql: []const u8, out: *ResultT) Error!void {
        if (!self.remote) return self.run(sql, out);
        const full = std.fmt.allocPrint(heap, "SET search_path = 'public,main'; {s}", .{sql}) catch return error.OutOfMemory;
        defer heap.free(full);
        return self.run(full, out);
    }

    pub fn open(cfg: config.Node) Error!Node {
        var n = Node{};
        errdefer n.close();
        if (config.isRemote(cfg.uri)) {
            n.remote = true;
            n.uri = cfg.uri;
            n.token = cfg.token;
            n.appender = cfg.appender;
            const hp = parseHostPort(cfg.uri) orelse return error.OpenFailed;
            n.host = hp.host;
            n.port = hp.port;
            n.exec("ROLLBACK") catch {};
            try n.execNode("SELECT 1");
            return n;
        }
        if (c.duckdb_open(null, &n.db) != c.DuckDBSuccess) return error.OpenFailed;
        if (c.duckdb_connect(n.db, &n.conn) != c.DuckDBSuccess) return error.OpenFailed;
        var buf: [1024]u8 = undefined;
        try n.exec("SET threads = 1");
        try n.exec("SET memory_limit = '256MB'");
        try n.exec(std.fmt.bufPrint(&buf, "ATTACH '{s}' AS {s}", .{ cfg.uri, catalog }) catch return error.OpenFailed);
        return n;
    }

    fn offsetTable(self: *const Node) []const u8 {
        return if (self.remote) "main._sync_offset" else "node.main._sync_offset";
    }

    pub fn ensureOffsetTable(self: *Node) Error!void {
        var b: [200]u8 = undefined;
        try self.execNode(std.fmt.bufPrint(&b, "CREATE TABLE IF NOT EXISTS {s}(lsn UBIGINT, stream_id VARCHAR)", .{self.offsetTable()}) catch return error.QueryFailed);
        var r: ResultT = .{};
        try self.run(std.fmt.bufPrint(&b, "SELECT count(*)::VARCHAR FROM {s}", .{self.offsetTable()}) catch return error.QueryFailed, &r);
        defer r.deinit();
        const t = r.text(0, 0) orelse return;
        defer r.freeText(t);
        if (std.mem.eql(u8, t, "0"))
            try self.execNode(std.fmt.bufPrint(&b, "INSERT INTO {s} VALUES (0, '')", .{self.offsetTable()}) catch return error.QueryFailed);
    }

    pub fn readOffset(self: *Node) Error!Offset {
        var b: [200]u8 = undefined;
        var r: ResultT = .{};
        try self.run(std.fmt.bufPrint(&b, "SELECT lsn::VARCHAR, stream_id FROM {s} LIMIT 1", .{self.offsetTable()}) catch return error.QueryFailed, &r);
        defer r.deinit();
        var off = Offset{};
        if (r.rows() == 0) return off;
        if (r.text(0, 0)) |t| {
            defer r.freeText(t);
            off.lsn = std.fmt.parseInt(u64, t, 10) catch 0;
        }
        if (r.text(1, 0)) |t| {
            defer r.freeText(t);
            const k = @min(t.len, off.stream_id_buf.len);
            @memcpy(off.stream_id_buf[0..k], t[0..k]);
            off.stream_id_len = k;
        }
        return off;
    }

    pub fn setOffset(self: *Node, lsn: u64, stream_id: []const u8) Error!void {
        var b: [300]u8 = undefined;
        try self.execNode(std.fmt.bufPrint(&b, "UPDATE {s} SET lsn = {d}, stream_id = '{s}'", .{ self.offsetTable(), lsn, stream_id }) catch return error.QueryFailed);
    }

    /// Gửi một khối dòng qua appender của node từ xa. Trả số dòng đã ghi.
    pub fn appendRows(self: *Node, schema: []const u8, table: []const u8, ncols: usize, cells: []const []const ?[]const u8, upsert: bool, kinds: []const u8) Error!u64 {
        if (!self.remote) return error.QueryFailed;
        const fd = wire.connectTcp(self.host, self.port) catch {
            self.setErr("không kết nối được node");
            return error.QueryFailed;
        };
        defer _ = c.close(fd);
        var req: std.ArrayList(u8) = .empty;
        defer req.deinit(heap);
        wire.encodeAppendRequest(heap, &req, self.token orelse "", schema, table, ncols, cells, upsert, kinds) catch |e| return if (e == error.OutOfMemory) error.OutOfMemory else error.QueryFailed;
        wire.writeAll(fd, req.items) catch {
            self.setErr("không gửi được dòng tới node");
            return error.QueryFailed;
        };
        var f = wire.readFrame(heap, fd) catch {
            self.setErr("không đọc được phản hồi append của node");
            return error.QueryFailed;
        };
        defer f.deinit();
        if (f.kind == wire.frame_err) {
            self.setErr(f.payload);
            return error.QueryFailed;
        }
        if (f.kind != wire.frame_end or f.payload.len != 8) return error.QueryFailed;
        return std.mem.readInt(u64, f.payload[0..8], .big);
    }

    pub fn rollbackKeepError(self: *Node) void {
        var saved: [512]u8 = undefined;
        const msg = self.lastError();
        const n = msg.len;
        @memcpy(saved[0..n], msg);
        self.exec("ROLLBACK") catch {};
        @memcpy(self.err[0..n], saved[0..n]);
        self.err_len = n;
    }

    fn applyParts(self: *Node, stmts: []const []const u8, apps: []const append_mod.Append, begin: bool, commit: bool, upd: []const u8) Error!void {
        if (begin) {
            if (self.remote) self.exec("ROLLBACK") catch {};
            try self.exec("BEGIN");
        }
        if (self.remote and self.appender) {
            var i: usize = 0;
            for (apps) |ap| {
                if (ap.at > i) try self.execSegment(stmts[i..ap.at], null);
                i = ap.at + 1;
                _ = self.appendRows(ap.schema, ap.table, ap.ncols, ap.cells, ap.upsert, ap.kinds) catch |e| {
                    if (e == error.OutOfMemory) return e;
                    try self.execNode(stmts[ap.at]);
                };
            }
            try self.execSegment(stmts[i..], null);
        } else {
            for (stmts) |st| try self.exec(st);
        }
        if (commit) {
            try self.exec(upd);
            try self.exec("COMMIT");
        }
    }

    fn execSegment(self: *Node, stmts: []const []const u8, tail: ?[]const u8) Error!void {
        var aw = std.Io.Writer.Allocating.init(heap);
        defer aw.deinit();
        const w = &aw.writer;
        for (stmts) |s| {
            w.writeAll(s) catch return error.OutOfMemory;
            w.writeAll(";\n") catch return error.OutOfMemory;
        }
        if (tail) |t| {
            w.writeAll(t) catch return error.OutOfMemory;
            w.writeAll(";\nCOMMIT") catch return error.OutOfMemory;
        }
        if (aw.written().len == 0) return;
        try self.execNode(aw.written());
    }

    pub fn applyBatch(self: *Node, stmts: []const []const u8, apps: []const append_mod.Append, lsn: u64, stream_id: []const u8) Error!void {
        return self.applyPart(stmts, apps, true, true, lsn, stream_id);
    }

    /// Áp một đoạn của transaction. `begin` mở transaction trên node, `commit` ghi offset và commit.
    /// Đoạn giữa (begin=false, commit=false) nối tiếp transaction đang mở; lỗi thì rollback toàn bộ.
    pub fn applyPart(self: *Node, stmts: []const []const u8, apps: []const append_mod.Append, begin: bool, commit: bool, lsn: u64, stream_id: []const u8) Error!void {
        var b: [300]u8 = undefined;
        const upd = std.fmt.bufPrint(&b, "UPDATE {s} SET lsn = {d}, stream_id = '{s}'", .{ self.offsetTable(), lsn, stream_id }) catch return error.QueryFailed;
        if (self.remote and begin and commit and !(self.appender and apps.len > 0)) {
            var aw = std.Io.Writer.Allocating.init(heap);
            defer aw.deinit();
            const w = &aw.writer;
            w.writeAll("BEGIN;\n") catch return error.OutOfMemory;
            for (stmts) |st| {
                w.writeAll(st) catch return error.OutOfMemory;
                w.writeAll(";\n") catch return error.OutOfMemory;
            }
            w.print("{s};\nCOMMIT;", .{upd}) catch return error.OutOfMemory;
            self.execNode(aw.written()) catch |e| {
                self.exec("ROLLBACK") catch {};
                return e;
            };
            return;
        }
        self.applyParts(stmts, apps, begin, commit, upd) catch |e| {
            self.rollbackKeepError();
            return e;
        };
    }
};

pub const Stream = struct {
    gpa: Allocator,
    fd: c_int,
    batch: ?wire.Frame = null,
    rows: u64 = 0,
    done: bool = false,
    err: []u8 = &.{},

    pub fn next(self: *Stream) Error!?[]const u8 {
        if (self.batch) |*b| {
            b.deinit();
            self.batch = null;
        }
        if (self.done) return null;
        var f = wire.readFrame(self.gpa, self.fd) catch {
            self.done = true;
            return error.QueryFailed;
        };
        switch (f.kind) {
            wire.frame_batch => {
                self.batch = f;
                return f.payload;
            },
            wire.frame_end => {
                defer f.deinit();
                self.done = true;
                if (f.payload.len != 8) return error.QueryFailed;
                self.rows = std.mem.readInt(u64, f.payload[0..8], .big);
                return null;
            },
            wire.frame_err => {
                self.done = true;
                self.err = f.payload;
                return error.QueryFailed;
            },
            else => {
                f.deinit();
                self.done = true;
                return error.QueryFailed;
            },
        }
    }

    pub fn errorText(self: *const Stream) []const u8 {
        return self.err;
    }

    pub fn deinit(self: *Stream) void {
        if (self.batch) |*b| b.deinit();
        if (self.err.len > 0) self.gpa.free(self.err);
        _ = c.close(self.fd);
    }
};

pub fn openStream(self: *Node, sql: []const u8, oids: []const u32, typmods: []const i32) Error!Stream {
    if (!self.remote) return error.QueryFailed;
    const full = std.fmt.allocPrint(heap, "SET search_path = 'public,main'; {s}", .{sql}) catch return error.OutOfMemory;
    defer heap.free(full);
    const fd = wire.connectTcp(self.host, self.port) catch {
        self.setErr("không kết nối được node");
        return error.QueryFailed;
    };
    var req: std.ArrayList(u8) = .empty;
    defer req.deinit(heap);
    wire.encodeStreamRequest(heap, &req, self.token orelse "", full, oids, typmods) catch {
        _ = c.close(fd);
        return error.OutOfMemory;
    };
    wire.writeAll(fd, req.items) catch {
        _ = c.close(fd);
        self.setErr("không gửi được truy vấn tới node");
        return error.QueryFailed;
    };
    return .{ .gpa = heap, .fd = fd };
}

const HostPort = struct { host: [4]u8, port: u16 };

fn parseHostPort(uri: []const u8) ?HostPort {
    const rest = if (std.mem.startsWith(u8, uri, "node:")) uri["node:".len..] else return null;
    const colon = std.mem.lastIndexOfScalar(u8, rest, ':') orelse return null;
    const h = rest[0..colon];
    const port = std.fmt.parseInt(u16, rest[colon + 1 ..], 10) catch return null;
    if (std.mem.eql(u8, h, "localhost")) return .{ .host = .{ 127, 0, 0, 1 }, .port = port };
    var ip: [4]u8 = undefined;
    var it = std.mem.splitScalar(u8, h, '.');
    var i: usize = 0;
    while (it.next()) |part| : (i += 1) {
        if (i >= 4) return null;
        ip[i] = std.fmt.parseInt(u8, part, 10) catch return null;
    }
    if (i != 4) return null;
    return .{ .host = ip, .port = port };
}

fn memNode() !Node {
    return Node.open(.{ .name = "t", .uri = ":memory:", .token = null });
}

test "mở node cục bộ, tạo _sync_offset, đọc lại" {
    var n = try memNode();
    defer n.close();
    try n.ensureOffsetTable();
    try n.ensureOffsetTable();
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 0), off.lsn);
    try std.testing.expectEqualStrings("", off.streamId());
    var r: ResultT = .{};
    try n.run("SELECT count(*) FROM node.main._sync_offset", &r);
    defer r.deinit();
    const t = r.text(0, 0).?;
    defer r.freeText(t);
    try std.testing.expectEqualStrings("1", t);
}

test "applyBatch commit cập nhật dữ liệu và offset cùng lúc" {
    var n = try memNode();
    defer n.close();
    try n.ensureOffsetTable();
    try n.exec("CREATE TABLE node.main.t(id INTEGER PRIMARY KEY, v VARCHAR)");
    try n.applyBatch(&.{
        "INSERT OR REPLACE INTO node.main.t VALUES (1, 'a')",
        "INSERT OR REPLACE INTO node.main.t VALUES (1, 'b')",
    }, &.{}, 99, "5-1");
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 99), off.lsn);
    try std.testing.expectEqualStrings("5-1", off.streamId());
    var r: ResultT = .{};
    try n.run("SELECT v FROM node.main.t WHERE id = 1", &r);
    defer r.deinit();
    const t = r.text(0, 0).?;
    defer r.freeText(t);
    try std.testing.expectEqualStrings("b", t);
}

test "applyBatch lỗi giữa chừng rollback toàn bộ, kể cả offset" {
    var n = try memNode();
    defer n.close();
    try n.ensureOffsetTable();
    try n.exec("CREATE TABLE node.main.t(id INTEGER PRIMARY KEY, v VARCHAR)");
    try std.testing.expectError(error.QueryFailed, n.applyBatch(&.{
        "INSERT INTO node.main.t VALUES (1, 'a')",
        "INSERT INTO node.main.nonexistent VALUES (1)",
    }, &.{}, 99, "5-1"));
    try std.testing.expect(n.lastError().len > 0);
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 0), off.lsn);
    var r: ResultT = .{};
    try n.run("SELECT count(*) FROM node.main.t", &r);
    defer r.deinit();
    const t = r.text(0, 0).?;
    defer r.freeText(t);
    try std.testing.expectEqualStrings("0", t);
    try n.applyBatch(&.{"INSERT INTO node.main.t VALUES (2, 'x')"}, &.{}, 100, "6-0");
}

test "NULL và lỗi cú pháp" {
    var n = try memNode();
    defer n.close();
    var r: ResultT = .{};
    try n.run("SELECT NULL::VARCHAR", &r);
    try std.testing.expect(r.isNull(0, 0));
    r.deinit();
    try std.testing.expectError(error.QueryFailed, n.exec("SELEKT 1"));
    try std.testing.expect(std.mem.indexOf(u8, n.lastError(), "syntax") != null);
}

test "setOffset và sqlCatalog" {
    var n = try memNode();
    defer n.close();
    try n.ensureOffsetTable();
    try n.setOffset(7, "1-2");
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 7), off.lsn);
    try std.testing.expectEqualStrings("node", n.sqlCatalog());
}

test "stream từ node: batch DataRow đúng, bool thành t/f, NULL là -1" {
    const nodesrv = @import("../nodesrv.zig");
    const gpa = std.testing.allocator;
    var srv = try nodesrv.Server.open(gpa, ":memory:", "tokn");
    defer srv.close();
    _ = c.duckdb_query(srv.conn, "CREATE SCHEMA public", null);
    const lfd = try nodesrv.listen(19504);
    defer _ = c.close(lfd);
    const th = try std.Thread.spawn(.{}, Served.run, .{ &srv, lfd, @as(usize, 3) });
    defer th.join();

    var n = try Node.open(.{ .name = "s", .uri = "node:127.0.0.1:19504", .token = "tokn" });
    defer n.close();
    var st = try openStream(&n, "SELECT 7::INTEGER AS a, true AS b, NULL::VARCHAR AS c UNION ALL SELECT 8, false, 'xin'", &.{ 23, wire.oid_bool, 25 }, &.{ -1, -1, -1 });
    defer st.deinit();
    const batch = (try st.next()).?;
    var off: usize = 0;
    var rows: usize = 0;
    while (off < batch.len) : (rows += 1) {
        const n_body = std.mem.readInt(u32, batch[off..][0..4], .big);
        const body = batch[off + 4 ..][0..n_body];
        off += 4 + n_body;
        try std.testing.expectEqual(@as(u16, 3), std.mem.readInt(u16, body[0..2], .big));
        var p: usize = 2;
        var cells: [3]?[]const u8 = undefined;
        for (&cells) |*cell| {
            const l = std.mem.readInt(u32, body[p..][0..4], .big);
            p += 4;
            if (l == std.math.maxInt(u32)) {
                cell.* = null;
            } else {
                cell.* = body[p .. p + l];
                p += l;
            }
        }
        if (rows == 0) {
            try std.testing.expectEqualStrings("7", cells[0].?);
            try std.testing.expectEqualStrings("t", cells[1].?);
            try std.testing.expect(cells[2] == null);
        } else {
            try std.testing.expectEqualStrings("8", cells[0].?);
            try std.testing.expectEqualStrings("f", cells[1].?);
            try std.testing.expectEqualStrings("xin", cells[2].?);
        }
    }
    try std.testing.expectEqual(@as(usize, 2), rows);
    try std.testing.expect((try st.next()) == null);
    try std.testing.expectEqual(@as(u64, 2), st.rows);
}

test "stream từ node: lỗi SQL và lệch số cột đều báo lỗi" {
    const nodesrv = @import("../nodesrv.zig");
    const gpa = std.testing.allocator;
    var srv = try nodesrv.Server.open(gpa, ":memory:", "tokn");
    defer srv.close();
    _ = c.duckdb_query(srv.conn, "CREATE SCHEMA public", null);
    const lfd = try nodesrv.listen(19505);
    defer _ = c.close(lfd);
    const th = try std.Thread.spawn(.{}, Served.run, .{ &srv, lfd, @as(usize, 4) });
    defer th.join();
    var n = try Node.open(.{ .name = "s", .uri = "node:127.0.0.1:19505", .token = "tokn" });
    defer n.close();
    var bad = try openStream(&n, "SELEKT 1", &.{23}, &.{-1});
    defer bad.deinit();
    try std.testing.expectError(error.QueryFailed, bad.next());
    try std.testing.expect(std.mem.indexOf(u8, bad.errorText(), "syntax") != null);
    var mism = try openStream(&n, "SELECT 1, 2", &.{23}, &.{-1});
    defer mism.deinit();
    try std.testing.expectError(error.QueryFailed, mism.next());
    try std.testing.expect(std.mem.indexOf(u8, mism.errorText(), "số cột") != null);
}

test "phân tích địa chỉ node từ xa" {
    const hp = parseHostPort("node:127.0.0.1:9494").?;
    try std.testing.expectEqual(@as(u16, 9494), hp.port);
    try std.testing.expectEqualSlices(u8, &.{ 127, 0, 0, 1 }, &hp.host);
    try std.testing.expectEqual(@as(u16, 9500), parseHostPort("node:localhost:9500").?.port);
    try std.testing.expect(parseHostPort("node:không-có-cổng") == null);
    try std.testing.expect(parseHostPort("quack:localhost:9494") == null);
}

const Served = struct {
    fn run(srv: *@import("../nodesrv.zig").Server, lfd: c_int, n: usize) void {
        srv.serve(lfd, n) catch {};
    }
};

test "node từ xa: UPDATE/DELETE/DDL, lô nguyên tử, offset" {
    const nodesrv = @import("../nodesrv.zig");
    const gpa = std.testing.allocator;
    var srv = try nodesrv.Server.open(gpa, ":memory:", "tokn");
    defer srv.close();
    const lfd = try nodesrv.listen(19501);
    defer _ = c.close(lfd);
    const th = try std.Thread.spawn(.{}, Served.run, .{ &srv, lfd, @as(usize, 13) });
    defer th.join();

    var n = try Node.open(.{ .name = "r", .uri = "node:127.0.0.1:19501", .token = "tokn" });
    defer n.close();
    try n.exec("CREATE SCHEMA public");
    try n.ensureOffsetTable();
    try n.exec("CREATE TABLE main.t(id INTEGER PRIMARY KEY, v VARCHAR)");
    try n.applyBatch(&.{"INSERT INTO main.t VALUES (1, 'a'), (2, 'b')"}, &.{}, 10, "1-1");
    try n.applyBatch(&.{"UPDATE main.t SET v = 'sua' WHERE id = 1"}, &.{}, 11, "1-2");
    var r: ResultT = .{};
    try n.query("SELECT v FROM main.t WHERE id = 1", &r);
    const t = r.text(0, 0).?;
    try std.testing.expectEqualStrings("sua", t);
    r.deinit();
    try std.testing.expectError(error.QueryFailed, n.applyBatch(&.{
        "DELETE FROM main.t WHERE id = 2",
        "INSERT INTO main.khong_co VALUES (1)",
    }, &.{}, 12, "1-3"));
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 11), off.lsn);
    try std.testing.expectEqualStrings("1-2", off.streamId());
}

test "node từ xa: token sai bị từ chối ngay khi mở" {
    const nodesrv = @import("../nodesrv.zig");
    const gpa = std.testing.allocator;
    var srv = try nodesrv.Server.open(gpa, ":memory:", "dung");
    defer srv.close();
    const lfd = try nodesrv.listen(19502);
    defer _ = c.close(lfd);
    const th = try std.Thread.spawn(.{}, Served.run, .{ &srv, lfd, @as(usize, 2) });
    defer th.join();
    try std.testing.expectError(error.QueryFailed, Node.open(.{ .name = "x", .uri = "node:127.0.0.1:19502", .token = "sai" }));
}

test "node từ xa với appender: xóa khóa trùng rồi append, lỗi thì rollback và offset giữ nguyên" {
    const nodesrv = @import("../nodesrv.zig");
    const gpa = std.testing.allocator;
    var srv = try nodesrv.Server.open(gpa, ":memory:", "tokn");
    defer srv.close();
    _ = c.duckdb_query(srv.conn, "CREATE SCHEMA main", null);
    const lfd = try nodesrv.listen(19506);
    defer _ = c.close(lfd);
    const th = try std.Thread.spawn(.{}, Served.run, .{ &srv, lfd, @as(usize, 21) });
    defer th.join();

    var n = try Node.open(.{ .name = "a", .uri = "node:127.0.0.1:19506", .token = "tokn", .appender = true });
    defer n.close();
    try n.ensureOffsetTable();
    try n.exec("CREATE TABLE main.t(id BIGINT PRIMARY KEY, v VARCHAR)");
    try n.exec("INSERT INTO main.t VALUES (1, 'cu')");

    const cells = [_][]const ?[]const u8{ &.{ "1", "x" }, &.{ "2", null } };
    const stmts = [_][]const u8{"INSERT OR REPLACE INTO main.t VALUES (1, 'x')"};
    const apps = [_]append_mod.Append{.{ .at = 0, .schema = "main", .table = "t", .ncols = 2, .cells = &cells, .kinds = &.{ 0, 0 }, .upsert = true }};
    try n.applyBatch(&stmts, &apps, 50, "7-1");
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 50), off.lsn);
    var r: ResultT = .{};
    try n.run("SELECT count(*)::VARCHAR || ':' || (SELECT v FROM main.t WHERE id = 1) FROM main.t", &r);
    const t = r.text(0, 0).?;
    try std.testing.expectEqualStrings("2:x", t);
    r.freeText(t);
    r.deinit();

    const bad_cells = [_][]const ?[]const u8{&.{ "3", "z", "thua" }};
    const bad = [_]append_mod.Append{.{ .at = 0, .schema = "main", .table = "t", .ncols = 3, .cells = &bad_cells, .kinds = &.{ 0, 0, 0 }, .upsert = false }};
    const bad_stmts = [_][]const u8{"INSERT INTO main.khong_co VALUES (3, 'z', 'thua')"};
    try std.testing.expectError(error.QueryFailed, n.applyBatch(&bad_stmts, &bad, 60, "7-2"));
    const off2 = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 50), off2.lsn);
    var r2: ResultT = .{};
    try n.run("SELECT count(*)::VARCHAR FROM main.t", &r2);
    const cnt = r2.text(0, 0).?;
    try std.testing.expectEqualStrings("2", cnt);
    r2.freeText(cnt);
    r2.deinit();
}

test "node từ xa: chunk mở transaction, đọc bị từ chối khi đang mở, commit chunk cuối ghi offset" {
    const nodesrv = @import("../nodesrv.zig");
    const gpa = std.testing.allocator;
    var srv = try nodesrv.Server.open(gpa, ":memory:", "tokn");
    defer srv.close();
    _ = c.duckdb_query(srv.conn, "CREATE SCHEMA main", null);
    const lfd = try nodesrv.listen(19507);
    defer _ = c.close(lfd);
    const th = try std.Thread.spawn(.{}, Served.run, .{ &srv, lfd, @as(usize, 15) });
    defer th.join();

    var n = try Node.open(.{ .name = "c", .uri = "node:127.0.0.1:19507", .token = "tokn" });
    defer n.close();
    try n.ensureOffsetTable();
    try n.exec("CREATE TABLE main.t(id INTEGER PRIMARY KEY, v VARCHAR)");
    try n.applyPart(&.{"INSERT INTO main.t VALUES (1, 'a')"}, &.{}, true, false, 0, "");
    var r: ResultT = .{};
    try std.testing.expectError(error.QueryFailed, n.run("SELECT count(*) FROM main.t", &r));
    try n.applyPart(&.{"INSERT INTO main.t VALUES (2, 'b')"}, &.{}, false, true, 77, "9-9");
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 77), off.lsn);
    var r2: ResultT = .{};
    try n.run("SELECT count(*)::VARCHAR FROM main.t", &r2);
    const cnt = r2.text(0, 0).?;
    try std.testing.expectEqualStrings("2", cnt);
    r2.freeText(cnt);
    r2.deinit();
}
