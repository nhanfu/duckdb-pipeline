//! Kết nối tới một node DuckDB qua libduckdb nhúng.
//!  - Node từ xa (`quack:host:port`): câu lệnh chạy NGAY TRÊN node qua `quack_query` (không có tiền tố catalog),
//!    một lô là một lời gọi `BEGIN; ...; COMMIT;`. Quack (beta) chưa hỗ trợ UPDATE qua ATTACH nên không dùng ATTACH để ghi.
//!  - Node cục bộ (`:memory:`/đường dẫn): ATTACH vào catalog `node`, dùng cho test và chạy một máy.
const std = @import("std");
const c = @import("c");
const config = @import("config.zig");
const Allocator = std.mem.Allocator;

pub const catalog = "node";

pub const Error = error{ OpenFailed, QueryFailed } || Allocator.Error;

pub const Offset = struct {
    lsn: u64 = 0,
    /// Rỗng nghĩa là node chưa từng được bootstrap.
    stream_id_buf: [48]u8 = undefined,
    stream_id_len: usize = 0,

    pub fn streamId(self: *const Offset) []const u8 {
        return self.stream_id_buf[0..self.stream_id_len];
    }
};

const heap = std.heap.c_allocator;

/// Chuỗi SQL dạng literal: nhân đôi dấu nháy đơn.
fn quoteInto(w: *std.Io.Writer, s: []const u8) !void {
    try w.writeByte('\'');
    for (s) |ch| {
        if (ch == '\'') try w.writeByte('\'');
        try w.writeByte(ch);
    }
    try w.writeByte('\'');
}

pub const Node = struct {
    db: c.duckdb_database = null,
    conn: c.duckdb_connection = null,
    remote: bool = false,
    /// Chỉ hợp lệ khi `remote`; trỏ vào cấu hình của người gọi (phải sống lâu hơn Node).
    uri: []const u8 = "",
    token: ?[]const u8 = null,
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

    /// Tiền tố catalog cho câu lệnh sinh ra: rỗng với node từ xa.
    pub fn sqlCatalog(self: *const Node) []const u8 {
        return if (self.remote) "" else catalog;
    }

    pub const Result = struct {
        r: c.duckdb_result,
        pub fn deinit(self: *Result) void {
            c.duckdb_destroy_result(&self.r);
        }
        pub fn rows(self: *Result) usize {
            return @intCast(c.duckdb_row_count(&self.r));
        }
        pub fn cols(self: *Result) usize {
            return @intCast(c.duckdb_column_count(&self.r));
        }
        pub fn isNull(self: *Result, col: usize, row: usize) bool {
            return c.duckdb_value_is_null(&self.r, col, row);
        }
        /// Giá trị dạng text, `null` nếu NULL. Giải phóng bằng `freeText`.
        pub fn text(self: *Result, col: usize, row: usize) ?[]u8 {
            if (self.isNull(col, row)) return null;
            const p = c.duckdb_value_varchar(&self.r, col, row) orelse return null;
            return std.mem.span(p);
        }
        pub fn freeText(_: *Result, s: []u8) void {
            c.duckdb_free(s.ptr);
        }
    };

    /// Chạy lệnh trên kết nối cục bộ, giữ kết quả. Người gọi `deinit` khi thành công.
    pub fn run(self: *Node, sql: []const u8, out: *Result) Error!void {
        const z = heap.dupeSentinel(u8, sql, 0) catch return error.OutOfMemory;
        defer heap.free(z);
        out.r = std.mem.zeroes(c.duckdb_result);
        if (c.duckdb_query(self.conn, z.ptr, &out.r) != c.DuckDBSuccess) {
            const m = c.duckdb_result_error(&out.r);
            self.setErr(if (m != null) std.mem.span(m) else "lỗi không rõ");
            c.duckdb_destroy_result(&out.r);
            return error.QueryFailed;
        }
    }

    pub fn exec(self: *Node, sql: []const u8) Error!void {
        var res: Result = undefined;
        try self.run(sql, &res);
        res.deinit();
    }

    /// Chạy `sql` ngay trên node từ xa (nhiều câu lệnh được), kết quả là của câu cuối.
    fn runRemote(self: *Node, sql: []const u8, out: *Result) Error!void {
        var aw = std.Io.Writer.Allocating.init(heap);
        defer aw.deinit();
        const w = &aw.writer;
        w.writeAll("SELECT * FROM quack_query(") catch return error.OutOfMemory;
        quoteInto(w, self.uri) catch return error.OutOfMemory;
        w.writeAll(", ") catch return error.OutOfMemory;
        quoteInto(w, sql) catch return error.OutOfMemory;
        if (self.token) |t| {
            w.writeAll(", token = ") catch return error.OutOfMemory;
            quoteInto(w, t) catch return error.OutOfMemory;
        }
        w.writeByte(')') catch return error.OutOfMemory;
        try self.run(aw.written(), out);
    }

    /// Câu lệnh tác động lên dữ liệu của node (cục bộ: trực tiếp; từ xa: chạy trên node).
    pub fn execNode(self: *Node, sql: []const u8) Error!void {
        var res: Result = undefined;
        if (self.remote) try self.runRemote(sql, &res) else try self.run(sql, &res);
        res.deinit();
    }

    /// Truy vấn đọc của người dùng. Với node từ xa, đặt search_path như Postgres rồi chạy trên node.
    pub fn query(self: *Node, sql: []const u8, out: *Result) Error!void {
        if (!self.remote) return self.run(sql, out);
        const full = std.fmt.allocPrint(heap, "SET search_path = 'public,main'; {s}", .{sql}) catch return error.OutOfMemory;
        defer heap.free(full);
        return self.runRemote(full, out);
    }

    /// Mở node. `extension_dir` (nếu có) là nơi đã cài sẵn extension `quack`.
    pub fn open(cfg: config.Node, extension_dir: ?[]const u8) Error!Node {
        var n = Node{};
        errdefer n.close();
        if (c.duckdb_open(null, &n.db) != c.DuckDBSuccess) return error.OpenFailed;
        if (c.duckdb_connect(n.db, &n.conn) != c.DuckDBSuccess) return error.OpenFailed;
        var buf: [1024]u8 = undefined;
        // client nhúng chỉ chuyển SQL và nhận kết quả: không cần nhiều luồng hay nhiều RAM
        try n.exec("SET threads = 1");
        try n.exec("SET memory_limit = '256MB'");
        if (config.isQuack(cfg.uri)) {
            if (extension_dir) |d| {
                try n.exec(std.fmt.bufPrint(&buf, "SET extension_directory='{s}'", .{d}) catch return error.OpenFailed);
            }
            try n.exec("LOAD quack");
            n.remote = true;
            n.uri = cfg.uri;
            n.token = cfg.token;
            // thử kết nối thật sớm để lỗi mạng/token hiện ngay lúc mở
            try n.execNode("SELECT 1");
        } else {
            try n.exec(std.fmt.bufPrint(&buf, "ATTACH '{s}' AS {s}", .{ cfg.uri, catalog }) catch return error.OpenFailed);
        }
        return n;
    }

    fn offsetTable(self: *const Node) []const u8 {
        return if (self.remote) "main._sync_offset" else "node.main._sync_offset";
    }

    /// Tạo `_sync_offset` nếu chưa có và đảm bảo có đúng một dòng.
    pub fn ensureOffsetTable(self: *Node) Error!void {
        var b: [200]u8 = undefined;
        try self.execNode(std.fmt.bufPrint(&b, "CREATE TABLE IF NOT EXISTS {s}(lsn UBIGINT, stream_id VARCHAR)", .{self.offsetTable()}) catch return error.QueryFailed);
        var r: Result = undefined;
        try self.queryNode(std.fmt.bufPrint(&b, "SELECT count(*)::VARCHAR FROM {s}", .{self.offsetTable()}) catch return error.QueryFailed, &r);
        defer r.deinit();
        const t = r.text(0, 0) orelse return;
        defer r.freeText(t);
        if (std.mem.eql(u8, t, "0"))
            try self.execNode(std.fmt.bufPrint(&b, "INSERT INTO {s} VALUES (0, '')", .{self.offsetTable()}) catch return error.QueryFailed);
    }

    /// Đọc dữ liệu của node (khác `query`: không đổi search_path).
    fn queryNode(self: *Node, sql: []const u8, out: *Result) Error!void {
        if (self.remote) return self.runRemote(sql, out);
        return self.run(sql, out);
    }

    pub fn readOffset(self: *Node) Error!Offset {
        var b: [200]u8 = undefined;
        var r: Result = undefined;
        try self.queryNode(std.fmt.bufPrint(&b, "SELECT lsn::VARCHAR, stream_id FROM {s} LIMIT 1", .{self.offsetTable()}) catch return error.QueryFailed, &r);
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

    /// Node hỗ trợ transaction nhiều lời gọi (cục bộ). Node từ xa: mỗi lời gọi là một phiên riêng.
    pub fn canSpanTxn(self: *const Node) bool {
        return !self.remote;
    }

    /// Áp một lô câu lệnh trong MỘT transaction cùng `_sync_offset`. Lỗi thì không đổi gì.
    pub fn applyBatch(self: *Node, stmts: []const []const u8, lsn: u64, stream_id: []const u8) Error!void {
        var b: [300]u8 = undefined;
        const upd = std.fmt.bufPrint(&b, "UPDATE {s} SET lsn = {d}, stream_id = '{s}'", .{ self.offsetTable(), lsn, stream_id }) catch return error.QueryFailed;
        if (self.remote) {
            var aw = std.Io.Writer.Allocating.init(heap);
            defer aw.deinit();
            const w = &aw.writer;
            w.writeAll("BEGIN;\n") catch return error.OutOfMemory;
            for (stmts) |s| {
                w.writeAll(s) catch return error.OutOfMemory;
                w.writeAll(";\n") catch return error.OutOfMemory;
            }
            w.print("{s};\nCOMMIT;", .{upd}) catch return error.OutOfMemory;
            return self.execNode(aw.written());
        }
        try self.exec("BEGIN");
        errdefer self.exec("ROLLBACK") catch {};
        for (stmts) |s| try self.exec(s);
        try self.exec(upd);
        try self.exec("COMMIT");
    }
};

// ---------------- tests (DuckDB thật, node cục bộ trong bộ nhớ) ----------------
fn memNode() !Node {
    return Node.open(.{ .name = "t", .uri = ":memory:", .token = null }, null);
}

test "mở node cục bộ, tạo _sync_offset, đọc lại" {
    var n = try memNode();
    defer n.close();
    try n.ensureOffsetTable();
    try n.ensureOffsetTable(); // idempotent: vẫn chỉ một dòng
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 0), off.lsn);
    try std.testing.expectEqualStrings("", off.streamId());
    var r: Node.Result = undefined;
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
    }, 99, "5-1");
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 99), off.lsn);
    try std.testing.expectEqualStrings("5-1", off.streamId());
    var r: Node.Result = undefined;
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
    }, 99, "5-1"));
    try std.testing.expect(n.lastError().len > 0);
    const off = try n.readOffset();
    try std.testing.expectEqual(@as(u64, 0), off.lsn);
    var r: Node.Result = undefined;
    try n.run("SELECT count(*) FROM node.main.t", &r);
    defer r.deinit();
    const t = r.text(0, 0).?;
    defer r.freeText(t);
    try std.testing.expectEqualStrings("0", t);
    // kết nối vẫn dùng được sau lỗi
    try n.applyBatch(&.{"INSERT INTO node.main.t VALUES (2, 'x')"}, 100, "6-0");
}

test "NULL và lỗi cú pháp" {
    var n = try memNode();
    defer n.close();
    var r: Node.Result = undefined;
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

// ---------------- Quack thật: máy chủ và client cùng trong tiến trình test ----------------
const quack_dir = "/opt/duckdb/extensions";

/// Dựng một máy chủ Quack cục bộ trên cổng `port`. Bỏ qua test nếu không có extension.
pub const TestServer = struct {
    n: Node,

    pub fn start(port: u16, token: []const u8) !TestServer {
        var n = Node.open(.{ .name = "srv", .uri = ":memory:", .token = null }, null) catch return error.SkipZigTest;
        errdefer n.close();
        var b: [300]u8 = undefined;
        n.exec(std.fmt.bufPrint(&b, "SET extension_directory='{s}'", .{quack_dir}) catch unreachable) catch return error.SkipZigTest;
        n.exec("LOAD quack") catch return error.SkipZigTest;
        n.exec(std.fmt.bufPrint(&b, "CALL quack_serve('quack:localhost:{d}', token='{s}')", .{ port, token }) catch unreachable) catch return error.SkipZigTest;
        return .{ .n = n };
    }

    pub fn stop(self: *TestServer) void {
        self.n.close();
    }
};

fn remoteClient(port: u16) !Node {
    var uri_buf: [64]u8 = undefined;
    const uri = std.fmt.bufPrint(&uri_buf, "quack:localhost:{d}", .{port}) catch unreachable;
    // uri phải sống lâu hơn Node: dùng bộ đệm tĩnh của test
    const S = struct {
        var store: [64]u8 = undefined;
    };
    @memcpy(S.store[0..uri.len], uri);
    return Node.open(.{ .name = "r", .uri = S.store[0..uri.len], .token = "tokn" }, quack_dir);
}

test "Quack thật: UPDATE/DELETE/DDL, lô nguyên tử, offset" {
    var srv = try TestServer.start(19501, "tokn");
    defer srv.stop();
    var cl = try remoteClient(19501);
    defer cl.close();
    try std.testing.expect(cl.remote);
    try std.testing.expectEqualStrings("", cl.sqlCatalog());
    try cl.ensureOffsetTable();
    try cl.execNode("CREATE SCHEMA IF NOT EXISTS public");
    try cl.execNode("CREATE TABLE IF NOT EXISTS public.t(id INTEGER PRIMARY KEY, v VARCHAR)");

    try cl.applyBatch(&.{
        "INSERT OR REPLACE INTO \"public\".\"t\" (\"id\", \"v\") VALUES ('1', 'a')",
        "INSERT OR REPLACE INTO \"public\".\"t\" (\"id\", \"v\") VALUES ('2', 'it''s')",
        "UPDATE \"public\".\"t\" SET \"v\" = 'sua' WHERE \"id\" = '1'", // UPDATE: ATTACH Quack không làm được
        "DELETE FROM \"public\".\"t\" WHERE \"id\" = '2'",
        "ALTER TABLE \"public\".\"t\" ADD COLUMN IF NOT EXISTS z INTEGER",
    }, 123, "9-0");
    var off = try cl.readOffset();
    try std.testing.expectEqual(@as(u64, 123), off.lsn);
    try std.testing.expectEqualStrings("9-0", off.streamId());
    var r: Node.Result = undefined;
    try cl.query("SELECT id, v FROM t ORDER BY id", &r); // search_path -> public
    try std.testing.expectEqual(@as(usize, 1), r.rows());
    const v = r.text(1, 0).?;
    try std.testing.expectEqualStrings("sua", v);
    r.freeText(v);
    r.deinit();

    // lô lỗi: không đổi dữ liệu lẫn offset, kết nối dùng tiếp được
    try std.testing.expectError(error.QueryFailed, cl.applyBatch(&.{
        "UPDATE \"public\".\"t\" SET \"v\" = 'hong' WHERE \"id\" = '1'",
        "INSERT INTO \"public\".\"khong_co\" VALUES (1)",
    }, 200, "10-0"));
    off = try cl.readOffset();
    try std.testing.expectEqual(@as(u64, 123), off.lsn);
    try cl.query("SELECT v FROM t WHERE id = 1", &r);
    const v2 = r.text(0, 0).?;
    try std.testing.expectEqualStrings("sua", v2);
    r.freeText(v2);
    r.deinit();
    try cl.applyBatch(&.{"UPDATE \"public\".\"t\" SET \"v\" = 'ok' WHERE \"id\" = '1'"}, 201, "11-0");
    try std.testing.expectEqual(@as(u64, 201), (try cl.readOffset()).lsn);
}

test "Quack thật: token sai bị từ chối ngay khi mở" {
    var srv = try TestServer.start(19502, "dung");
    defer srv.stop();
    try std.testing.expectError(error.QueryFailed, Node.open(.{ .name = "x", .uri = "quack:localhost:19502", .token = "sai" }, quack_dir));
}
