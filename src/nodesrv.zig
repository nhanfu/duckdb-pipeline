const std = @import("std");
const c = @import("c");
const wire = @import("client/wire.zig");
const Allocator = std.mem.Allocator;

pub const Server = struct {
    gpa: Allocator,
    db: c.duckdb_database = null,
    conn: c.duckdb_connection = null,
    token: []const u8,

    pub fn open(gpa: Allocator, path: [:0]const u8, token: []const u8) !Server {
        var s = Server{ .gpa = gpa, .token = token };
        errdefer s.close();
        if (c.duckdb_open(path.ptr, &s.db) != c.DuckDBSuccess) return error.OpenFailed;
        if (c.duckdb_connect(s.db, &s.conn) != c.DuckDBSuccess) return error.OpenFailed;
        return s;
    }

    pub fn close(self: *Server) void {
        if (self.conn != null) c.duckdb_disconnect(&self.conn);
        if (self.db != null) c.duckdb_close(&self.db);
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
        const z = self.gpa.dupeSentinel(u8, req.sql, 0) catch return;
        defer self.gpa.free(z);
        var r: c.duckdb_result = std.mem.zeroes(c.duckdb_result);
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(self.conn, z.ptr, &r) != c.DuckDBSuccess) {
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

    pub fn serve(self: *Server, lfd: c_int, limit: ?usize) void {
        var served: usize = 0;
        while (true) {
            if (limit) |l| if (served >= l) return;
            const fd = c.accept(lfd, null, null);
            if (fd < 0) continue;
            self.handle(fd);
            _ = c.close(fd);
            served += 1;
        }
    }
};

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
