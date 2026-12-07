const std = @import("std");
const c = @import("c");

fn bufZ(buf: []u8, comptime fmt: []const u8, args: anytype) error{NoSpaceLeft}![:0]const u8 {
    const s = try std.fmt.bufPrint(buf, fmt ++ "\x00", args);
    return s[0 .. s.len - 1 :0];
}
const Allocator = std.mem.Allocator;

pub const control_sql =
    \\CREATE SCHEMA IF NOT EXISTS duck_ctl;
    \\CREATE UNLOGGED TABLE IF NOT EXISTS duck_ctl.node_status(name text PRIMARY KEY, applied bigint NOT NULL DEFAULT 0,
    \\  seen_ms bigint NOT NULL DEFAULT 0, pos bigint NOT NULL DEFAULT 0);
    \\CREATE UNLOGGED TABLE IF NOT EXISTS duck_ctl.relay_status(k text PRIMARY KEY, v text NOT NULL);
    \\CREATE TABLE IF NOT EXISTS duck_ctl.node_flag(name text PRIMARY KEY, removed boolean NOT NULL DEFAULT false);
    \\CREATE TABLE IF NOT EXISTS duck_ctl.scope(k text PRIMARY KEY, v text NOT NULL);
;

pub const Error = error{ ControlDown, OutOfMemory };

/// Kết nối Postgres giữ trạng thái điều khiển (`duck_ctl`) để các node và `duckctl` cùng đọc.
/// Không thread-safe: người gọi phải giữ khóa của Bus.
pub const Control = struct {
    gpa: Allocator,
    conn: ?*c.PGconn = null,
    err: [256]u8 = undefined,
    err_len: usize = 0,

    pub fn deinit(self: *Control) void {
        if (self.conn) |cn| c.PQfinish(cn);
        self.conn = null;
    }

    pub fn errorMessage(self: *const Control) []const u8 {
        return self.err[0..self.err_len];
    }

    fn setErr(self: *Control, msg: [*c]const u8) void {
        const s = std.mem.trim(u8, std.mem.span(msg), " \n");
        const k = @min(s.len, self.err.len);
        @memcpy(self.err[0..k], s[0..k]);
        self.err_len = k;
    }

    fn fail(self: *Control, conn: *c.PGconn, r: ?*c.PGresult) Error {
        if (r) |res| self.setErr(c.PQresultErrorMessage(res)) else self.setErr(c.PQerrorMessage(conn));
        return error.ControlDown;
    }

    pub fn attach(self: *Control, conninfo: [:0]const u8) Error!void {
        self.err_len = 0;
        const conn = c.PQconnectdb(conninfo.ptr) orelse return error.ControlDown;
        if (c.PQstatus(conn) != c.CONNECTION_OK) {
            self.setErr(c.PQerrorMessage(conn));
            c.PQfinish(conn);
            return error.ControlDown;
        }
        self.conn = conn;
        try self.exec("SELECT set_config('duck.route_reads', 'off', false)", &.{});
        try self.exec(control_sql, &.{});
    }

    pub fn exec(self: *Control, sql: [:0]const u8, params: []const []const u8) Error!void {
        const conn = self.conn orelse return;
        self.err_len = 0;
        if (params.len == 0) {
            const r = c.PQexec(conn, sql.ptr);
            defer if (r) |res| c.PQclear(res);
            if (r == null) return self.fail(conn, null);
            switch (c.PQresultStatus(r.?)) {
                c.PGRES_COMMAND_OK, c.PGRES_TUPLES_OK => return,
                else => return self.fail(conn, r),
            }
        }
        var zs: [8][:0]u8 = undefined;
        var vals: [8][*c]const u8 = undefined;
        var made: usize = 0;
        defer for (zs[0..made]) |z| self.gpa.free(z);
        for (params, 0..) |p, i| {
            zs[i] = std.fmt.allocPrintSentinel(self.gpa, "{s}", .{p}, 0) catch return error.OutOfMemory;
            vals[i] = zs[i].ptr;
            made += 1;
        }
        const r = c.PQexecParams(conn, sql.ptr, @intCast(params.len), null, &vals, null, null, 0);
        defer if (r) |res| c.PQclear(res);
        if (r == null) return self.fail(conn, null);
        switch (c.PQresultStatus(r.?)) {
            c.PGRES_COMMAND_OK, c.PGRES_TUPLES_OK => {},
            else => return self.fail(conn, r),
        }
    }

    pub fn setFlag(self: *Control, name: []const u8, removed: bool) Error!void {
        const v: []const u8 = if (removed) "true" else "false";
        try self.exec("INSERT INTO duck_ctl.node_flag(name, removed) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET removed = EXCLUDED.removed", &.{ name, v });
    }

    pub fn setConfirmed(self: *Control, lsn: u64) Error!void {
        var b: [24]u8 = undefined;
        const s = bufZ(&b, "{d}", .{lsn}) catch unreachable;
        try self.exec("INSERT INTO duck_ctl.relay_status(k, v) VALUES ('confirmed', $1) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v", &.{s});
    }

    pub fn writeStatus(self: *Control, name: []const u8, applied: u64, seen_ms: i64, pos: u64) Error!void {
        var a: [24]u8 = undefined;
        var s: [24]u8 = undefined;
        var p: [24]u8 = undefined;
        const av = bufZ(&a, "{d}", .{applied}) catch unreachable;
        const sv = bufZ(&s, "{d}", .{seen_ms}) catch unreachable;
        const pv = bufZ(&p, "{d}", .{pos}) catch unreachable;
        try self.exec(
            \\INSERT INTO duck_ctl.node_status(name, applied, seen_ms, pos) VALUES ($1, $2, $3, $4)
            \\ON CONFLICT (name) DO UPDATE SET applied = EXCLUDED.applied, seen_ms = EXCLUDED.seen_ms, pos = EXCLUDED.pos
        , &.{ name, av, sv, pv });
    }

    /// Tên các node đang bị đánh dấu removed. Người gọi giải phóng từng tên và slice.
    pub fn removedNames(self: *Control, a: Allocator) Error![][]u8 {
        const conn = self.conn orelse return a.alloc([]u8, 0) catch return error.OutOfMemory;
        self.err_len = 0;
        const r = c.PQexec(conn, "SELECT name FROM duck_ctl.node_flag WHERE removed");
        defer if (r) |res| c.PQclear(res);
        if (r == null) return self.fail(conn, null);
        if (c.PQresultStatus(r.?) != c.PGRES_TUPLES_OK) return self.fail(conn, r);
        var out: std.ArrayList([]u8) = .empty;
        errdefer {
            for (out.items) |n| a.free(n);
            out.deinit(a);
        }
        for (0..@intCast(c.PQntuples(r.?))) |i| {
            const name = std.mem.span(c.PQgetvalue(r.?, @intCast(i), 0));
            out.append(a, a.dupe(u8, name) catch return error.OutOfMemory) catch return error.OutOfMemory;
        }
        return out.toOwnedSlice(a) catch return error.OutOfMemory;
    }
};
