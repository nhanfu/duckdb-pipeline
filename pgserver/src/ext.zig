const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const common = @import("common.zig");
const session = @import("session.zig");
const listout = @import("listout.zig");

pub const Reader = struct {
    b: []const u8,
    pos: usize = 0,

    pub fn byte(self: *Reader) ?u8 {
        if (self.pos >= self.b.len) return null;
        self.pos += 1;
        return self.b[self.pos - 1];
    }

    pub fn u16v(self: *Reader) ?u16 {
        if (self.pos + 2 > self.b.len) return null;
        const v = std.mem.readInt(u16, self.b[self.pos..][0..2], .big);
        self.pos += 2;
        return v;
    }

    pub fn i32v(self: *Reader) ?i32 {
        if (self.pos + 4 > self.b.len) return null;
        const v = std.mem.readInt(i32, self.b[self.pos..][0..4], .big);
        self.pos += 4;
        return v;
    }

    pub fn str(self: *Reader) ?[]const u8 {
        const end = std.mem.indexOfScalarPos(u8, self.b, self.pos, 0) orelse return null;
        const v = self.b[self.pos..end];
        self.pos = end + 1;
        return v;
    }

    pub fn bytes(self: *Reader, n: usize) ?[]const u8 {
        if (self.pos + n > self.b.len) return null;
        const v = self.b[self.pos .. self.pos + n];
        self.pos += n;
        return v;
    }
};

pub const Stmt = struct { sql: []const u8, oids: []const u32 };

pub const Portal = struct { sql: []const u8, oids: []const u32, params: []const ?[]const u8 };

pub const Ext = struct {
    arena: std.heap.ArenaAllocator,
    stmts: std.StringHashMapUnmanaged(Stmt) = .empty,
    portals: std.StringHashMapUnmanaged(Portal) = .empty,
    skip: bool = false,

    pub fn init() Ext {
        return .{ .arena = std.heap.ArenaAllocator.init(common.gpa) };
    }

    pub fn deinit(self: *Ext) void {
        self.arena.deinit();
    }

    pub fn alloc(self: *Ext) std.mem.Allocator {
        return self.arena.allocator();
    }
};

pub fn emptyMsg(out: *std.ArrayList(u8), tag: u8) !void {
    try out.append(common.gpa, tag);
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, 4, .big);
    try out.appendSlice(common.gpa, &b);
}

pub fn extFail(sess: *session.Session, out: *std.ArrayList(u8), txn: u8, code: []const u8, msg: []const u8) !u8 {
    try wire.errorResponse(out, common.gpa, code, msg);
    sess.ext.skip = true;
    return common.failed(txn);
}

pub fn extParse(sess: *session.Session, out: *std.ArrayList(u8), txn: u8, body: []const u8) !u8 {
    var r = Reader{ .b = body };
    const name = r.str() orelse return extFail(sess, out, txn, "08P01", "bad Parse message");
    const sql = r.str() orelse return extFail(sess, out, txn, "08P01", "bad Parse message");
    const n = r.u16v() orelse return extFail(sess, out, txn, "08P01", "bad Parse message");
    const al = sess.ext.alloc();
    const oids = try al.alloc(u32, n);
    for (oids) |*o| {
        const v = r.i32v() orelse return extFail(sess, out, txn, "08P01", "bad Parse message");
        o.* = @bitCast(v);
    }
    if (name.len > 0 and sess.ext.stmts.contains(name)) {
        const msg = try std.fmt.allocPrint(common.gpa, "prepared statement \"{s}\" already exists", .{name});
        defer common.gpa.free(msg);
        return extFail(sess, out, txn, "42P05", msg);
    }
    var check: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&check);
    const perr = try prepareText(al, sess.conn, sql, &check);
    if (perr.len > 0) return extFail(sess, out, txn, "42601", perr);
    try sess.ext.stmts.put(al, try al.dupe(u8, name), .{ .sql = try al.dupe(u8, sql), .oids = oids });
    try emptyMsg(out, '1');
    return txn;
}

pub fn extBind(sess: *session.Session, out: *std.ArrayList(u8), txn: u8, body: []const u8) !u8 {
    var r = Reader{ .b = body };
    const portal = r.str() orelse return extFail(sess, out, txn, "08P01", "bad Bind message");
    const stmt_name = r.str() orelse return extFail(sess, out, txn, "08P01", "bad Bind message");
    const nfmt = r.u16v() orelse return extFail(sess, out, txn, "08P01", "bad Bind message");
    var binary = false;
    var i: usize = 0;
    while (i < nfmt) : (i += 1) {
        if ((r.u16v() orelse return extFail(sess, out, txn, "08P01", "bad Bind message")) != 0) binary = true;
    }
    const nparams = r.u16v() orelse return extFail(sess, out, txn, "08P01", "bad Bind message");
    const al = sess.ext.alloc();
    const values = try al.alloc(?[]const u8, nparams);
    for (values) |*v| {
        const len = r.i32v() orelse return extFail(sess, out, txn, "08P01", "bad Bind message");
        if (len < 0) {
            v.* = null;
        } else {
            const raw = r.bytes(@intCast(len)) orelse return extFail(sess, out, txn, "08P01", "bad Bind message");
            v.* = try al.dupe(u8, raw);
        }
    }
    const nres = r.u16v() orelse return extFail(sess, out, txn, "08P01", "bad Bind message");
    i = 0;
    while (i < nres) : (i += 1) {
        if ((r.u16v() orelse return extFail(sess, out, txn, "08P01", "bad Bind message")) != 0) binary = true;
    }
    if (binary) return extFail(sess, out, txn, "0A000", "binary parameters and results are not implemented yet");
    const st = sess.ext.stmts.get(stmt_name) orelse {
        const msg = try std.fmt.allocPrint(common.gpa, "prepared statement \"{s}\" does not exist", .{stmt_name});
        defer common.gpa.free(msg);
        return extFail(sess, out, txn, "26000", msg);
    };
    try sess.ext.portals.put(al, try al.dupe(u8, portal), .{ .sql = st.sql, .oids = st.oids, .params = values });
    try emptyMsg(out, '2');
    return txn;
}

pub fn prepareText(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8, stmt: *c.duckdb_prepared_statement) ![]const u8 {
    const z = try a.allocSentinel(u8, sql.len, 0);
    @memcpy(z[0..sql.len], sql);
    if (c.duckdb_prepare(conn, z.ptr, stmt) != c.DuckDBSuccess) {
        return a.dupe(u8, std.mem.span(c.duckdb_prepare_error(stmt.*)));
    }
    return "";
}

pub fn oidOfParam(t: c.duckdb_type) u32 {
    return switch (t) {
        c.DUCKDB_TYPE_BIGINT => 20,
        c.DUCKDB_TYPE_INTEGER => 23,
        c.DUCKDB_TYPE_SMALLINT => 21,
        c.DUCKDB_TYPE_BOOLEAN => 16,
        c.DUCKDB_TYPE_DOUBLE => 701,
        c.DUCKDB_TYPE_FLOAT => 700,
        else => 25,
    };
}

pub fn extDescribe(a: std.mem.Allocator, sess: *session.Session, out: *std.ArrayList(u8), txn: u8, body: []const u8) !u8 {
    var r = Reader{ .b = body };
    const kind = r.byte() orelse return extFail(sess, out, txn, "08P01", "bad Describe message");
    const name = r.str() orelse return extFail(sess, out, txn, "08P01", "bad Describe message");
    const sql = switch (kind) {
        'S' => (sess.ext.stmts.get(name) orelse return extFail(sess, out, txn, "26000", "prepared statement does not exist")).sql,
        'P' => (sess.ext.portals.get(name) orelse return extFail(sess, out, txn, "34000", "portal does not exist")).sql,
        else => return extFail(sess, out, txn, "08P01", "bad Describe message"),
    };
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    const perr = try prepareText(a, sess.conn, sql, &stmt);
    if (perr.len > 0) return extFail(sess, out, txn, common.sqlStateOf(perr), common.messageOf(common.sqlStateOf(perr), perr));

    if (kind == 'S') {
        const n: usize = @intCast(c.duckdb_nparams(stmt));
        const declared = sess.ext.stmts.get(name).?.oids;
        try wire.writeInt16(out, common.gpa, @intCast(n));
        for (0..n) |i| {
            const oid: u32 = if (i < declared.len and declared[i] != 0) declared[i] else oidOfParam(c.duckdb_param_type(stmt, @intCast(i + 1)));
            try wire.writeInt32(out, common.gpa, oid);
        }
    }
    if (c.duckdb_prepared_statement_type(stmt) != c.DUCKDB_STATEMENT_TYPE_SELECT) {
        try emptyMsg(out, 'n');
        return txn;
    }
    const ncols: usize = @intCast(c.duckdb_prepared_statement_column_count(stmt));
    const cols = try a.alloc(wire.Column, ncols);
    for (cols, 0..) |*col, i| col.* = .{
        .name = std.mem.span(c.duckdb_prepared_statement_column_name(stmt, @intCast(i))),
        .oid = preparedOid(stmt, i),
    };
    try wire.rowDescription(out, common.gpa, cols);
    return txn;
}

pub const BindError = struct { code: []const u8, msg: []const u8 };

pub fn bindParams(stmt: c.duckdb_prepared_statement, oids: []const u32, params: []const ?[]const u8) ?BindError {
    const n: usize = @intCast(c.duckdb_nparams(stmt));
    if (n > params.len) return .{ .code = "08P01", .msg = "wrong number of parameters" };
    for (0..n) |i| {
        const idx: c.idx_t = @intCast(i + 1);
        const v = params[i] orelse {
            _ = c.duckdb_bind_null(stmt, idx);
            continue;
        };
        const oid: u32 = if (i < oids.len) oids[i] else 0;
        switch (oid) {
            20, 21, 23 => {
                const x = std.fmt.parseInt(i64, v, 10) catch return .{ .code = "22P02", .msg = "invalid input syntax for an integer" };
                _ = c.duckdb_bind_int64(stmt, idx, x);
            },
            700, 701 => {
                const x = std.fmt.parseFloat(f64, v) catch return .{ .code = "22P02", .msg = "invalid input syntax for a float" };
                _ = c.duckdb_bind_double(stmt, idx, x);
            },
            16 => {
                const b = if (std.ascii.eqlIgnoreCase(v, "t") or std.ascii.eqlIgnoreCase(v, "true")) true else if (std.ascii.eqlIgnoreCase(v, "f") or std.ascii.eqlIgnoreCase(v, "false")) false else return .{ .code = "22P02", .msg = "invalid input syntax for type boolean" };
                _ = c.duckdb_bind_boolean(stmt, idx, b);
            },
            else => _ = c.duckdb_bind_varchar_length(stmt, idx, v.ptr, v.len),
        }
    }
    return null;
}

pub fn extExecute(a: std.mem.Allocator, sess: *session.Session, out: *std.ArrayList(u8), txn_in: u8, body: []const u8) !u8 {
    var txn = txn_in;
    var r = Reader{ .b = body };
    const name = r.str() orelse return extFail(sess, out, txn, "08P01", "bad Execute message");
    _ = r.i32v() orelse return extFail(sess, out, txn, "08P01", "bad Execute message");
    const portal = sess.ext.portals.get(name) orelse return extFail(sess, out, txn, "34000", "portal does not exist");
    const tag = common.txnTag(portal.sql);
    if (txn == 'E' and tag != .rollback and tag != .end) return extFail(sess, out, txn, "25P02", "current transaction is aborted, commands ignored until end of transaction block");

    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    const perr = try prepareText(a, sess.conn, portal.sql, &stmt);
    if (perr.len > 0) return extFail(sess, out, txn, common.sqlStateOf(perr), common.messageOf(common.sqlStateOf(perr), perr));

    if (c.duckdb_nparams(stmt) != portal.params.len) return extFail(sess, out, txn, "08P01", "wrong number of parameters");
    if (bindParams(stmt, portal.oids, portal.params)) |e| return extFail(sess, out, txn, e.code, e.msg);

    if (txn == 'E' and tag == .end) {
        var res: c.duckdb_result = undefined;
        _ = c.duckdb_query(sess.conn, "ROLLBACK", &res);
        c.duckdb_destroy_result(&res);
        try wire.commandComplete(out, common.gpa, "ROLLBACK");
        return 'I';
    }
    try session.lockWrites(a, sess, portal.sql, portal.oids, portal.params);
    const kind = c.duckdb_prepared_statement_type(stmt);
    var res: c.duckdb_result = undefined;
    const streamed = listout.hasList(stmt);
    if (listout.execute(stmt, &res) != c.DuckDBSuccess) {
        const msg = try a.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
        c.duckdb_destroy_result(&res);
        return extFail(sess, out, txn, common.sqlStateOf(msg), common.messageOf(common.sqlStateOf(msg), msg));
    }
    defer c.duckdb_destroy_result(&res);
    try session.writeResult(a, out, &res, kind, portal.sql, false, streamed);
    switch (tag) {
        .begin => txn = 'T',
        .end, .rollback => txn = 'I',
        .other => {},
    }
    return txn;
}

pub fn extClose(sess: *session.Session, out: *std.ArrayList(u8), txn: u8, body: []const u8) !u8 {
    var r = Reader{ .b = body };
    const kind = r.byte() orelse return extFail(sess, out, txn, "08P01", "bad Close message");
    const name = r.str() orelse return extFail(sess, out, txn, "08P01", "bad Close message");
    switch (kind) {
        'S' => _ = sess.ext.stmts.remove(name),
        'P' => _ = sess.ext.portals.remove(name),
        else => return extFail(sess, out, txn, "08P01", "bad Close message"),
    }
    try emptyMsg(out, '3');
    return txn;
}

fn preparedOid(stmt: c.duckdb_prepared_statement, i: usize) u32 {
    var lt = c.duckdb_prepared_statement_column_logical_type(stmt, @intCast(i));
    defer c.duckdb_destroy_logical_type(&lt);
    return common.logicalOid(lt, c.duckdb_prepared_statement_column_type(stmt, @intCast(i)));
}
