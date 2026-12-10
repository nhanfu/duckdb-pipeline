const std = @import("std");
const c = @import("c");
const dblock = @import("dblock.zig");
const partmanager = @import("partmanager.zig");
const handlers = @import("../handlers/handlers.zig");

const gpa = std.heap.c_allocator;

var g_db: c.duckdb_database = null;
var g_token: []const u8 = "";

const Session = struct {
    conn: c.duckdb_connection,
    in_txn: bool = false,
    pending_ddl: handlers.Pending = .empty,
};

pub const Config = struct {
    host: []const u8,
    port: u16,
    token: []const u8,
    db: c.duckdb_database,
};

pub fn start(cfg: Config) void {
    g_db = cfg.db;
    g_token = cfg.token;
    const lfd = c.socket(c.AF_INET, c.SOCK_STREAM, 0);
    if (lfd < 0) fatal("cannot create socket");
    var yes: c_int = 1;
    _ = c.setsockopt(lfd, c.SOL_SOCKET, c.SO_REUSEADDR, &yes, @sizeOf(c_int));
    var addr = std.mem.zeroes(c.struct_sockaddr_in);
    addr.sin_family = c.AF_INET;
    addr.sin_port = std.mem.nativeToBig(u16, cfg.port);
    const host = std.fmt.allocPrintSentinel(gpa, "{s}", .{cfg.host}, 0) catch fatal("out of memory");
    if (c.inet_pton(c.AF_INET, host.ptr, &addr.sin_addr) != 1) fatal("invalid host");
    if (c.bind(lfd, @ptrCast(&addr), @sizeOf(c.struct_sockaddr_in)) != 0) fatal("cannot bind the SQL port");
    if (c.listen(lfd, 16) != 0) fatal("cannot listen");
    var tid: c.pthread_t = undefined;
    if (c.pthread_create(&tid, null, acceptLoop, @ptrFromInt(@as(usize, @intCast(lfd)))) != 0) fatal("cannot create listener thread");
    _ = c.pthread_detach(tid);
}

fn fatal(msg: []const u8) noreturn {
    std.debug.print("error: {s}\n", .{msg});
    std.process.exit(1);
}

fn acceptLoop(arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    const lfd: c_int = @intCast(@intFromPtr(arg));
    while (true) {
        const cfd = c.accept(lfd, null, null);
        if (cfd < 0) continue;
        var tid: c.pthread_t = undefined;
        if (c.pthread_create(&tid, null, clientMain, @ptrFromInt(@as(usize, @intCast(cfd)))) != 0) {
            _ = c.close(cfd);
            continue;
        }
        _ = c.pthread_detach(tid);
    }
    return null;
}

fn readAll(fd: c_int, buf: []u8) bool {
    var off: usize = 0;
    while (off < buf.len) {
        const n = c.recv(fd, @ptrCast(buf.ptr + off), buf.len - off, 0);
        if (n <= 0) return false;
        off += @intCast(n);
    }
    return true;
}

pub fn writeAll(fd: c_int, buf: []const u8) bool {
    var off: usize = 0;
    while (off < buf.len) {
        const n = c.send(fd, @ptrCast(buf.ptr + off), buf.len - off, 0);
        if (n <= 0) return false;
        off += @intCast(n);
    }
    return true;
}

fn sendFrame(fd: c_int, kind: u8, payload: []const u8) bool {
    var hdr: [5]u8 = undefined;
    hdr[0] = kind;
    std.mem.writeInt(u32, hdr[1..5], @intCast(payload.len), .big);
    return writeAll(fd, &hdr) and writeAll(fd, payload);
}

pub const Request = struct {
    out: Out,
    conn: c.duckdb_connection,
    sql: []const u8,
    a: std.mem.Allocator,
    in_txn: bool,
    ctx: *partmanager.Ctx,
};

pub const Out = struct {
    fd: c_int,
    buf: ?*std.ArrayList(u8) = null,
    a: std.mem.Allocator,

    pub fn frame(self: Out, kind: u8, payload: []const u8) bool {
        const b = self.buf orelse return sendFrame(self.fd, kind, payload);
        var hdr: [5]u8 = undefined;
        hdr[0] = kind;
        std.mem.writeInt(u32, hdr[1..5], @intCast(payload.len), .big);
        b.appendSlice(self.a, &hdr) catch return false;
        b.appendSlice(self.a, payload) catch return false;
        return true;
    }
};

fn recvFrame(fd: c_int, a: std.mem.Allocator) !struct { kind: u8, payload: []u8 } {
    var hdr: [5]u8 = undefined;
    if (!readAll(fd, &hdr)) return error.Closed;
    const len = std.mem.readInt(u32, hdr[1..5], .big);
    if (len > 16 * 1024 * 1024) return error.TooLarge;
    const payload = try a.alloc(u8, len);
    if (!readAll(fd, payload)) return error.Closed;
    return .{ .kind = hdr[0], .payload = payload };
}

fn clientMain(arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    const fd: c_int = @intCast(@intFromPtr(arg));
    defer _ = c.close(fd);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var sess: Session = .{ .conn = undefined };
    dblock.lock();
    const opened = c.duckdb_connect(g_db, &sess.conn);
    dblock.unlock();
    if (opened != c.DuckDBSuccess) return null;
    defer {
        dblock.lock();
        if (sess.in_txn) {
            var r: c.duckdb_result = undefined;
            _ = c.duckdb_query(sess.conn, "ROLLBACK", &r);
            c.duckdb_destroy_result(&r);
        }
        c.duckdb_disconnect(&sess.conn);
        dblock.unlock();
        handlers.dropPending(&sess.pending_ddl);
        sess.pending_ddl.deinit(gpa);
    }
    serve(fd, &arena, &sess) catch {};
    return null;
}

fn serve(fd: c_int, arena: *std.heap.ArenaAllocator, sess: *Session) !void {
    const a = arena.allocator();
    const auth = try recvFrame(fd, a);
    if (auth.kind != 'A' or !std.mem.eql(u8, auth.payload, g_token)) {
        _ = sendFrame(fd, 'E', "authentication failed");
        return;
    }
    if (!sendFrame(fd, 'O', "")) return;
    while (true) {
        _ = arena.reset(.retain_capacity);
        const req = try recvFrame(fd, a);
        switch (req.kind) {
            'Q' => if (!query(fd, sess, req.payload, a)) return,
            'X' => return,
            else => {
                _ = sendFrame(fd, 'E', "unknown command");
                return;
            },
        }
    }
}

fn singleStatement(sql: []const u8) bool {
    const t = std.mem.trim(u8, sql, " \t\r\n;");
    return std.mem.indexOfScalar(u8, t, ';') == null;
}

pub fn firstWord(sql: []const u8) []const u8 {
    const t = std.mem.trimStart(u8, sql, " \t\r\n(");
    const end = std.mem.indexOfAny(u8, t, " \t\r\n(;") orelse t.len;
    return t[0..end];
}

fn typeName(t: c.duckdb_type) []const u8 {
    return switch (t) {
        c.DUCKDB_TYPE_BOOLEAN => "BOOLEAN",
        c.DUCKDB_TYPE_TINYINT => "TINYINT",
        c.DUCKDB_TYPE_SMALLINT => "SMALLINT",
        c.DUCKDB_TYPE_INTEGER => "INTEGER",
        c.DUCKDB_TYPE_BIGINT => "BIGINT",
        c.DUCKDB_TYPE_FLOAT => "FLOAT",
        c.DUCKDB_TYPE_DOUBLE => "DOUBLE",
        c.DUCKDB_TYPE_TIMESTAMP => "TIMESTAMP",
        c.DUCKDB_TYPE_TIMESTAMP_TZ => "TIMESTAMP_TZ",
        c.DUCKDB_TYPE_DATE => "DATE",
        c.DUCKDB_TYPE_HUGEINT => "HUGEINT",
        c.DUCKDB_TYPE_DECIMAL => "DECIMAL",
        else => "VARCHAR",
    };
}

pub fn anyOf(w: []const u8, words: []const []const u8) bool {
    for (words) |x| if (std.ascii.eqlIgnoreCase(w, x)) return true;
    return false;
}

fn runSql(conn: c.duckdb_connection, zsql: [:0]const u8, r: *c.duckdb_result) c.duckdb_state {
    dblock.lock();
    defer dblock.unlock();
    return c.duckdb_query(conn, zsql.ptr, r);
}

fn control(fd: c_int, sess: *Session, duck_sql: [:0]const u8, tag: []const u8, begin: bool) bool {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (runSql(sess.conn, duck_sql, &r) != c.DuckDBSuccess) {
        sess.in_txn = false;
        handlers.dropPending(&sess.pending_ddl);
        return sendFrame(fd, 'E', std.mem.span(c.duckdb_result_error(&r)));
    }
    sess.in_txn = begin;
    if (std.mem.eql(u8, tag, "COMMIT")) handlers.flushPending(&sess.pending_ddl, sess.conn) else handlers.dropPending(&sess.pending_ddl);
    return sendFrame(fd, 'C', tag);
}

fn query(fd: c_int, sess: *Session, sql: []const u8, a: std.mem.Allocator) bool {
    if (!singleStatement(sql)) return sendFrame(fd, 'E', "only one statement is accepted at a time");
    const w = firstWord(sql);
    if (anyOf(w, &.{ "BEGIN", "START" })) {
        if (sess.in_txn) return sendFrame(fd, 'E', "a transaction is already open");
        return control(fd, sess, "BEGIN TRANSACTION", "BEGIN", true);
    }
    if (anyOf(w, &.{ "COMMIT", "END" })) {
        if (!sess.in_txn) return sendFrame(fd, 'E', "no transaction is open");
        return control(fd, sess, "COMMIT", "COMMIT", false);
    }
    if (anyOf(w, &.{ "ROLLBACK", "ABORT" })) {
        if (!sess.in_txn) return sendFrame(fd, 'C', "ROLLBACK");
        return control(fd, sess, "ROLLBACK", "ROLLBACK", false);
    }
    if (anyOf(w, &.{ "SAVEPOINT", "RELEASE" })) return sendFrame(fd, 'E', "SAVEPOINT is not supported through the SQL endpoint");
    if (handlers.serve(fd, sess.conn, sql, a, sess.in_txn)) |keep| return keep;

    const zsql = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return false;
    var r: c.duckdb_result = undefined;
    const st = runSql(sess.conn, zsql, &r);
    defer c.duckdb_destroy_result(&r);
    if (st != c.DuckDBSuccess) return sendFrame(fd, 'E', std.mem.span(c.duckdb_result_error(&r)));
    if (anyOf(w, &.{ "CREATE", "ALTER", "DROP" })) handlers.afterDdl(&sess.pending_ddl, sess.in_txn, sess.conn, sql);

    const dml = std.ascii.eqlIgnoreCase(w, "INSERT") or std.ascii.eqlIgnoreCase(w, "UPDATE") or std.ascii.eqlIgnoreCase(w, "DELETE") or std.ascii.eqlIgnoreCase(w, "COPY");
    const ncols = c.duckdb_column_count(&r);
    if (ncols > 0 and !dml) return sendRows(.{ .fd = fd, .a = a }, &r);

    const changed: u64 = @intCast(c.duckdb_rows_changed(&r));
    var tag_buf: [64]u8 = undefined;
    const tag = blk: {
        if (std.ascii.eqlIgnoreCase(w, "INSERT")) break :blk std.fmt.bufPrint(&tag_buf, "INSERT 0 {d}", .{changed}) catch "INSERT";
        if (std.ascii.eqlIgnoreCase(w, "UPDATE")) break :blk std.fmt.bufPrint(&tag_buf, "UPDATE {d}", .{changed}) catch "UPDATE";
        if (std.ascii.eqlIgnoreCase(w, "DELETE")) break :blk std.fmt.bufPrint(&tag_buf, "DELETE {d}", .{changed}) catch "DELETE";
        if (std.ascii.eqlIgnoreCase(w, "COPY")) break :blk std.fmt.bufPrint(&tag_buf, "COPY {d}", .{changed}) catch "COPY";
        break :blk std.ascii.upperString(&tag_buf, w);
    };
    return sendFrame(fd, 'C', tag);
}

pub fn sendRows(out: Out, r: *c.duckdb_result) bool {
    const ncols = c.duckdb_column_count(r);
    // TIMESTAMPTZ is not read correctly through the C API (returns 0 or NULL), so report an error instead of a wrong value.
    var i: c.idx_t = 0;
    while (i < ncols) : (i += 1) {
        if (c.duckdb_column_type(r, i) == c.DUCKDB_TYPE_TIMESTAMP_TZ)
            return out.frame('E', "TIMESTAMPTZ columns are not supported through the endpoint yet; use epoch_us(column) or CAST to TIMESTAMP");
    }
    return sendResult(out, r, ncols, c.duckdb_row_count(r));
}

fn sendResult(out: Out, r: *c.duckdb_result, ncols: c.idx_t, rows: c.idx_t) bool {
    const a = out.a;
    var hdr: std.ArrayList(u8) = .empty;
    hdr.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(ncols)))) catch return false;
    var col: c.idx_t = 0;
    while (col < ncols) : (col += 1) {
        const tn = typeName(c.duckdb_column_type(r, col));
        hdr.append(a, @intCast(tn.len)) catch return false;
        hdr.appendSlice(a, tn) catch return false;
        const name = std.mem.span(c.duckdb_column_name(r, col));
        hdr.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(name.len)))) catch return false;
        hdr.appendSlice(a, name) catch return false;
    }
    if (!out.frame('H', hdr.items)) return false;
    var row: c.idx_t = 0;
    while (row < rows) : (row += 1) {
        var payload: std.ArrayList(u8) = .empty;
        payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(ncols)))) catch return false;
        col = 0;
        while (col < ncols) : (col += 1) {
            if (c.duckdb_value_is_null(r, col, row)) {
                payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(i32, -1))) catch return false;
                continue;
            }
            const s = c.duckdb_value_varchar(r, col, row);
            if (s == null) return false;
            const span = std.mem.span(s);
            payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(i32, @intCast(span.len)))) catch return false;
            payload.appendSlice(a, span) catch return false;
            c.duckdb_free(s);
        }
        if (!out.frame('R', payload.items)) return false;
    }
    var tag_buf: [64]u8 = undefined;
    const tag = std.fmt.bufPrint(&tag_buf, "SELECT {d}", .{rows}) catch "SELECT";
    return out.frame('C', tag);
}
