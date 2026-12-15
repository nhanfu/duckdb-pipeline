//! The read endpoint: the PostgreSQL wire protocol, read-only. Clients share the node's DuckDB
//! instance: each client thread opens its own connection to the database the writer keeps. A
//! client sends the token from the read token file as its cleartext password. The TCP listener
//! requires TLS; a Unix socket on the same machine does not. Only SELECT statements run; the
//! file's external access is turned off on each connection. `SHOW duck_position` returns the
//! applied log position, and `SET duck_min_position = N` makes later queries wait until that
//! position is applied.
const std = @import("std");
const c = @import("duckc");
const config = @import("config.zig");
const wire = @import("wire.zig");
const tls = @import("tls.zig");
const replay = @import("replay.zig");

const gpa = std.heap.c_allocator;

pub const Error = error{ NoToken, BadHost, Listen, OutOfMemory, TlsInit, TlsRequired } || std.Io.Dir.ReadFileAllocError;

pub const Shared = struct {
    db: c.duckdb_database,
    applied: *std.atomic.Value(u64),
    token: []const u8,
    max_conn: u32,
    wait_ms: u32 = 10_000,
    idle_ms: u32 = 0,
    active: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
};

/// The token, with surrounding whitespace removed. Empty means the endpoint cannot start.
pub fn loadToken(io: std.Io, a: std.mem.Allocator, path: []const u8) Error![]const u8 {
    if (path.len == 0) return error.NoToken;
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(4096));
    const t = std.mem.trim(u8, raw, " \t\r\n");
    if (t.len == 0) return error.NoToken;
    return t;
}

pub fn serve(io: std.Io, cfg: config.Config, shared: *Shared) Error!void {
    if (cfg.read_tls_cert.len == 0) return error.TlsRequired;
    const addr = std.Io.net.IpAddress.parseIp4(cfg.read_listen_host, cfg.read_listen_port) catch return error.BadHost;
    var server = addr.listen(io, .{ .reuse_address = true }) catch return error.Listen;
    defer server.deinit(io);
    var tls_srv = tls.Server.init(cfg.read_tls_cert, cfg.read_tls_key, cfg.read_client_ca) catch return error.TlsInit;
    defer tls_srv.deinit();
    if (cfg.read_unix.len > 0) {
        std.Io.Dir.cwd().deleteFile(io, cfg.read_unix) catch {};
        const ua = std.Io.net.UnixAddress.init(cfg.read_unix) catch return error.Listen;
        const us = gpa.create(std.Io.net.Server) catch return error.OutOfMemory;
        us.* = ua.listen(io, .{}) catch return error.Listen;
        _ = std.Thread.spawn(.{}, serveOn, .{ io, us, shared, @as(?tls.Server, null), @as(?usize, null) }) catch return error.Listen;
        std.debug.print("duck-node: read endpoint on unix socket {s} (no TLS)\n", .{cfg.read_unix});
    }
    std.debug.print("duck-node: read endpoint listening on {s}:{d} (tls on)\n", .{ cfg.read_listen_host, cfg.read_listen_port });
    serveOn(io, &server, shared, tls_srv, null);
}

/// Accepts clients on a listening socket, one thread per client, up to the configured limit.
/// With `max_clients` set it returns after that many clients have finished (tests use this).
pub fn serveOn(io: std.Io, server: *std.Io.net.Server, shared: *Shared, tls_srv: ?tls.Server, max_clients: ?usize) void {
    var accepted: usize = 0;
    while (max_clients == null or accepted < max_clients.?) {
        var stream = server.accept(io) catch continue;
        accepted += 1;
        if (shared.active.load(.acquire) >= shared.max_conn) {
            refuse(stream.socket.handle);
            stream.close(io);
            continue;
        }
        _ = shared.active.fetchAdd(1, .acq_rel);
        const t = std.Thread.spawn(.{}, clientMain, .{ io, stream, shared, tls_srv }) catch {
            _ = shared.active.fetchSub(1, .acq_rel);
            stream.close(io);
            continue;
        };
        t.detach();
    }
    while (shared.active.load(.acquire) > 0) {
        io.sleep(.fromMilliseconds(5), .real) catch {};
    }
}

fn refuse(fd: c_int) void {
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    wire.errorResponse(&out, gpa, "53300", "too many connections") catch return;
    (tls.Link{ .fd = fd }).writeAll(out.items) catch {};
}

/// A read that waits longer than `ms` fails, so the client is disconnected. Zero means no limit.
fn setIdleTimeout(fd: c_int, ms: u32) void {
    if (ms == 0) return;
    const tv: std.c.timeval = .{ .sec = @intCast(ms / 1000), .usec = @intCast((ms % 1000) * 1000) };
    _ = std.c.setsockopt(fd, std.c.SOL.SOCKET, std.c.SO.RCVTIMEO, &tv, @sizeOf(std.c.timeval));
}

fn clientMain(io: std.Io, stream: std.Io.net.Stream, shared: *Shared, tls_srv: ?tls.Server) void {
    defer _ = shared.active.fetchSub(1, .acq_rel);
    defer stream.close(io);
    setIdleTimeout(stream.socket.handle, shared.idle_ms);
    handle(io, stream.socket.handle, shared, tls_srv) catch |e| {
        std.debug.print("duck-node: client ended: {s}\n", .{@errorName(e)});
    };
}

fn sameBytes(x: []const u8, y: []const u8) bool {
    if (x.len != y.len) return false;
    var d: u8 = 0;
    for (x, y) |p, q| d |= p ^ q;
    return d == 0;
}

test "the token comparison is exact" {
    try std.testing.expect(sameBytes("abc", "abc"));
    try std.testing.expect(!sameBytes("abc", "abd"));
    try std.testing.expect(!sameBytes("abc", "ab"));
}

const Param = struct { data: []u8, binary: bool, oid: u32 };

const Stmt = struct { sql: []u8, oids: []u32 };

fn freeStmt(st: Stmt) void {
    gpa.free(st.sql);
    gpa.free(st.oids);
}

const Portal = struct { sql: []u8, params: []?Param, fmts: []u16 };

const Session = struct {
    conn: c.duckdb_connection,
    min_pos: u64 = 0,
    txn: u8 = 'I',
    stmts: std.StringHashMap(Stmt),
    portals: std.StringHashMap(Portal),

    fn open(db: c.duckdb_database) !Session {
        var conn: c.duckdb_connection = undefined;
        if (c.duckdb_connect(db, &conn) != c.DuckDBSuccess) return error.OpenFailed;
        errdefer c.duckdb_disconnect(&conn);
        if (!exec(conn, "USE duckfile")) return error.OpenFailed;
        if (!exec(conn, "SET enable_external_access = false")) return error.OpenFailed;
        return .{ .conn = conn, .stmts = std.StringHashMap(Stmt).init(gpa), .portals = std.StringHashMap(Portal).init(gpa) };
    }

    fn close(self: *Session) void {
        var it = self.stmts.iterator();
        while (it.next()) |e| {
            gpa.free(e.key_ptr.*);
            freeStmt(e.value_ptr.*);
        }
        self.stmts.deinit();
        var pit = self.portals.iterator();
        while (pit.next()) |e| {
            gpa.free(e.key_ptr.*);
            freePortal(e.value_ptr.*);
        }
        self.portals.deinit();
        c.duckdb_disconnect(&self.conn);
    }
};

/// Tracks BEGIN and COMMIT, so the reply to Sync says whether a transaction is open.
fn noteStatement(sess: *Session, sql: []const u8) void {
    var it = std.mem.tokenizeAny(u8, sql, " \t\r\n;(");
    const w = it.next() orelse return;
    if (std.ascii.eqlIgnoreCase(w, "begin") or std.ascii.eqlIgnoreCase(w, "start")) {
        sess.txn = 'T';
    } else if (std.ascii.eqlIgnoreCase(w, "commit") or std.ascii.eqlIgnoreCase(w, "end") or
        std.ascii.eqlIgnoreCase(w, "rollback") or std.ascii.eqlIgnoreCase(w, "abort"))
    {
        sess.txn = 'I';
    }
}

/// The command tag of a transaction statement (BEGIN, COMMIT or ROLLBACK), or null for others.
fn txnTag(sql: []const u8) ?[]const u8 {
    var it = std.mem.tokenizeAny(u8, sql, " \t\r\n;(");
    const w = it.next() orelse return null;
    if (std.ascii.eqlIgnoreCase(w, "begin") or std.ascii.eqlIgnoreCase(w, "start")) return "BEGIN";
    if (std.ascii.eqlIgnoreCase(w, "commit") or std.ascii.eqlIgnoreCase(w, "end")) return "COMMIT";
    if (std.ascii.eqlIgnoreCase(w, "rollback") or std.ascii.eqlIgnoreCase(w, "abort")) return "ROLLBACK";
    return null;
}

fn noteFailure(sess: *Session) void {
    if (sess.txn == 'T') sess.txn = 'E';
}

/// True when a reply holding whole messages contains an ErrorResponse.
fn hasError(msgs: []const u8) bool {
    var i: usize = 0;
    while (i + 5 <= msgs.len) {
        if (msgs[i] == 'E') return true;
        const n = std.mem.readInt(u32, msgs[i + 1 ..][0..4], .big);
        i += 1 + n;
    }
    return false;
}

fn freePortal(p: Portal) void {
    gpa.free(p.sql);
    for (p.params) |v| if (v) |t| gpa.free(t.data);
    gpa.free(p.params);
    gpa.free(p.fmts);
}

fn formatAt(fmts: []const u16, i: usize) u16 {
    if (fmts.len == 0) return 0;
    if (fmts.len == 1) return fmts[0];
    return if (i < fmts.len) fmts[i] else 0;
}

fn exec(conn: c.duckdb_connection, sql: [:0]const u8) bool {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    return c.duckdb_query(conn, sql.ptr, &r) == c.DuckDBSuccess;
}

/// Runs one client's session: startup (optionally upgraded to TLS), authentication, then simple
/// queries until the client terminates.
const max_startup_len: u32 = 10_000;
const max_message_len: u32 = 4 << 20;

fn refuseLength(link: tls.Link, buf: *std.ArrayList(u8), msg: []const u8) void {
    buf.clearRetainingCapacity();
    wire.errorResponse(buf, gpa, "54000", msg) catch return;
    link.writeAll(buf.items) catch {};
    buf.clearRetainingCapacity();
}

const side_effect_functions = [_][]const u8{ "nextval", "setval" };

fn callsSideEffectFunction(sql: []const u8) bool {
    var i: usize = 0;
    while (i < sql.len) {
        if (!std.ascii.isAlphanumeric(sql[i]) and sql[i] != '_') {
            i += 1;
            continue;
        }
        const start = i;
        while (i < sql.len and (std.ascii.isAlphanumeric(sql[i]) or sql[i] == '_')) i += 1;
        for (side_effect_functions) |f| {
            if (std.ascii.eqlIgnoreCase(sql[start..i], f)) return true;
        }
    }
    return false;
}

fn handle(io: std.Io, fd: c_int, shared: *Shared, tls_srv: ?tls.Server) !void {
    var link = tls.Link{ .fd = fd };
    defer if (link.ssl) |ssl| tls.free(ssl);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();

    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);

    while (true) {
        const len = try link.takeU32();
        const code = try link.takeU32();
        if (len < 8) return error.BadStartup;
        if (len > max_startup_len) {
            refuseLength(link, &out, "startup packet is too large");
            return error.BadStartup;
        }
        if (code == wire.ssl_request) {
            if (tls_srv) |srv| {
                try link.writeAll("S");
                link.ssl = try srv.accept(fd);
            } else {
                try link.writeAll("N");
            }
            continue;
        }
        if (code != wire.protocol_v3) return error.BadStartup;
        if (tls_srv != null and link.ssl == null) {
            out.clearRetainingCapacity();
            try wire.errorResponse(&out, gpa, "08P01", "this server requires TLS");
            try link.writeAll(out.items);
            out.clearRetainingCapacity();
            return error.TlsRequired;
        }
        _ = try link.take(a, len - 8);
        break;
    }

    out.clearRetainingCapacity();
    try wire.askCleartext(&out, gpa);
    try link.writeAll(out.items);
    out.clearRetainingCapacity();

    const tag = try link.takeByte();
    if (tag != 'p') return error.BadAuth;
    const plen = try link.takeU32();
    if (plen < 5 or plen > 4096) return error.BadAuth;
    const pw = try link.take(a, plen - 4);
    const given = std.mem.trimEnd(u8, pw, "\x00");
    if (!sameBytes(given, shared.token)) {
        out.clearRetainingCapacity();
        try wire.errorResponse(&out, gpa, "28P01", "password authentication failed");
        try link.writeAll(out.items);
        out.clearRetainingCapacity();
        return error.AuthFailed;
    }

    var session = Session.open(shared.db) catch {
        out.clearRetainingCapacity();
        try wire.errorResponse(&out, gpa, "58000", "cannot open a session on the data file");
        try link.writeAll(out.items);
        out.clearRetainingCapacity();
        return error.OpenFailed;
    };
    defer session.close();

    out.clearRetainingCapacity();
    try wire.authOk(&out, gpa);
    try wire.parameterStatus(&out, gpa, "server_version", "16.0 (duck-node)");
    try wire.parameterStatus(&out, gpa, "client_encoding", "UTF8");
    try wire.readyForQuery(&out, gpa, 'I');
    try link.writeAll(out.items);
    out.clearRetainingCapacity();
    out.clearRetainingCapacity();

    var skip = false;
    while (true) {
        _ = arena.reset(.retain_capacity);
        const mtag = try link.takeByte();
        const mlen = try link.takeU32();
        if (mlen < 4) return error.BadMessage;
        if (mlen > max_message_len) {
            refuseLength(link, &out, "message is too large");
            return error.BadMessage;
        }
        const body = try link.take(a, mlen - 4);
        switch (mtag) {
            'X' => return,
            'Q' => {
                out.clearRetainingCapacity();
                const sql = std.mem.sliceTo(body, 0);
                try query(io, a, &out, &session, shared, sql);
                if (hasError(out.items)) noteFailure(&session) else noteStatement(&session, sql);
                try wire.readyForQuery(&out, gpa, session.txn);
                try link.writeAll(out.items);
                out.clearRetainingCapacity();
            },
            'P', 'B', 'D', 'E', 'C' => {
                if (!skip) extended(a, &out, &session, mtag, body) catch |e| {
                    skip = true;
                    noteFailure(&session);
                    if (e != error.ExtendedFailed) wire.errorResponse(&out, gpa, "0A000", @errorName(e)) catch {};
                };
            },
            'H' => try link.writeAll(out.items),
            'S' => {
                skip = false;
                try wire.readyForQuery(&out, gpa, session.txn);
                try link.writeAll(out.items);
                out.clearRetainingCapacity();
                out.clearRetainingCapacity();
            },
            else => {
                out.clearRetainingCapacity();
                try wire.errorResponse(&out, gpa, "0A000", "unsupported message");
                try wire.readyForQuery(&out, gpa, session.txn);
                try link.writeAll(out.items);
                out.clearRetainingCapacity();
            },
        }
    }
}

const Cursor = struct {
    b: []const u8,
    i: usize = 0,

    fn byte(self: *Cursor) !u8 {
        if (self.i >= self.b.len) return error.BadMessage;
        self.i += 1;
        return self.b[self.i - 1];
    }

    fn u16v(self: *Cursor) !u16 {
        if (self.i + 2 > self.b.len) return error.BadMessage;
        self.i += 2;
        return std.mem.readInt(u16, self.b[self.i - 2 ..][0..2], .big);
    }

    fn i32v(self: *Cursor) !i32 {
        if (self.i + 4 > self.b.len) return error.BadMessage;
        self.i += 4;
        return std.mem.readInt(i32, self.b[self.i - 4 ..][0..4], .big);
    }

    fn cstr(self: *Cursor) ![]const u8 {
        const end = std.mem.indexOfScalarPos(u8, self.b, self.i, 0) orelse return error.BadMessage;
        const s = self.b[self.i..end];
        self.i = end + 1;
        return s;
    }

    fn bytes(self: *Cursor, n: usize) ![]const u8 {
        if (self.i + n > self.b.len) return error.BadMessage;
        self.i += n;
        return self.b[self.i - n .. self.i];
    }
};

/// Extended-protocol messages. A failure writes an error response; the caller then skips the
/// rest of the batch until Sync.
fn extended(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, tag: u8, body: []const u8) !void {
    var cur = Cursor{ .b = body };
    switch (tag) {
        'P' => {
            const name = try cur.cstr();
            const text = try cur.cstr();
            const nparams = try cur.u16v();
            const oids = try gpa.alloc(u32, nparams);
            errdefer gpa.free(oids);
            for (oids) |*o| o.* = @bitCast(try cur.i32v());
            const sql = try gpa.dupe(u8, text);
            errdefer gpa.free(sql);
            const key = try gpa.dupe(u8, name);
            errdefer gpa.free(key);
            if (sess.stmts.fetchRemove(name)) |old| {
                gpa.free(old.key);
                freeStmt(old.value);
            }
            try sess.stmts.put(key, .{ .sql = sql, .oids = oids });
            try wire.beginEmpty(out, gpa, '1');
        },
        'B' => {
            const portal = try cur.cstr();
            const stmt = try cur.cstr();
            const nfmt = try cur.u16v();
            if (nfmt > 64) return wireFail(out, "08P01", "too many parameter formats");
            var pfmts: [64]u16 = undefined;
            for (0..nfmt) |i| {
                pfmts[i] = try cur.u16v();
                if (pfmts[i] > 1) return wireFail(out, "08P01", "unknown format code");
            }
            const st = sess.stmts.get(stmt) orelse return wireFail(out, "26000", "prepared statement does not exist");
            const nparams = try cur.u16v();
            const params = try gpa.alloc(?Param, nparams);
            var made: usize = 0;
            errdefer {
                for (params[0..made]) |v| if (v) |t| gpa.free(t.data);
                gpa.free(params);
            }
            for (0..nparams) |i| {
                const plen = try cur.i32v();
                const binary = formatAt(pfmts[0..nfmt], i) == 1;
                const declared: u32 = if (i < st.oids.len) st.oids[i] else 0;
                params[i] = if (plen < 0) null else .{ .data = try gpa.dupe(u8, try cur.bytes(@intCast(plen))), .binary = binary, .oid = declared };
                made += 1;
            }
            const nres = try cur.u16v();
            const rfmts = try gpa.alloc(u16, nres);
            errdefer gpa.free(rfmts);
            for (rfmts) |*f| {
                f.* = try cur.u16v();
                if (f.* > 1) return wireFail(out, "08P01", "unknown format code");
            }
            const sql_copy = try gpa.dupe(u8, st.sql);
            errdefer gpa.free(sql_copy);
            const key = try gpa.dupe(u8, portal);
            errdefer gpa.free(key);
            if (sess.portals.fetchRemove(portal)) |old| {
                gpa.free(old.key);
                freePortal(old.value);
            }
            try sess.portals.put(key, .{ .sql = sql_copy, .params = params, .fmts = rfmts });
            try wire.beginEmpty(out, gpa, '2');
        },
        'D' => {
            const kind = try cur.byte();
            const name = try cur.cstr();
            if (kind == 'S') {
                const st = sess.stmts.get(name) orelse return wireFail(out, "26000", "prepared statement does not exist");
                try describeStatement(a, out, sess, st.sql);
            } else if (kind == 'P') {
                const p = sess.portals.get(name) orelse return wireFail(out, "34000", "portal does not exist");
                var outcome = runPortal(a, sess, p);
                defer outcome.deinit();
                if (outcome.err) |e| return wireFail(out, e.code, e.msg);
                if (txnTag(p.sql) != null) return wire.beginEmpty(out, gpa, 'n');
                try writeDescription(a, out, &outcome.res.?, p.fmts);
            } else {
                return wireFail(out, "08P01", "unknown describe target");
            }
        },
        'E' => {
            const name = try cur.cstr();
            _ = try cur.i32v();
            const p = sess.portals.get(name) orelse return wireFail(out, "34000", "portal does not exist");
            var outcome = runPortal(a, sess, p);
            defer outcome.deinit();
            if (outcome.err) |e| return wireFail(out, e.code, e.msg);
            noteStatement(sess, p.sql);
            if (txnTag(p.sql)) |done| return wire.commandComplete(out, gpa, done);
            try writeRows(a, out, &outcome.res.?, p.fmts);
        },
        'C' => {
            const kind = try cur.byte();
            const name = try cur.cstr();
            if (kind == 'S') {
                if (sess.stmts.fetchRemove(name)) |old| {
                    gpa.free(old.key);
                    freeStmt(old.value);
                }
            } else if (kind == 'P') {
                if (sess.portals.fetchRemove(name)) |old| {
                    gpa.free(old.key);
                    freePortal(old.value);
                }
            }
            try wire.beginEmpty(out, gpa, '3');
        },
        else => unreachable,
    }
}

fn wireFail(out: *std.ArrayList(u8), code: []const u8, msg: []const u8) error{ExtendedFailed} {
    wire.errorResponse(out, gpa, code, msg) catch {};
    return error.ExtendedFailed;
}

const Outcome = struct {
    res: ?c.duckdb_result = null,
    err: ?struct { code: []const u8, msg: []const u8 } = null,
    fn deinit(self: *Outcome) void {
        if (self.res) |*r| c.duckdb_destroy_result(r);
    }
};

/// Prepares and runs a portal's single SELECT with its text parameters. Nothing else runs.
/// Statements the read endpoint runs: SELECT, and transaction control so clients can wrap reads
/// in BEGIN and COMMIT. Writes, DDL and everything else are refused.
fn readOnlyStatement(stmt: c.duckdb_prepared_statement) bool {
    const t = c.duckdb_prepared_statement_type(stmt);
    return t == c.DUCKDB_STATEMENT_TYPE_SELECT or t == c.DUCKDB_STATEMENT_TYPE_TRANSACTION;
}

fn runPortal(a: std.mem.Allocator, sess: *Session, p: Portal) Outcome {
    var o: Outcome = .{};
    const z = a.allocSentinel(u8, p.sql.len, 0) catch {
        o.err = .{ .code = "53200", .msg = "out of memory" };
        return o;
    };
    @memcpy(z[0..p.sql.len], p.sql);
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    if (c.duckdb_prepare(sess.conn, z.ptr, &stmt) != c.DuckDBSuccess) {
        o.err = .{ .code = "42000", .msg = std.mem.span(c.duckdb_prepare_error(stmt)) };
        return o;
    }
    if (!readOnlyStatement(stmt)) {
        o.err = .{ .code = "25006", .msg = "only SELECT runs on the read endpoint" };
        return o;
    }
    if (callsSideEffectFunction(p.sql)) {
        o.err = .{ .code = "25006", .msg = "sequence functions change state and are refused on the read endpoint" };
        return o;
    }
    if (c.duckdb_nparams(stmt) != p.params.len) {
        o.err = .{ .code = "08P01", .msg = "wrong number of parameters" };
        return o;
    }
    for (p.params, 0..) |v, i| {
        bindParam(stmt, @intCast(i + 1), v) catch |e| {
            o.err = switch (e) {
                error.UnsupportedBinary => .{ .code = "0A000", .msg = "binary parameter type not supported" },
                error.BindFailed => .{ .code = "22023", .msg = "cannot bind a parameter" },
            };
            return o;
        };
    }
    var res: c.duckdb_result = undefined;
    if (c.duckdb_execute_prepared(stmt, &res) != c.DuckDBSuccess) {
        const msg = std.mem.span(c.duckdb_result_error(&res));
        o.err = .{ .code = "42000", .msg = a.dupe(u8, msg) catch "query failed" };
        c.duckdb_destroy_result(&res);
        return o;
    }
    o.res = res;
    return o;
}

const BindError = error{ BindFailed, UnsupportedBinary };

fn bindOk(st: c.duckdb_state) BindError!void {
    if (st != c.DuckDBSuccess) return error.BindFailed;
}

/// PostgreSQL counts dates and timestamps from 2000-01-01; DuckDB counts from 1970-01-01.
const pg_epoch_days: i32 = 10957;
const pg_epoch_us: i64 = 946684800000000;

fn bindParam(stmt: c.duckdb_prepared_statement, idx: c.idx_t, v: ?Param) BindError!void {
    const p = v orelse return bindOk(c.duckdb_bind_null(stmt, idx));
    if (!p.binary) return bindOk(c.duckdb_bind_varchar_length(stmt, idx, p.data.ptr, @intCast(p.data.len)));
    const oid: u32 = if (p.oid != 0) p.oid else oidOf(c.duckdb_param_type(stmt, idx));
    const d = p.data;
    switch (oid) {
        16 => {
            if (d.len != 1) return error.BindFailed;
            return bindOk(c.duckdb_bind_boolean(stmt, idx, d[0] != 0));
        },
        21 => {
            if (d.len != 2) return error.BindFailed;
            return bindOk(c.duckdb_bind_int16(stmt, idx, std.mem.readInt(i16, d[0..2], .big)));
        },
        23 => {
            if (d.len != 4) return error.BindFailed;
            return bindOk(c.duckdb_bind_int32(stmt, idx, std.mem.readInt(i32, d[0..4], .big)));
        },
        20 => {
            if (d.len != 8) return error.BindFailed;
            return bindOk(c.duckdb_bind_int64(stmt, idx, std.mem.readInt(i64, d[0..8], .big)));
        },
        700 => {
            if (d.len != 4) return error.BindFailed;
            return bindOk(c.duckdb_bind_float(stmt, idx, @bitCast(std.mem.readInt(u32, d[0..4], .big))));
        },
        701 => {
            if (d.len != 8) return error.BindFailed;
            return bindOk(c.duckdb_bind_double(stmt, idx, @bitCast(std.mem.readInt(u64, d[0..8], .big))));
        },
        1082 => {
            if (d.len != 4) return error.BindFailed;
            const days = std.mem.readInt(i32, d[0..4], .big) + pg_epoch_days;
            return bindOk(c.duckdb_bind_date(stmt, idx, .{ .days = days }));
        },
        1114, 1184 => {
            if (d.len != 8) return error.BindFailed;
            const micros = std.mem.readInt(i64, d[0..8], .big) + pg_epoch_us;
            return bindOk(c.duckdb_bind_timestamp(stmt, idx, .{ .micros = micros }));
        },
        17 => return bindOk(c.duckdb_bind_blob(stmt, idx, d.ptr, @intCast(d.len))),
        25, 1043 => return bindOk(c.duckdb_bind_varchar_length(stmt, idx, d.ptr, @intCast(d.len))),
        else => return error.UnsupportedBinary,
    }
}

/// The PostgreSQL type OID for a DuckDB column or parameter type.
fn oidOf(t: anytype) u32 {
    return switch (@as(u32, @intCast(t))) {
        1 => 16,
        2, 3, 6 => 21,
        4, 7 => 23,
        5, 8 => 20,
        9, 16, 19 => 1700,
        10 => 700,
        11 => 701,
        12 => 1114,
        13 => 1082,
        17 => 25,
        18 => 17,
        27 => 2950,
        31 => 1184,
        else => 25,
    };
}

fn describeStatement(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, sql: []const u8) !void {
    const z = try a.allocSentinel(u8, sql.len, 0);
    @memcpy(z[0..sql.len], sql);
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    if (c.duckdb_prepare(sess.conn, z.ptr, &stmt) != c.DuckDBSuccess) {
        return wireFail(out, "42000", std.mem.span(c.duckdb_prepare_error(stmt)));
    }
    const n: usize = @intCast(c.duckdb_nparams(stmt));
    const s = try wire.beginMsg(out, gpa, 't');
    try wire.writeInt16(out, gpa, @intCast(n));
    for (0..n) |i| try wire.writeInt32(out, gpa, oidOf(c.duckdb_param_type(stmt, @intCast(i + 1))));
    wire.endMsg(out, s);
    if (c.duckdb_prepared_statement_type(stmt) != c.DUCKDB_STATEMENT_TYPE_SELECT) return wire.beginEmpty(out, gpa, 'n');
    const ncols: usize = @intCast(c.duckdb_prepared_statement_column_count(stmt));
    const cols = try a.alloc(wire.Column, ncols);
    for (cols, 0..) |*col, i| col.* = .{
        .name = std.mem.span(c.duckdb_prepared_statement_column_name(stmt, @intCast(i))),
        .oid = oidOf(c.duckdb_prepared_statement_column_type(stmt, @intCast(i))),
    };
    try wire.rowDescription(out, gpa, cols);
}

fn writeDescription(a: std.mem.Allocator, out: *std.ArrayList(u8), res: *c.duckdb_result, fmts: []const u16) !void {
    const ncols: usize = @intCast(c.duckdb_column_count(res));
    if (ncols == 0) return wire.beginEmpty(out, gpa, 'n');
    const cols = try a.alloc(wire.Column, ncols);
    for (cols, 0..) |*col, i| col.* = .{
        .name = std.mem.span(c.duckdb_column_name(res, @intCast(i))),
        .oid = oidOf(c.duckdb_column_type(res, @intCast(i))),
        .fmt = formatAt(fmts, i),
    };
    try wire.rowDescription(out, gpa, cols);
}

fn textValue(a: std.mem.Allocator, res: *c.duckdb_result, col: usize, row: usize) ![]const u8 {
    const v = c.duckdb_value_varchar(res, @intCast(col), @intCast(row));
    defer c.duckdb_free(v);
    return a.dupe(u8, std.mem.span(v));
}

fn putBe(a: std.mem.Allocator, comptime T: type, v: T) ![]u8 {
    const b = try a.alloc(u8, @sizeOf(T));
    std.mem.writeInt(T, b[0..@sizeOf(T)], v, .big);
    return b;
}

/// The binary encoding of one value, for the types PostgreSQL clients ask for in binary.
fn binaryValue(a: std.mem.Allocator, res: *c.duckdb_result, col: usize, row: usize) ![]const u8 {
    const ci: c.idx_t = @intCast(col);
    const ri: c.idx_t = @intCast(row);
    return switch (@as(u32, @intCast(c.duckdb_column_type(res, ci)))) {
        1 => blk: {
            const b = try a.alloc(u8, 1);
            b[0] = @intFromBool(c.duckdb_value_boolean(res, ci, ri));
            break :blk b;
        },
        2 => putBe(a, i16, @as(i16, c.duckdb_value_int8(res, ci, ri))),
        3 => putBe(a, i16, c.duckdb_value_int16(res, ci, ri)),
        4 => putBe(a, i32, c.duckdb_value_int32(res, ci, ri)),
        5 => putBe(a, i64, c.duckdb_value_int64(res, ci, ri)),
        10 => putBe(a, u32, @bitCast(c.duckdb_value_float(res, ci, ri))),
        11 => putBe(a, u64, @bitCast(c.duckdb_value_double(res, ci, ri))),
        12, 31 => putBe(a, i64, c.duckdb_value_timestamp(res, ci, ri).micros - pg_epoch_us),
        13 => putBe(a, i32, c.duckdb_value_date(res, ci, ri).days - pg_epoch_days),
        17 => textValue(a, res, col, row),
        18 => blk: {
            const blob = c.duckdb_value_blob(res, ci, ri);
            defer c.duckdb_free(blob.data);
            const src: [*]const u8 = @ptrCast(blob.data);
            break :blk a.dupe(u8, src[0..@intCast(blob.size)]);
        },
        else => error.UnsupportedBinary,
    };
}

/// Writes the rows, each value in the format the portal asked for.
fn writeRows(a: std.mem.Allocator, out: *std.ArrayList(u8), res: *c.duckdb_result, fmts: []const u16) !void {
    const ncols: usize = @intCast(c.duckdb_column_count(res));
    const nrows: usize = @intCast(c.duckdb_row_count(res));
    if (ncols == 0) return wire.commandComplete(out, gpa, "OK");
    var vals = try a.alloc(?[]const u8, ncols);
    for (0..nrows) |row| {
        for (0..ncols) |col| {
            if (c.duckdb_value_is_null(res, @intCast(col), @intCast(row))) {
                vals[col] = null;
            } else if (formatAt(fmts, col) == 1) {
                vals[col] = try binaryValue(a, res, col, row);
            } else {
                vals[col] = try textValue(a, res, col, row);
            }
        }
        try wire.dataRow(out, gpa, vals);
    }
    var tagbuf: [32]u8 = undefined;
    const tag = try std.fmt.bufPrint(&tagbuf, "SELECT {d}", .{nrows});
    try wire.commandComplete(out, gpa, tag);
}

fn waitApplied(io: std.Io, shared: *Shared, want: u64) bool {
    var waited: u32 = 0;
    while (shared.applied.load(.acquire) < want) {
        if (waited >= shared.wait_ms) return false;
        io.sleep(.fromMilliseconds(10), .real) catch return false;
        waited += 10;
    }
    return true;
}

fn parseMinPos(t: []const u8) ?u64 {
    const prefix = "set duck_min_position";
    if (!std.ascii.startsWithIgnoreCase(t, prefix)) return null;
    var rest = std.mem.trim(u8, t[prefix.len..], " \t=");
    if (std.ascii.startsWithIgnoreCase(rest, "to ")) rest = std.mem.trim(u8, rest[3..], " \t");
    return std.fmt.parseInt(u64, rest, 10) catch null;
}

/// Runs one simple query. Only SELECT statements run; anything else gets an error response.
fn query(io: std.Io, a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, shared: *Shared, sql: []const u8) !void {
    const t = std.mem.trim(u8, sql, " \t\r\n;");
    if (t.len == 0) return wire.emptyQuery(out, gpa);
    if (std.ascii.eqlIgnoreCase(t, "show duck_position")) {
        const v = try std.fmt.allocPrint(a, "{d}", .{shared.applied.load(.acquire)});
        try wire.rowDescription(out, gpa, &.{.{ .name = "duck_position", .oid = wire.text_oid }});
        try wire.dataRow(out, gpa, &.{v});
        return wire.commandComplete(out, gpa, "SHOW");
    }
    if (std.ascii.startsWithIgnoreCase(t, "set duck_min_position")) {
        const n = parseMinPos(t) orelse return wire.errorResponse(out, gpa, "22023", "duck_min_position needs a log position");
        sess.min_pos = n;
        return wire.commandComplete(out, gpa, "SET");
    }
    if (sess.min_pos > 0 and !waitApplied(io, shared, sess.min_pos)) {
        return wire.errorResponse(out, gpa, "57014", "timed out waiting for the log position");
    }

    const z = try a.allocSentinel(u8, t.len, 0);
    @memcpy(z[0..t.len], t);
    var ex: c.duckdb_extracted_statements = null;
    defer c.duckdb_destroy_extracted(&ex);
    const count = c.duckdb_extract_statements(sess.conn, z.ptr, &ex);
    if (c.duckdb_extract_statements_error(ex)) |msg| {
        return wire.errorResponse(out, gpa, "42000", std.mem.span(msg));
    }
    if (count == 0) return wire.emptyQuery(out, gpa);

    const stmts = try a.alloc(c.duckdb_prepared_statement, count);
    var prepared: usize = 0;
    defer for (stmts[0..prepared]) |*s| c.duckdb_destroy_prepare(s);
    for (0..count) |i| {
        prepared += 1;
        if (c.duckdb_prepare_extracted_statement(sess.conn, ex, i, &stmts[i]) != c.DuckDBSuccess) {
            return wire.errorResponse(out, gpa, "42000", std.mem.span(c.duckdb_prepare_error(stmts[i])));
        }
        if (!readOnlyStatement(stmts[i])) {
            return wire.errorResponse(out, gpa, "25006", "only SELECT runs on the read endpoint");
        }
    }
    if (callsSideEffectFunction(t)) {
        return wire.errorResponse(out, gpa, "25006", "sequence functions change state and are refused on the read endpoint");
    }

    var last: ?c.duckdb_result = null;
    defer if (last) |*l| c.duckdb_destroy_result(l);
    for (stmts[0..count]) |s| {
        var res: c.duckdb_result = undefined;
        if (c.duckdb_execute_prepared(s, &res) != c.DuckDBSuccess) {
            const msg = std.mem.span(c.duckdb_result_error(&res));
            const copy = try a.dupe(u8, msg);
            c.duckdb_destroy_result(&res);
            return wire.errorResponse(out, gpa, "42000", copy);
        }
        if (last) |*l| c.duckdb_destroy_result(l);
        last = res;
    }
    if (count == 1) {
        if (txnTag(t)) |tag| return wire.commandComplete(out, gpa, tag);
    }
    try writeResult(a, out, &last.?);
}

fn writeResult(a: std.mem.Allocator, out: *std.ArrayList(u8), res: *c.duckdb_result) !void {
    if (c.duckdb_column_count(res) == 0) return wire.commandComplete(out, gpa, "OK");
    try writeDescription(a, out, res, &.{});
    try writeRows(a, out, res, &.{});
}

// ---------------------------------------------------------------- tests

fn frame(a: std.mem.Allocator, tag: ?u8, body: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    if (tag) |t| try out.append(a, t);
    var lb: [4]u8 = undefined;
    std.mem.writeInt(u32, &lb, @intCast(body.len + 4), .big);
    try out.appendSlice(a, &lb);
    try out.appendSlice(a, body);
    return out.toOwnedSlice(a);
}

fn startupPacket(a: std.mem.Allocator, body: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    var hdr: [8]u8 = undefined;
    std.mem.writeInt(u32, hdr[0..4], @intCast(body.len + 8), .big);
    std.mem.writeInt(u32, hdr[4..8], wire.protocol_v3, .big);
    try out.appendSlice(a, &hdr);
    try out.appendSlice(a, body);
    return out.toOwnedSlice(a);
}

const Msg = struct { tag: u8, body: []u8 };

fn readMsg(link: tls.Link, a: std.mem.Allocator) !Msg {
    const tag = try link.takeByte();
    const len = try link.takeU32();
    if (len < 4) return error.BadMessage;
    return .{ .tag = tag, .body = try link.take(a, len - 4) };
}

fn sslRequest(link: tls.Link) !void {
    var req: [8]u8 = undefined;
    std.mem.writeInt(u32, req[0..4], 8, .big);
    std.mem.writeInt(u32, req[4..8], wire.ssl_request, .big);
    try link.writeAll(&req);
    try std.testing.expectEqual(@as(u8, 'S'), try link.takeByte());
}

/// Startup and password; returns the first message that is not part of the handshake, so a
/// refused login shows up as an error.
fn login(link: tls.Link, a: std.mem.Allocator, user_body: []const u8, token: []const u8) !Msg {
    try link.writeAll(try startupPacket(a, user_body));
    const ask = try readMsg(link, a);
    try std.testing.expectEqual(@as(u8, 'R'), ask.tag);
    try link.writeAll(try frame(a, 'p', try std.fmt.allocPrint(a, "{s}\x00", .{token})));
    var saw_ok = false;
    while (true) {
        const m = try readMsg(link, a);
        if (m.tag == 'E') return m;
        if (m.tag == 'R' and std.mem.eql(u8, m.body, &.{ 0, 0, 0, 0 })) saw_ok = true;
        if (m.tag == 'Z') break;
    }
    try std.testing.expect(saw_ok);
    return .{ .tag = 'Z', .body = "" };
}

const Answer = struct { err: []const u8 = "", row: []const u8 = "" };

fn simple(link: tls.Link, a: std.mem.Allocator, sql: []const u8) !Answer {
    try link.writeAll(try frame(a, 'Q', try std.fmt.allocPrint(a, "{s}\x00", .{sql})));
    var ans: Answer = .{};
    while (true) {
        const m = try readMsg(link, a);
        if (m.tag == 'E') ans.err = m.body;
        if (m.tag == 'D') ans.row = m.body;
        if (m.tag == 'Z') break;
    }
    return ans;
}

/// Creates the encrypted test file with three rows: (1,'a'), (2,'b'), (3,NULL).
fn makeTestFile(path: []const u8, key_hex: []const u8, a: std.mem.Allocator) !void {
    _ = std.c.unlink(@ptrCast(path.ptr));
    var db: c.duckdb_database = undefined;
    try std.testing.expect(c.duckdb_open(":memory:", &db) == c.DuckDBSuccess);
    defer c.duckdb_close(&db);
    var conn: c.duckdb_connection = undefined;
    try std.testing.expect(c.duckdb_connect(db, &conn) == c.DuckDBSuccess);
    defer c.duckdb_disconnect(&conn);
    const setup = try std.fmt.allocPrintSentinel(a, "ATTACH '{s}' AS duckfile (ENCRYPTION_KEY '{s}'); USE duckfile; CREATE TABLE kv(k BIGINT, v VARCHAR); INSERT INTO kv VALUES (1, 'a'), (2, 'b'), (3, NULL); USE memory; DETACH duckfile;", .{ path, key_hex }, 0);
    try std.testing.expect(exec(conn, setup));
}

const test_key = "0201693a7fb2bd489646bb4714306fc4f0d902d8aef85aa5706cb0782ccd5fbc";
const test_token = "test-token-123";
const count_sql = "SELECT count(*) || ':' || coalesce(max(v), 'none') FROM kv";

/// A shared state over a test file, with the writer's applied position set by the test.
const TestNode = struct {
    applied: std.atomic.Value(u64),
    db: c.duckdb_database,
    shared: Shared,
    path: []const u8,

    fn setup(self: *TestNode, path: []const u8, a: std.mem.Allocator) !void {
        try makeTestFile(path, test_key, a);
        self.path = path;
        self.applied = std.atomic.Value(u64).init(0);
        self.db = try replay.Replay.openDb(path, test_key);
        self.shared = .{ .db = self.db, .applied = &self.applied, .token = test_token, .max_conn = 8, .wait_ms = 200 };
    }

    fn teardown(self: *TestNode) void {
        c.duckdb_close(&self.db);
        _ = std.c.unlink(@ptrCast(self.path.ptr));
    }
};

fn tcpClient(io: std.Io, port: u16) !std.Io.net.Stream {
    return (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
}

test "the endpoint serves a query over TCP with the token, and refuses a wrong token" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-test.duckdb", aa);
    defer node.teardown();
    node.applied.store(3, .release);

    var srv = try tcpServer(io);
    defer srv.deinit(io);
    const port = srv.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &srv, &node.shared, @as(?tls.Server, null), @as(?usize, 2) });

    {
        var stream = try tcpClient(io, port);
        defer stream.close(io);
        const link = tls.Link{ .fd = stream.socket.handle };
        _ = try login(link, aa, "user\x00reader\x00database\x00x\x00\x00", test_token);
        const ans = try simple(link, aa, count_sql);
        try std.testing.expect(std.mem.indexOf(u8, ans.row, "3:b") != null);
        try link.writeAll(try frame(aa, 'X', ""));
    }
    {
        var stream = try tcpClient(io, port);
        defer stream.close(io);
        const link = tls.Link{ .fd = stream.socket.handle };
        const m = try login(link, aa, "user\x00reader\x00\x00", "guess");
        try std.testing.expectEqual(@as(u8, 'E'), m.tag);
        try std.testing.expect(std.mem.indexOf(u8, m.body, "28P01") != null);
    }
    thread.join();
}

fn tcpServer(io: std.Io) !std.Io.net.Server {
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    return addr.listen(io, .{ .reuse_address = true });
}

test "the endpoint upgrades to TLS on request and serves the query over it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-tls-test.duckdb", aa);
    defer node.teardown();

    var srv_tls = try tls.Server.init("src/fixtures/tls/test-cert.pem", "src/fixtures/tls/test-key.pem", "");
    defer srv_tls.deinit();
    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, srv_tls), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const fd = stream.socket.handle;
    try sslRequest(.{ .fd = fd });
    const ssl = try tls.connect(fd, "src/fixtures/tls/test-cert.pem", "localhost", null);
    defer tls.free(ssl);
    const link = tls.Link{ .fd = fd, .ssl = ssl };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);
    const ans = try simple(link, aa, count_sql);
    try std.testing.expect(std.mem.indexOf(u8, ans.row, "3:b") != null);
    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "a server with TLS configured refuses a plain connection" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-tls-required-test.duckdb", aa);
    defer node.teardown();

    var srv_tls = try tls.Server.init("src/fixtures/tls/test-cert.pem", "src/fixtures/tls/test-key.pem", "");
    defer srv_tls.deinit();
    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, srv_tls), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    try link.writeAll(try startupPacket(aa, "user\x00reader\x00\x00"));
    const m = try readMsg(link, aa);
    try std.testing.expectEqual(@as(u8, 'E'), m.tag);
    try std.testing.expect(std.mem.indexOf(u8, m.body, "08P01") != null);
    thread.join();
}

test "with a client CA, only a client holding a certificate from it gets in" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-mtls-test.duckdb", aa);
    defer node.teardown();

    var srv_tls = try tls.Server.init("src/fixtures/tls/test-cert.pem", "src/fixtures/tls/test-key.pem", "src/fixtures/tls/ca-cert.pem");
    defer srv_tls.deinit();
    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, srv_tls), @as(?usize, 2) });

    {
        var stream = try tcpClient(io, port);
        defer stream.close(io);
        const fd = stream.socket.handle;
        try sslRequest(.{ .fd = fd });
        if (tls.connect(fd, "src/fixtures/tls/test-cert.pem", "localhost", null)) |ssl| {
            defer tls.free(ssl);
            const link = tls.Link{ .fd = fd, .ssl = ssl };
            if (login(link, aa, "user\x00reader\x00\x00", test_token)) |_| {
                return error.TestUnexpectedResult;
            } else |_| {}
        } else |_| {}
    }
    {
        var stream = try tcpClient(io, port);
        defer stream.close(io);
        const fd = stream.socket.handle;
        try sslRequest(.{ .fd = fd });
        const ssl = try tls.connect(fd, "src/fixtures/tls/test-cert.pem", "localhost", .{ .cert = "src/fixtures/tls/client-cert.pem", .key = "src/fixtures/tls/client-key.pem" });
        defer tls.free(ssl);
        const link = tls.Link{ .fd = fd, .ssl = ssl };
        _ = try login(link, aa, "user\x00reader\x00\x00", test_token);
        const ans = try simple(link, aa, count_sql);
        try std.testing.expect(std.mem.indexOf(u8, ans.row, "3:b") != null);
        try link.writeAll(try frame(aa, 'X', ""));
    }
    thread.join();
}

test "readers cannot write, and cannot read files through SQL" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-readonly-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);
    const w = try simple(link, aa, "INSERT INTO kv VALUES (9, 'x')");
    try std.testing.expect(std.mem.indexOf(u8, w.err, "only SELECT") != null);
    const f = try simple(link, aa, "SELECT content FROM read_csv('/etc/hostname')");
    try std.testing.expect(f.err.len > 0);
    const ans = try simple(link, aa, count_sql);
    try std.testing.expect(std.mem.indexOf(u8, ans.row, "3:b") != null);
    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "two clients are served at the same time" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-concurrent-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 2) });

    var first = try tcpClient(io, port);
    defer first.close(io);
    const link_a = tls.Link{ .fd = first.socket.handle };
    _ = try login(link_a, aa, "user\x00reader\x00\x00", test_token);

    var second = try tcpClient(io, port);
    defer second.close(io);
    const link_b = tls.Link{ .fd = second.socket.handle };
    _ = try login(link_b, aa, "user\x00reader\x00\x00", test_token);
    const b_ans = try simple(link_b, aa, count_sql);
    try std.testing.expect(std.mem.indexOf(u8, b_ans.row, "3:b") != null);
    try link_b.writeAll(try frame(aa, 'X', ""));

    const a_ans = try simple(link_a, aa, count_sql);
    try std.testing.expect(std.mem.indexOf(u8, a_ans.row, "3:b") != null);
    try link_a.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "a query with a min_position waits for the log, and times out when it never comes" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-position-test.duckdb", aa);
    defer node.teardown();
    node.applied.store(2, .release);

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);
    const pos = try simple(link, aa, "SHOW duck_position");
    try std.testing.expectEqual(@as(u8, '2'), pos.row[pos.row.len - 1]);
    _ = try simple(link, aa, "SET duck_min_position = 5");
    const late = try simple(link, aa, count_sql);
    try std.testing.expect(std.mem.indexOf(u8, late.err, "timed out") != null);
    _ = try simple(link, aa, "SET duck_min_position = 2");
    const ok = try simple(link, aa, count_sql);
    try std.testing.expect(std.mem.indexOf(u8, ok.row, "3:b") != null);
    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

fn pgMsg(a: std.mem.Allocator, tag: u8, parts: []const []const u8) ![]u8 {
    var body: std.ArrayList(u8) = .empty;
    for (parts) |p| try body.appendSlice(a, p);
    return frame(a, tag, body.items);
}

/// Runs a batch of extended messages up to ReadyForQuery and returns the tags it saw in order,
/// plus the first data row and the first error message.
fn batch(link: tls.Link, a: std.mem.Allocator, msgs: []const []const u8) !struct { tags: []const u8, row: []const u8, err: []const u8 } {
    for (msgs) |m| try link.writeAll(m);
    var tags: std.ArrayList(u8) = .empty;
    var row: []const u8 = "";
    var err: []const u8 = "";
    while (true) {
        const m = try readMsg(link, a);
        try tags.append(a, m.tag);
        if (m.tag == 'D' and row.len == 0) row = m.body;
        if (m.tag == 'E' and err.len == 0) err = m.body;
        if (m.tag == 'Z') break;
    }
    return .{ .tags = tags.items, .row = row, .err = err };
}

test "the extended protocol runs a parameterised SELECT and skips a failed batch until Sync" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-extended-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);

    const parse = try pgMsg(aa, 'P', &.{ "\x00", "SELECT v FROM kv WHERE k = $1\x00", &.{ 0, 0 } });
    const bind = try pgMsg(aa, 'B', &.{ "\x00", "\x00", &.{ 0, 0 }, &.{ 0, 1 }, &.{ 0, 0, 0, 1 }, "2", &.{ 0, 0 } });
    const desc = try pgMsg(aa, 'D', &.{ "P", "\x00" });
    const exec_msg = try pgMsg(aa, 'E', &.{ "\x00", &.{ 0, 0, 0, 0 } });
    const sync = try pgMsg(aa, 'S', &.{});
    const okb = try batch(link, aa, &.{ parse, bind, desc, exec_msg, sync });
    try std.testing.expectEqualSlices(u8, "12TDCZ", okb.tags);
    try std.testing.expect(std.mem.indexOf(u8, okb.row, "b") != null);

    const bad_parse = try pgMsg(aa, 'P', &.{ "\x00", "SELECT * FROM nope\x00", &.{ 0, 0 } });
    const bad_bind = try pgMsg(aa, 'B', &.{ "\x00", "\x00", &.{ 0, 0 }, &.{ 0, 0 }, &.{ 0, 0 } });
    const bad_exec = try pgMsg(aa, 'E', &.{ "\x00", &.{ 0, 0, 0, 0 } });
    const failed = try batch(link, aa, &.{ bad_parse, bad_bind, bad_exec, sync });
    try std.testing.expectEqualSlices(u8, "12EZ", failed.tags);
    try std.testing.expect(failed.err.len > 0);

    const write_parse = try pgMsg(aa, 'P', &.{ "\x00", "INSERT INTO kv VALUES (7, 'z')\x00", &.{ 0, 0 } });
    const write_bind = try pgMsg(aa, 'B', &.{ "\x00", "\x00", &.{ 0, 0 }, &.{ 0, 0 }, &.{ 0, 0 } });
    const write_exec = try pgMsg(aa, 'E', &.{ "\x00", &.{ 0, 0, 0, 0 } });
    const refused = try batch(link, aa, &.{ write_parse, write_bind, write_exec, sync });
    try std.testing.expect(std.mem.indexOf(u8, refused.err, "only SELECT") != null);

    _ = try simple(link, aa, "SELECT 1");
    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "binary parameters and results use the column types" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-binary-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);

    const parse = try pgMsg(aa, 'P', &.{ "\x00", "SELECT k, v FROM kv WHERE k = $1\x00", &.{ 0, 0 } });
    const describe = try pgMsg(aa, 'D', &.{ "S", "\x00" });
    const bind = try pgMsg(aa, 'B', &.{ "\x00", "\x00", &.{ 0, 1 }, &.{ 0, 1 }, &.{ 0, 1 }, &.{ 0, 0, 0, 8 }, &.{ 0, 0, 0, 0, 0, 0, 0, 2 }, &.{ 0, 1 }, &.{ 0, 1 } });
    const exec_msg = try pgMsg(aa, 'E', &.{ "\x00", &.{ 0, 0, 0, 0 } });
    const sync = try pgMsg(aa, 'S', &.{});
    const got = try batch(link, aa, &.{ parse, describe, bind, exec_msg, sync });
    try std.testing.expectEqualSlices(u8, "1tT2DCZ", got.tags);
    try std.testing.expect(std.mem.indexOf(u8, got.row, &.{ 0, 0, 0, 0, 0, 0, 0, 2 }) != null);
    try std.testing.expect(std.mem.indexOf(u8, got.row, "b") != null);

    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "transaction control runs on the read endpoint, and writes are still refused" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-txn-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);

    const begin = try simple(link, aa, "BEGIN");
    try std.testing.expectEqual(@as(usize, 0), begin.err.len);
    const read = try simple(link, aa, "SELECT v FROM kv WHERE k = 2");
    try std.testing.expectEqual(@as(usize, 0), read.err.len);
    try std.testing.expect(std.mem.indexOf(u8, read.row, "b") != null);
    const commit = try simple(link, aa, "COMMIT");
    try std.testing.expectEqual(@as(usize, 0), commit.err.len);
    const write = try simple(link, aa, "INSERT INTO kv VALUES (9, 'z')");
    try std.testing.expect(std.mem.indexOf(u8, write.err, "only SELECT") != null);

    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "an extended batch after a simple query does not repeat the earlier reply" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-repeat-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);

    _ = try simple(link, aa, "BEGIN");
    const parse = try pgMsg(aa, 'P', &.{ "\x00", "SELECT k FROM kv WHERE k = 2\x00", &.{ 0, 0 } });
    const bind = try pgMsg(aa, 'B', &.{ "\x00", "\x00", &.{ 0, 0 }, &.{ 0, 0 }, &.{ 0, 0 } });
    const exec_msg = try pgMsg(aa, 'E', &.{ "\x00", &.{ 0, 0, 0, 0 } });
    const sync = try pgMsg(aa, 'S', &.{});
    const got = try batch(link, aa, &.{ parse, bind, exec_msg, sync });
    try std.testing.expectEqualSlices(u8, "12DCZ", got.tags);

    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "binary parameters follow the type the client declared in Parse" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-declared-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);

    const parse = try pgMsg(aa, 'P', &.{ "\x00", "SELECT v FROM kv WHERE k = $1\x00", &.{ 0, 1 }, &.{ 0, 0, 0, 21 } });
    const bind = try pgMsg(aa, 'B', &.{ "\x00", "\x00", &.{ 0, 1 }, &.{ 0, 1 }, &.{ 0, 1 }, &.{ 0, 0, 0, 2 }, &.{ 0, 2 }, &.{ 0, 0 } });
    const exec_msg = try pgMsg(aa, 'E', &.{ "\x00", &.{ 0, 0, 0, 0 } });
    const sync = try pgMsg(aa, 'S', &.{});
    const got = try batch(link, aa, &.{ parse, bind, exec_msg, sync });
    try std.testing.expectEqualSlices(u8, "12DCZ", got.tags);
    try std.testing.expect(std.mem.indexOf(u8, got.row, "b") != null);

    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "ready-for-query reports the transaction state: idle, in a transaction, failed" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-state-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);

    const sync = try pgMsg(aa, 'S', &.{});
    _ = try simple(link, aa, "BEGIN");
    try link.writeAll(sync);
    const in_txn = try readMsg(link, aa);
    try std.testing.expectEqual(@as(u8, 'Z'), in_txn.tag);
    try std.testing.expectEqualSlices(u8, "T", in_txn.body);

    _ = try simple(link, aa, "SELECT * FROM no_such_table");
    try link.writeAll(sync);
    const failed = try readMsg(link, aa);
    try std.testing.expectEqualSlices(u8, "E", failed.body);

    _ = try simple(link, aa, "ROLLBACK");
    try link.writeAll(sync);
    const idle = try readMsg(link, aa);
    try std.testing.expectEqualSlices(u8, "I", idle.body);

    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "a transaction statement is completed with its command tag" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-tag-test.duckdb", aa);
    defer node.teardown();

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);

    try link.writeAll(try frame(aa, 'Q', "BEGIN\x00"));
    var tag: []const u8 = "";
    while (true) {
        const m = try readMsg(link, aa);
        if (m.tag == 'C') tag = m.body;
        if (m.tag == 'Z') break;
    }
    try std.testing.expectEqualSlices(u8, "BEGIN\x00", tag);

    try link.writeAll(try frame(aa, 'Q', "COMMIT\x00"));
    tag = "";
    while (true) {
        const m = try readMsg(link, aa);
        if (m.tag == 'C') tag = m.body;
        if (m.tag == 'Z') break;
    }
    try std.testing.expectEqualSlices(u8, "COMMIT\x00", tag);

    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}

test "a client that stays idle is disconnected after duck.read_idle_timeout_s" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-idle-test.duckdb", aa);
    defer node.teardown();
    node.shared.idle_ms = 200;

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);

    try io.sleep(.fromMilliseconds(700), .real);
    link.writeAll(try frame(aa, 'Q', "SELECT 1\x00")) catch {};
    if (readMsg(link, aa)) |_| {
        return error.IdleClientStillConnected;
    } else |_| {}
    thread.join();
}

test "repro: a startup packet with a huge length is refused before its body is read" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-repro-startup.duckdb", aa);
    defer node.teardown();
    node.shared.idle_ms = 300;

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    try link.writeAll(&.{ 0x40, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00 });
    const reply = try readMsg(link, aa);
    try std.testing.expectEqual(@as(u8, 'E'), reply.tag);

    thread.join();
}

test "repro: a message after login with a huge length is refused before its body is read" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-repro-message.duckdb", aa);
    defer node.teardown();
    node.shared.idle_ms = 300;

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);
    try link.writeAll(&.{ 'Q', 0x40, 0x00, 0x00, 0x00 });
    const reply = try readMsg(link, aa);
    try std.testing.expectEqual(@as(u8, 'E'), reply.tag);

    thread.join();
}

test "repro: SELECT nextval, which changes sequence state, is refused on the read endpoint" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    var node: TestNode = undefined;
    try node.setup("endpoint-repro-nextval.duckdb", aa);
    defer node.teardown();

    var conn: c.duckdb_connection = undefined;
    try std.testing.expect(c.duckdb_connect(node.db, &conn) == c.DuckDBSuccess);
    defer c.duckdb_disconnect(&conn);
    try std.testing.expect(exec(conn, "USE duckfile; CREATE SEQUENCE IF NOT EXISTS seq_repro"));

    var server = try tcpServer(io);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &node.shared, @as(?tls.Server, null), @as(?usize, 1) });

    var stream = try tcpClient(io, port);
    defer stream.close(io);
    const link = tls.Link{ .fd = stream.socket.handle };
    _ = try login(link, aa, "user\x00reader\x00\x00", test_token);
    const got = try simple(link, aa, "SELECT nextval('seq_repro')");
    try std.testing.expect(got.err.len > 0);

    try link.writeAll(try frame(aa, 'X', ""));
    thread.join();
}
