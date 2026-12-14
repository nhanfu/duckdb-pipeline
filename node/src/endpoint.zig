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

fn clientMain(io: std.Io, stream: std.Io.net.Stream, shared: *Shared, tls_srv: ?tls.Server) void {
    defer _ = shared.active.fetchSub(1, .acq_rel);
    defer stream.close(io);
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

const Session = struct {
    conn: c.duckdb_connection,
    min_pos: u64 = 0,

    fn open(db: c.duckdb_database) !Session {
        var conn: c.duckdb_connection = undefined;
        if (c.duckdb_connect(db, &conn) != c.DuckDBSuccess) return error.OpenFailed;
        errdefer c.duckdb_disconnect(&conn);
        if (!exec(conn, "USE duckfile")) return error.OpenFailed;
        if (!exec(conn, "SET enable_external_access = false")) return error.OpenFailed;
        return .{ .conn = conn };
    }

    fn close(self: *Session) void {
        c.duckdb_disconnect(&self.conn);
    }
};

fn exec(conn: c.duckdb_connection, sql: [:0]const u8) bool {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    return c.duckdb_query(conn, sql.ptr, &r) == c.DuckDBSuccess;
}

/// Runs one client's session: startup (optionally upgraded to TLS), authentication, then simple
/// queries until the client terminates.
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
            return error.TlsRequired;
        }
        _ = try link.take(a, len - 8);
        break;
    }

    out.clearRetainingCapacity();
    try wire.askCleartext(&out, gpa);
    try link.writeAll(out.items);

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
        return error.AuthFailed;
    }

    var session = Session.open(shared.db) catch {
        out.clearRetainingCapacity();
        try wire.errorResponse(&out, gpa, "58000", "cannot open a session on the data file");
        try link.writeAll(out.items);
        return error.OpenFailed;
    };
    defer session.close();

    out.clearRetainingCapacity();
    try wire.authOk(&out, gpa);
    try wire.parameterStatus(&out, gpa, "server_version", "16.0 (duck-node)");
    try wire.parameterStatus(&out, gpa, "client_encoding", "UTF8");
    try wire.readyForQuery(&out, gpa);
    try link.writeAll(out.items);

    while (true) {
        _ = arena.reset(.retain_capacity);
        const mtag = try link.takeByte();
        const mlen = try link.takeU32();
        if (mlen < 4) return error.BadMessage;
        const body = try link.take(a, mlen - 4);
        out.clearRetainingCapacity();
        switch (mtag) {
            'X' => return,
            'Q' => try query(io, a, &out, &session, shared, std.mem.sliceTo(body, 0)),
            else => try wire.errorResponse(&out, gpa, "0A000", "only simple queries are supported"),
        }
        try wire.readyForQuery(&out, gpa);
        try link.writeAll(out.items);
    }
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
        try wire.rowDescription(out, gpa, &.{"duck_position"});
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
        if (c.duckdb_prepared_statement_type(stmts[i]) != c.DUCKDB_STATEMENT_TYPE_SELECT) {
            return wire.errorResponse(out, gpa, "25006", "only SELECT runs on the read endpoint");
        }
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
    try writeResult(a, out, &last.?);
}

fn writeResult(a: std.mem.Allocator, out: *std.ArrayList(u8), res: *c.duckdb_result) !void {
    const ncols: usize = @intCast(c.duckdb_column_count(res));
    const nrows: usize = @intCast(c.duckdb_row_count(res));
    if (ncols == 0) return wire.commandComplete(out, gpa, "OK");

    var names = try a.alloc([]const u8, ncols);
    for (0..ncols) |i| names[i] = std.mem.span(c.duckdb_column_name(res, @intCast(i)));
    try wire.rowDescription(out, gpa, names);

    var vals = try a.alloc(?[]const u8, ncols);
    for (0..nrows) |row| {
        for (0..ncols) |col| {
            if (c.duckdb_value_is_null(res, @intCast(col), @intCast(row))) {
                vals[col] = null;
            } else {
                const v = c.duckdb_value_varchar(res, @intCast(col), @intCast(row));
                defer c.duckdb_free(v);
                vals[col] = try a.dupe(u8, std.mem.span(v));
            }
        }
        try wire.dataRow(out, gpa, vals);
    }
    var tagbuf: [32]u8 = undefined;
    const tag = try std.fmt.bufPrint(&tagbuf, "SELECT {d}", .{nrows});
    try wire.commandComplete(out, gpa, tag);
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
