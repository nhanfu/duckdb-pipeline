//! The read endpoint: PostgreSQL wire protocol, read-only, one client at a time. It serves the
//! node's DuckDB file opened READ_ONLY with the database key. Clients must send the token from
//! the read token file as their cleartext password; without a token the endpoint refuses to
//! start. When a certificate and key are configured, a client may ask for TLS with an SSLRequest.
const std = @import("std");
const c = @import("duckc");
const config = @import("config.zig");
const wire = @import("wire.zig");
const tls = @import("tls.zig");

const gpa = std.heap.c_allocator;

pub const Error = error{ NoToken, BadHost, Listen, OpenFailed, OutOfMemory, TlsInit } || std.Io.Dir.ReadFileAllocError;

/// The token, with surrounding whitespace removed. Empty means the endpoint cannot start.
pub fn loadToken(io: std.Io, a: std.mem.Allocator, path: []const u8) Error![]const u8 {
    if (path.len == 0) return error.NoToken;
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(4096));
    const t = std.mem.trim(u8, raw, " \t\r\n");
    if (t.len == 0) return error.NoToken;
    return t;
}

pub fn serve(io: std.Io, cfg: config.Config, key_hex: []const u8, data_file: []const u8, token: []const u8) Error!void {
    const addr = std.Io.net.IpAddress.parseIp4(cfg.read_listen_host, cfg.read_listen_port) catch return error.BadHost;
    var server = addr.listen(io, .{ .reuse_address = true }) catch return error.Listen;
    defer server.deinit(io);
    var tls_srv: ?tls.Server = null;
    if (cfg.read_tls_cert.len > 0) {
        tls_srv = tls.Server.init(cfg.read_tls_cert, cfg.read_tls_key, cfg.read_client_ca) catch return error.TlsInit;
    }
    defer if (tls_srv) |*t| t.deinit();
    std.debug.print("duck-node: read endpoint listening on {s}:{d} (tls {s})\n", .{
        cfg.read_listen_host, cfg.read_listen_port, if (tls_srv != null) "on" else "off",
    });
    serveOn(io, &server, key_hex, data_file, token, tls_srv, null);
}

/// Accepts clients on a listening socket, one at a time. With `max_clients` set it returns after
/// that many clients (tests use this); otherwise it runs until the process stops.
pub fn serveOn(io: std.Io, server: *std.Io.net.Server, key_hex: []const u8, data_file: []const u8, token: []const u8, tls_srv: ?tls.Server, max_clients: ?usize) void {
    var served: usize = 0;
    while (max_clients == null or served < max_clients.?) : (served += 1) {
        var stream = server.accept(io) catch continue;
        defer stream.close(io);
        handle(stream.socket.handle, key_hex, data_file, token, tls_srv) catch |e| {
            std.debug.print("duck-node: client ended: {s}\n", .{@errorName(e)});
        };
    }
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
    db: c.duckdb_database,
    conn: c.duckdb_connection,

    fn open(path: []const u8, key_hex: []const u8) !Session {
        var db: c.duckdb_database = undefined;
        if (c.duckdb_open(":memory:", &db) != c.DuckDBSuccess) return error.OpenFailed;
        errdefer c.duckdb_close(&db);
        var conn: c.duckdb_connection = undefined;
        if (c.duckdb_connect(db, &conn) != c.DuckDBSuccess) return error.OpenFailed;
        errdefer c.duckdb_disconnect(&conn);
        const sql = try std.fmt.allocPrintSentinel(gpa, "ATTACH '{s}' AS duckfile (ENCRYPTION_KEY '{s}', READ_ONLY)", .{ path, key_hex }, 0);
        defer gpa.free(sql);
        if (!exec(conn, sql)) return error.OpenFailed;
        if (!exec(conn, "USE duckfile")) return error.OpenFailed;
        return .{ .db = db, .conn = conn };
    }

    fn close(self: *Session) void {
        c.duckdb_disconnect(&self.conn);
        c.duckdb_close(&self.db);
    }
};

fn exec(conn: c.duckdb_connection, sql: [:0]const u8) bool {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    return c.duckdb_query(conn, sql.ptr, &r) == c.DuckDBSuccess;
}

/// Runs one client's session: startup (optionally upgraded to TLS), authentication, then simple
/// queries until the client terminates.
fn handle(fd: c_int, key_hex: []const u8, data_file: []const u8, token: []const u8, tls_srv: ?tls.Server) !void {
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
    if (!sameBytes(given, token)) {
        out.clearRetainingCapacity();
        try wire.errorResponse(&out, gpa, "28P01", "password authentication failed");
        try link.writeAll(out.items);
        return error.AuthFailed;
    }

    var session = Session.open(data_file, key_hex) catch {
        out.clearRetainingCapacity();
        try wire.errorResponse(&out, gpa, "58000", "cannot open the data file");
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
            'Q' => try query(a, &out, session, std.mem.sliceTo(body, 0)),
            else => try wire.errorResponse(&out, gpa, "0A000", "only simple queries are supported"),
        }
        try wire.readyForQuery(&out, gpa);
        try link.writeAll(out.items);
    }
}

/// Runs one simple query and writes its result. A query that fails gets an error response.
fn query(a: std.mem.Allocator, out: *std.ArrayList(u8), session: Session, sql: []const u8) !void {
    if (std.mem.trim(u8, sql, " \t\r\n;").len == 0) return wire.emptyQuery(out, gpa);
    const z = try a.allocSentinel(u8, sql.len, 0);
    @memcpy(z[0..sql.len], sql);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(session.conn, z.ptr, &res) != c.DuckDBSuccess) {
        return wire.errorResponse(out, gpa, "42000", std.mem.span(c.duckdb_result_error(&res)));
    }
    const ncols: usize = @intCast(c.duckdb_column_count(&res));
    const nrows: usize = @intCast(c.duckdb_row_count(&res));
    if (ncols == 0) return wire.commandComplete(out, gpa, "OK");

    var names = try a.alloc([]const u8, ncols);
    for (0..ncols) |i| names[i] = std.mem.span(c.duckdb_column_name(&res, @intCast(i)));
    try wire.rowDescription(out, gpa, names);

    var vals = try a.alloc(?[]const u8, ncols);
    for (0..nrows) |row| {
        for (0..ncols) |col| {
            if (c.duckdb_value_is_null(&res, @intCast(col), @intCast(row))) {
                vals[col] = null;
            } else {
                const v = c.duckdb_value_varchar(&res, @intCast(col), @intCast(row));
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

/// Logs in with the token and runs the count query; returns the value in the data row.
fn loginAndCount(link: tls.Link, a: std.mem.Allocator, token: []const u8) ![]const u8 {
    try link.writeAll(try startupPacket(a, "user\x00reader\x00database\x00x\x00\x00"));
    const ask = try readMsg(link, a);
    try std.testing.expectEqual(@as(u8, 'R'), ask.tag);
    try link.writeAll(try frame(a, 'p', try std.fmt.allocPrint(a, "{s}\x00", .{token})));
    var saw_ok = false;
    while (true) {
        const m = try readMsg(link, a);
        if (m.tag == 'R' and std.mem.eql(u8, m.body, &.{ 0, 0, 0, 0 })) saw_ok = true;
        if (m.tag == 'Z') break;
    }
    try std.testing.expect(saw_ok);
    try link.writeAll(try frame(a, 'Q', "SELECT count(*) || ':' || coalesce(max(v), 'none') FROM kv\x00"));
    var value: []const u8 = "";
    while (true) {
        const m = try readMsg(link, a);
        if (m.tag == 'D') value = m.body;
        if (m.tag == 'Z') break;
    }
    try link.writeAll(try frame(a, 'X', ""));
    return value;
}

test "the endpoint serves a query over TCP with the token, and refuses a wrong token" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const key_hex = "0201693a7fb2bd489646bb4714306fc4f0d902d8aef85aa5706cb0782ccd5fbc";
    const token = "test-token-123";
    const path = "endpoint-test.duckdb";
    try makeTestFile(path, key_hex, aa);
    defer _ = std.c.unlink(path);

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, key_hex, path, token, @as(?tls.Server, null), @as(?usize, 2) });

    {
        var stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
        defer stream.close(io);
        const value = try loginAndCount(.{ .fd = stream.socket.handle }, aa, token);
        try std.testing.expect(std.mem.indexOf(u8, value, "3:") != null);
    }
    {
        var stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
        defer stream.close(io);
        const link = tls.Link{ .fd = stream.socket.handle };
        try link.writeAll(try startupPacket(aa, "user\x00reader\x00\x00"));
        _ = try readMsg(link, aa);
        try link.writeAll(try frame(aa, 'p', "guess\x00"));
        const m = try readMsg(link, aa);
        try std.testing.expectEqual(@as(u8, 'E'), m.tag);
        try std.testing.expect(std.mem.indexOf(u8, m.body, "28P01") != null);
    }
    thread.join();
}

test "the endpoint upgrades to TLS on request and serves the query over it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const key_hex = "0201693a7fb2bd489646bb4714306fc4f0d902d8aef85aa5706cb0782ccd5fbc";
    const token = "test-token-123";
    const path = "endpoint-tls-test.duckdb";
    try makeTestFile(path, key_hex, aa);
    defer _ = std.c.unlink(path);

    var srv = try tls.Server.init("src/fixtures/tls/test-cert.pem", "src/fixtures/tls/test-key.pem", "");
    defer srv.deinit();

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, key_hex, path, token, @as(?tls.Server, srv), @as(?usize, 1) });

    var stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
    defer stream.close(io);
    const fd = stream.socket.handle;
    const plain = tls.Link{ .fd = fd };
    var req: [8]u8 = undefined;
    std.mem.writeInt(u32, req[0..4], 8, .big);
    std.mem.writeInt(u32, req[4..8], wire.ssl_request, .big);
    try plain.writeAll(&req);
    try std.testing.expectEqual(@as(u8, 'S'), try plain.takeByte());

    const ssl = try tls.connect(fd, "src/fixtures/tls/test-cert.pem", "localhost", null);
    defer tls.free(ssl);
    const value = try loginAndCount(.{ .fd = fd, .ssl = ssl }, aa, token);
    try std.testing.expect(std.mem.indexOf(u8, value, "3:") != null);
    thread.join();
}

test "a server with TLS configured refuses a plain connection" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const key_hex = "0201693a7fb2bd489646bb4714306fc4f0d902d8aef85aa5706cb0782ccd5fbc";
    const path = "endpoint-tls-required-test.duckdb";
    try makeTestFile(path, key_hex, aa);
    defer _ = std.c.unlink(path);

    var srv = try tls.Server.init("src/fixtures/tls/test-cert.pem", "src/fixtures/tls/test-key.pem", "");
    defer srv.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, key_hex, path, "test-token-123", @as(?tls.Server, srv), @as(?usize, 1) });

    var stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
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
    const key_hex = "0201693a7fb2bd489646bb4714306fc4f0d902d8aef85aa5706cb0782ccd5fbc";
    const token = "test-token-123";
    const path = "endpoint-mtls-test.duckdb";
    try makeTestFile(path, key_hex, aa);
    defer _ = std.c.unlink(path);

    var srv = try tls.Server.init("src/fixtures/tls/test-cert.pem", "src/fixtures/tls/test-key.pem", "src/fixtures/tls/ca-cert.pem");
    defer srv.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, key_hex, path, token, @as(?tls.Server, srv), @as(?usize, 2) });

    {
        var stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
        defer stream.close(io);
        const fd = stream.socket.handle;
        const plain = tls.Link{ .fd = fd };
        var req: [8]u8 = undefined;
        std.mem.writeInt(u32, req[0..4], 8, .big);
        std.mem.writeInt(u32, req[4..8], wire.ssl_request, .big);
        try plain.writeAll(&req);
        try std.testing.expectEqual(@as(u8, 'S'), try plain.takeByte());
        if (tls.connect(fd, "src/fixtures/tls/test-cert.pem", "localhost", null)) |ssl| {
            defer tls.free(ssl);
            if (loginAndCount(.{ .fd = fd, .ssl = ssl }, aa, token)) |_| {
                return error.TestUnexpectedResult;
            } else |_| {}
        } else |_| {}
    }
    {
        var stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
        defer stream.close(io);
        const fd = stream.socket.handle;
        const plain = tls.Link{ .fd = fd };
        var req: [8]u8 = undefined;
        std.mem.writeInt(u32, req[0..4], 8, .big);
        std.mem.writeInt(u32, req[4..8], wire.ssl_request, .big);
        try plain.writeAll(&req);
        try std.testing.expectEqual(@as(u8, 'S'), try plain.takeByte());
        const ssl = try tls.connect(fd, "src/fixtures/tls/test-cert.pem", "localhost", .{ .cert = "src/fixtures/tls/client-cert.pem", .key = "src/fixtures/tls/client-key.pem" });
        defer tls.free(ssl);
        const value = try loginAndCount(.{ .fd = fd, .ssl = ssl }, aa, token);
        try std.testing.expect(std.mem.indexOf(u8, value, "3:") != null);
    }
    thread.join();
}
