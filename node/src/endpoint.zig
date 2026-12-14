//! The read endpoint: PostgreSQL wire protocol, read-only, one client at a time. It serves
//! the node's DuckDB file opened READ_ONLY with the database key. Clients must send the token
//! from the read token file as their cleartext password; without a token the endpoint refuses
//! to start. TLS is not implemented yet, so the endpoint should only listen on loopback.
const std = @import("std");
const c = @import("duckc");
const config = @import("config.zig");
const wire = @import("wire.zig");

const gpa = std.heap.c_allocator;

pub const Error = error{ NoToken, BadHost, Listen, OpenFailed, OutOfMemory } || std.Io.Dir.ReadFileAllocError;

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
    std.debug.print("duck-node: read endpoint listening on {s}:{d}\n", .{ cfg.read_listen_host, cfg.read_listen_port });
    serveOn(io, &server, key_hex, data_file, token, null);
}

/// Accepts clients on a listening socket, one at a time. With `max_clients` set it returns after
/// that many clients (tests use this); otherwise it runs until the process stops.
pub fn serveOn(io: std.Io, server: *std.Io.net.Server, key_hex: []const u8, data_file: []const u8, token: []const u8, max_clients: ?usize) void {
    var served: usize = 0;
    while (max_clients == null or served < max_clients.?) : (served += 1) {
        var stream = server.accept(io) catch continue;
        defer stream.close(io);
        handle(io, stream, key_hex, data_file, token) catch |e| {
            std.debug.print("duck-node: client ended: {s}\n", .{@errorName(e)});
        };
    }
}

fn readMsg(r: *std.Io.Reader, a: std.mem.Allocator) !struct { tag: u8, body: []u8 } {
    const tag = try r.takeByte();
    const len = try r.takeInt(u32, .big);
    if (len < 4) return error.BadMessage;
    const body = try a.dupe(u8, try r.take(len - 4));
    return .{ .tag = tag, .body = body };
}

const TestClient = struct {
    stream: std.Io.net.Stream,
    io: std.Io,
    rbuf: [4096]u8 = undefined,
    wbuf: [4096]u8 = undefined,
    rd: std.Io.net.Stream.Reader = undefined,
    wr: std.Io.net.Stream.Writer = undefined,

    fn init(self: *TestClient) void {
        self.rd = self.stream.reader(self.io, &self.rbuf);
        self.wr = self.stream.writer(self.io, &self.wbuf);
    }

    fn send(self: *TestClient, bytes: []const u8) !void {
        try self.wr.interface.writeAll(bytes);
        try self.wr.interface.flush();
    }
};

fn frame(a: std.mem.Allocator, tag: ?u8, body: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    if (tag) |t| try out.append(a, t);
    const len: u32 = @intCast(body.len + 4);
    var lb: [4]u8 = undefined;
    std.mem.writeInt(u32, &lb, len, .big);
    try out.appendSlice(a, &lb);
    try out.appendSlice(a, body);
    return out.toOwnedSlice(a);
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
    _ = std.c.unlink(path);
    defer _ = std.c.unlink(path);

    {
        var db: c.duckdb_database = undefined;
        try std.testing.expect(c.duckdb_open(":memory:", &db) == c.DuckDBSuccess);
        defer c.duckdb_close(&db);
        var conn: c.duckdb_connection = undefined;
        try std.testing.expect(c.duckdb_connect(db, &conn) == c.DuckDBSuccess);
        defer c.duckdb_disconnect(&conn);
        const setup = try std.fmt.allocPrintSentinel(aa, "ATTACH '{s}' AS duckfile (ENCRYPTION_KEY '{s}'); USE duckfile; CREATE TABLE kv(k BIGINT, v VARCHAR); INSERT INTO kv VALUES (1, 'a'), (2, 'b'), (3, NULL); USE memory; DETACH duckfile;", .{ path, key_hex }, 0);
        try std.testing.expect(exec(conn, setup));
    }

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, key_hex, path, token, @as(?usize, 2) });

    {
        const stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
        defer stream.close(io);
        var cl = TestClient{ .stream = stream, .io = io };
        cl.init();
        var startup: std.ArrayList(u8) = .empty;
        try startup.appendSlice(aa, "user\x00reader\x00database\x00x\x00\x00");
        var pkt: std.ArrayList(u8) = .empty;
        var hdr: [8]u8 = undefined;
        std.mem.writeInt(u32, hdr[0..4], @intCast(startup.items.len + 8), .big);
        std.mem.writeInt(u32, hdr[4..8], 196608, .big);
        try pkt.appendSlice(aa, &hdr);
        try pkt.appendSlice(aa, startup.items);
        try cl.send(pkt.items);
        const ask = try readMsg(&cl.rd.interface, aa);
        try std.testing.expectEqual(@as(u8, 'R'), ask.tag);
        try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 3 }, ask.body);
        try cl.send(try frame(aa, 'p', try std.fmt.allocPrint(aa, "{s}\x00", .{token})));
        var saw_ok = false;
        while (true) {
            const m = try readMsg(&cl.rd.interface, aa);
            if (m.tag == 'R' and std.mem.eql(u8, m.body, &.{ 0, 0, 0, 0 })) saw_ok = true;
            if (m.tag == 'Z') break;
        }
        try std.testing.expect(saw_ok);
        try cl.send(try frame(aa, 'Q', "SELECT count(*) || ':' || coalesce(max(v), 'none') FROM kv\x00"));
        var got_row = false;
        while (true) {
            const m = try readMsg(&cl.rd.interface, aa);
            if (m.tag == 'D') {
                got_row = std.mem.indexOf(u8, m.body, "3:") != null;
            }
            if (m.tag == 'Z') break;
        }
        try std.testing.expect(got_row);
        try cl.send(try frame(aa, 'X', ""));
    }

    {
        const stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
        defer stream.close(io);
        var cl = TestClient{ .stream = stream, .io = io };
        cl.init();
        var pkt: std.ArrayList(u8) = .empty;
        var hdr: [8]u8 = undefined;
        const body = "user\x00reader\x00\x00";
        std.mem.writeInt(u32, hdr[0..4], @intCast(body.len + 8), .big);
        std.mem.writeInt(u32, hdr[4..8], 196608, .big);
        try pkt.appendSlice(aa, &hdr);
        try pkt.appendSlice(aa, body);
        try cl.send(pkt.items);
        _ = try readMsg(&cl.rd.interface, aa);
        try cl.send(try frame(aa, 'p', "guess\x00"));
        const m = try readMsg(&cl.rd.interface, aa);
        try std.testing.expectEqual(@as(u8, 'E'), m.tag);
        try std.testing.expect(std.mem.indexOf(u8, m.body, "28P01") != null);
    }

    thread.join();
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

fn handle(io: std.Io, stream: std.Io.net.Stream, key_hex: []const u8, data_file: []const u8, token: []const u8) !void {
    var rbuf: [8192]u8 = undefined;
    var wbuf: [8192]u8 = undefined;
    var rd = stream.reader(io, &rbuf);
    var wr = stream.writer(io, &wbuf);
    const r = &rd.interface;
    const w = &wr.interface;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();

    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    while (true) {
        const len = try r.takeInt(u32, .big);
        const code = try r.takeInt(u32, .big);
        if (len < 8) return error.BadStartup;
        if (code == wire.ssl_request) {
            try w.writeAll("N");
            try w.flush();
            continue;
        }
        if (code != wire.protocol_v3) return error.BadStartup;
        _ = try r.take(len - 8);
        break;
    }

    out.clearRetainingCapacity();
    try wire.askCleartext(&out, gpa);
    try w.writeAll(out.items);
    try w.flush();

    const tag = try r.takeByte();
    if (tag != 'p') return error.BadAuth;
    const plen = try r.takeInt(u32, .big);
    if (plen < 5 or plen > 4096) return error.BadAuth;
    const pw = try r.take(plen - 4);
    const given = std.mem.trimEnd(u8, pw, "\x00");
    if (!sameBytes(given, token)) {
        out.clearRetainingCapacity();
        try wire.errorResponse(&out, gpa, "28P01", "password authentication failed");
        try w.writeAll(out.items);
        try w.flush();
        return error.AuthFailed;
    }

    var session = Session.open(data_file, key_hex) catch {
        out.clearRetainingCapacity();
        try wire.errorResponse(&out, gpa, "58000", "cannot open the data file");
        try w.writeAll(out.items);
        try w.flush();
        return error.OpenFailed;
    };
    defer session.close();

    out.clearRetainingCapacity();
    try wire.authOk(&out, gpa);
    try wire.parameterStatus(&out, gpa, "server_version", "16.0 (duck-node)");
    try wire.parameterStatus(&out, gpa, "client_encoding", "UTF8");
    try wire.readyForQuery(&out, gpa);
    try w.writeAll(out.items);
    try w.flush();

    while (true) {
        _ = arena.reset(.retain_capacity);
        const mtag = try r.takeByte();
        const mlen = try r.takeInt(u32, .big);
        if (mlen < 4) return error.BadMessage;
        const body = try r.take(mlen - 4);
        out.clearRetainingCapacity();
        switch (mtag) {
            'X' => return,
            'Q' => try query(a, &out, session, std.mem.sliceTo(body, 0)),
            else => try wire.errorResponse(&out, gpa, "0A000", "only simple queries are supported"),
        }
        try wire.readyForQuery(&out, gpa);
        try w.writeAll(out.items);
        try w.flush();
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
