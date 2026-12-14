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
    while (true) {
        var stream = server.accept(io) catch continue;
        defer stream.close(io);
        handle(io, stream, key_hex, data_file, token) catch |e| {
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
