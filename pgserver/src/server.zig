const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const tls = @import("tls");
const common = @import("common.zig");
const db = @import("db.zig");
const ext = @import("ext.zig");
const savepoint = @import("savepoint.zig");
const session = @import("session.zig");

pub const Shared = db.Shared;

pub fn listen(io: std.Io, host: []const u8, port: u16) !std.Io.net.Server {
    const addr = try std.Io.net.IpAddress.parseIp4(host, port);
    return addr.listen(io, .{ .reuse_address = true });
}

pub fn serveOn(io: std.Io, server: *std.Io.net.Server, shared: *db.Shared, max_clients: ?usize) void {
    var accepted: usize = 0;
    var clients: std.ArrayList(std.Thread) = .empty;
    defer if (max_clients != null) {
        for (clients.items) |t| t.join();
        clients.deinit(common.gpa);
    };
    while (max_clients == null or accepted < max_clients.?) {
        const stream = server.accept(io) catch continue;
        accepted += 1;
        const t = std.Thread.spawn(.{}, clientMain, .{ io, stream, shared }) catch {
            stream.close(io);
            continue;
        };
        if (max_clients == null) {
            t.detach();
        } else {
            clients.append(common.gpa, t) catch t.detach();
        }
    }
}

pub fn clientMain(io: std.Io, stream: std.Io.net.Stream, shared: *db.Shared) void {
    defer stream.close(io);
    handle(stream.socket.handle, shared) catch |e| std.debug.print("duck-pgserver: connection ended: {s}\n", .{@errorName(e)});
}

pub fn handle(fd: c_int, shared: *db.Shared) !void {
    const link = tls.Link{ .fd = fd };
    var arena = std.heap.ArenaAllocator.init(common.gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(common.gpa);

    var startup: []u8 = &.{};
    while (true) {
        const len = try link.takeU32();
        const code = try link.takeU32();
        if (len < 8 or len > common.max_startup_len) return error.BadStartup;
        if (code == wire.ssl_request) {
            try link.writeAll("N");
            continue;
        }
        if (code != wire.protocol_v3) return error.BadStartup;
        startup = try link.take(a, len - 8);
        break;
    }

    out.clearRetainingCapacity();
    try wire.askCleartext(&out, common.gpa);
    try link.writeAll(out.items);
    out.clearRetainingCapacity();

    if (try link.takeByte() != 'p') return error.BadAuth;
    const plen = try link.takeU32();
    if (plen < 5 or plen > common.max_password_len) return error.BadAuth;
    const given = std.mem.trimEnd(u8, try link.take(a, plen - 4), "\x00");
    if (!std.mem.eql(u8, given, shared.password)) {
        try common.sendError(link, &out, "28P01", "password authentication failed");
        return error.AuthFailed;
    }

    const user = db.startupValue(startup, "user") orelse "";
    const db_name = db.startupValue(startup, "database") orelse user;
    const database = shared.acquire(db_name) catch |e| {
        out.clearRetainingCapacity();
        var buf: [256]u8 = undefined;
        switch (e) {
            error.NoDatabase => try wire.errorResponse(&out, common.gpa, "3D000", try std.fmt.bufPrint(&buf, "database \"{s}\" does not exist", .{db_name})),
            else => try wire.errorResponse(&out, common.gpa, "58000", "cannot open the database"),
        }
        try link.writeAll(out.items);
        return error.NoDatabase;
    };
    defer shared.release(database);
    try wire.authOk(&out, common.gpa);
    try wire.parameterStatus(&out, common.gpa, "server_version", common.server_version);
    try wire.parameterStatus(&out, common.gpa, "client_encoding", "UTF8");
    try wire.parameterStatus(&out, common.gpa, "datestyle", "ISO, MDY");
    try wire.parameterStatus(&out, common.gpa, "integer_datetimes", "on");
    try wire.parameterStatus(&out, common.gpa, "standard_conforming_strings", "on");
    try wire.parameterStatus(&out, common.gpa, "TimeZone", "UTC");
    try wire.readyForQuery(&out, common.gpa, 'I');
    try link.writeAll(out.items);
    out.clearRetainingCapacity();

    var conn: c.duckdb_connection = null;
    if (c.duckdb_connect(database.handle, &conn) != c.DuckDBSuccess) {
        try common.sendError(link, &out, "58000", "cannot open a session on the database");
        return error.OpenFailed;
    }
    defer c.duckdb_disconnect(&conn);
    try db.installCompatMacros(conn);
    var sess = session.Session{ .shared = shared, .conn = conn, .params = session.Params.init(), .txid = shared.locks.begin(), .ext = ext.Ext.init() };
    defer sess.ext.deinit();
    defer shared.locks.releaseAll(common.gpa, sess.txid);
    defer savepoint.endSavepoints(&sess);

    var txn: u8 = 'I';
    while (true) {
        _ = arena.reset(.retain_capacity);
        const mtag = try link.takeByte();
        const mlen = try link.takeU32();
        if (mlen < 4 or mlen > common.max_message_len) return error.BadMessage;
        const body = try link.take(a, mlen - 4);
        switch (mtag) {
            'X' => return,
            'Q' => {
                out.clearRetainingCapacity();
                txn = session.simpleQuery(a, &out, &sess, std.mem.sliceTo(body, 0), txn) catch |e| blk: {
                    out.clearRetainingCapacity();
                    try wire.errorResponse(&out, common.gpa, "XX000", @errorName(e));
                    break :blk common.failed(txn);
                };
                if (txn == 'I') {
                    shared.locks.releaseAll(common.gpa, sess.txid);
                    savepoint.endSavepoints(&sess);
                }
                try wire.readyForQuery(&out, common.gpa, txn);
                try link.writeAll(out.items);
            },
            'S' => {
                out.clearRetainingCapacity();
                sess.ext.skip = false;
                if (txn == 'I') {
                    shared.locks.releaseAll(common.gpa, sess.txid);
                    savepoint.endSavepoints(&sess);
                }
                try wire.readyForQuery(&out, common.gpa, txn);
                try link.writeAll(out.items);
            },
            'P', 'B', 'D', 'E', 'C', 'H' => {
                out.clearRetainingCapacity();
                if (!sess.ext.skip) {
                    txn = switch (mtag) {
                        'P' => try ext.extParse(&sess, &out, txn, body),
                        'B' => try ext.extBind(&sess, &out, txn, body),
                        'D' => try ext.extDescribe(a, &sess, &out, txn, body),
                        'E' => try ext.extExecute(a, &sess, &out, txn, body),
                        'C' => try ext.extClose(&sess, &out, txn, body),
                        else => txn,
                    };
                }
                try link.writeAll(out.items);
            },
            else => {
                out.clearRetainingCapacity();
                try wire.errorResponse(&out, common.gpa, "0A000", "unknown message type");
                try wire.readyForQuery(&out, common.gpa, txn);
                try link.writeAll(out.items);
            },
        }
    }
}

test {
    _ = @import("tests_protocol.zig");
    _ = @import("tests_schema.zig");
    _ = @import("tests_catalog.zig");
    _ = @import("tests_constraints.zig");
}
