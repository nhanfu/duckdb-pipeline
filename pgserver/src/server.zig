const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const tls = @import("tls");

const gpa = std.heap.c_allocator;
const server_version = "16.0 (duck-pgserver)";
const max_startup_len: u32 = 10_000;
const max_password_len: u32 = 4096;
const max_message_len: u32 = 16 << 20;

pub const Shared = struct {
    db: c.duckdb_database,
    password: []const u8,
};

pub fn openDatabase(path: [:0]const u8) !c.duckdb_database {
    var db: c.duckdb_database = null;
    if (c.duckdb_open(path.ptr, &db) != c.DuckDBSuccess) return error.OpenFailed;
    return db;
}

pub fn listen(io: std.Io, host: []const u8, port: u16) !std.Io.net.Server {
    const addr = try std.Io.net.IpAddress.parseIp4(host, port);
    return addr.listen(io, .{ .reuse_address = true });
}

pub fn serveOn(io: std.Io, server: *std.Io.net.Server, shared: *Shared, max_clients: ?usize) void {
    var accepted: usize = 0;
    while (max_clients == null or accepted < max_clients.?) {
        const stream = server.accept(io) catch continue;
        accepted += 1;
        const t = std.Thread.spawn(.{}, clientMain, .{ io, stream, shared }) catch {
            stream.close(io);
            continue;
        };
        t.detach();
    }
}

fn clientMain(io: std.Io, stream: std.Io.net.Stream, shared: *Shared) void {
    defer stream.close(io);
    handle(stream.socket.handle, shared) catch {};
}

fn sendError(link: tls.Link, out: *std.ArrayList(u8), sqlstate: []const u8, msg: []const u8) !void {
    out.clearRetainingCapacity();
    try wire.errorResponse(out, gpa, sqlstate, msg);
    try link.writeAll(out.items);
    out.clearRetainingCapacity();
}

fn handle(fd: c_int, shared: *Shared) !void {
    const link = tls.Link{ .fd = fd };
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);

    while (true) {
        const len = try link.takeU32();
        const code = try link.takeU32();
        if (len < 8 or len > max_startup_len) return error.BadStartup;
        if (code == wire.ssl_request) {
            try link.writeAll("N");
            continue;
        }
        if (code != wire.protocol_v3) return error.BadStartup;
        _ = try link.take(a, len - 8);
        break;
    }

    out.clearRetainingCapacity();
    try wire.askCleartext(&out, gpa);
    try link.writeAll(out.items);
    out.clearRetainingCapacity();

    if (try link.takeByte() != 'p') return error.BadAuth;
    const plen = try link.takeU32();
    if (plen < 5 or plen > max_password_len) return error.BadAuth;
    const given = std.mem.trimEnd(u8, try link.take(a, plen - 4), "\x00");
    if (!std.mem.eql(u8, given, shared.password)) {
        try sendError(link, &out, "28P01", "password authentication failed");
        return error.AuthFailed;
    }

    try wire.authOk(&out, gpa);
    try wire.parameterStatus(&out, gpa, "server_version", server_version);
    try wire.parameterStatus(&out, gpa, "client_encoding", "UTF8");
    try wire.parameterStatus(&out, gpa, "datestyle", "ISO, MDY");
    try wire.parameterStatus(&out, gpa, "integer_datetimes", "on");
    try wire.parameterStatus(&out, gpa, "standard_conforming_strings", "on");
    try wire.parameterStatus(&out, gpa, "TimeZone", "UTC");
    try wire.readyForQuery(&out, gpa, 'I');
    try link.writeAll(out.items);
    out.clearRetainingCapacity();

    var conn: c.duckdb_connection = null;
    if (c.duckdb_connect(shared.db, &conn) != c.DuckDBSuccess) {
        try sendError(link, &out, "58000", "cannot open a session on the database");
        return error.OpenFailed;
    }
    defer c.duckdb_disconnect(&conn);

    var txn: u8 = 'I';
    var params = Params.init();
    while (true) {
        _ = arena.reset(.retain_capacity);
        const mtag = try link.takeByte();
        const mlen = try link.takeU32();
        if (mlen < 4 or mlen > max_message_len) return error.BadMessage;
        const body = try link.take(a, mlen - 4);
        switch (mtag) {
            'X' => return,
            'Q' => {
                out.clearRetainingCapacity();
                txn = try simpleQuery(a, &out, conn, &params, std.mem.sliceTo(body, 0), txn);
                try wire.readyForQuery(&out, gpa, txn);
                try link.writeAll(out.items);
            },
            else => {
                out.clearRetainingCapacity();
                try wire.errorResponse(&out, gpa, "0A000", "only the simple query protocol is implemented");
                try wire.readyForQuery(&out, gpa, txn);
                try link.writeAll(out.items);
            },
        }
    }
}

const Param = struct { name: []const u8, value: []const u8 };
const session_params = [_]Param{
    .{ .name = "datestyle", .value = "ISO, MDY" },
    .{ .name = "timezone", .value = "UTC" },
    .{ .name = "client_encoding", .value = "UTF8" },
    .{ .name = "standard_conforming_strings", .value = "on" },
    .{ .name = "application_name", .value = "" },
    .{ .name = "extra_float_digits", .value = "1" },
    .{ .name = "search_path", .value = "main" },
    .{ .name = "transaction_isolation", .value = "read committed" },
    .{ .name = "intervalstyle", .value = "postgres" },
    .{ .name = "integer_datetimes", .value = "on" },
    .{ .name = "client_min_messages", .value = "notice" },
    .{ .name = "lock_timeout", .value = "0" },
    .{ .name = "statement_timeout", .value = "0" },
    .{ .name = "idle_in_transaction_session_timeout", .value = "0" },
};

const Params = struct {
    values: [session_params.len][128]u8 = undefined,
    lens: [session_params.len]u8 = undefined,

    fn init() Params {
        var p: Params = .{};
        for (session_params, 0..) |param, i| p.store(i, param.value);
        return p;
    }

    fn store(self: *Params, i: usize, value: []const u8) void {
        const n = @min(value.len, self.values[i].len);
        @memcpy(self.values[i][0..n], value[0..n]);
        self.lens[i] = @intCast(n);
    }

    fn find(name: []const u8) ?usize {
        for (session_params, 0..) |param, i| {
            if (std.ascii.eqlIgnoreCase(param.name, name)) return i;
        }
        return null;
    }

    fn get(self: *const Params, i: usize) []const u8 {
        return self.values[i][0..self.lens[i]];
    }
};

const isolation_levels = [_][]const u8{ "read uncommitted", "read committed", "repeatable read", "serializable" };

fn isolationIn(sql: []const u8) ?[]const u8 {
    const at = std.ascii.findIgnoreCase(sql, "ISOLATION LEVEL") orelse return null;
    return std.mem.trimStart(u8, sql[at + "ISOLATION LEVEL".len ..], " \t\r\n");
}

fn parseLevel(rest: []const u8) ?[]const u8 {
    for (isolation_levels) |lvl| {
        if (rest.len < lvl.len or !std.ascii.eqlIgnoreCase(rest[0..lvl.len], lvl)) continue;
        if (rest.len == lvl.len or !std.ascii.isAlphanumeric(rest[lvl.len])) return lvl;
    }
    return null;
}

fn paramIndex(name: []const u8) usize {
    return Params.find(name) orelse unreachable;
}

fn unquote(v: []const u8) []const u8 {
    const t = std.mem.trim(u8, v, " \t");
    if (t.len >= 2 and t[0] == '\'' and t[t.len - 1] == '\'') return t[1 .. t.len - 1];
    return t;
}

fn sessionCommand(a: std.mem.Allocator, out: *std.ArrayList(u8), params: *Params, sql: []const u8) !bool {
    if (std.mem.indexOfScalar(u8, sql, ';') != null) return false;
    var words = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const verb = words.next() orelse return false;
    if (std.ascii.eqlIgnoreCase(verb, "SET") and std.ascii.findIgnoreCase(sql, "TRANSACTION") != null) {
        const rest = isolationIn(sql) orelse return false;
        const lvl = parseLevel(rest) orelse {
            try wire.errorResponse(out, gpa, "22023", "invalid value for transaction isolation level");
            return true;
        };
        params.store(paramIndex("transaction_isolation"), lvl);
        try wire.commandComplete(out, gpa, "SET");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "SET")) {
        var name = words.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(name, "SESSION") or std.ascii.eqlIgnoreCase(name, "LOCAL")) name = words.next() orelse return false;
        var rest = words.rest();
        if (std.ascii.eqlIgnoreCase(name, "TIME") and std.ascii.startsWithIgnoreCase(std.mem.trimStart(u8, rest, " "), "ZONE")) {
            name = "timezone";
            rest = std.mem.trimStart(u8, rest, " ")["ZONE".len..];
        }
        const idx = Params.find(name) orelse return false;
        const trimmed = std.mem.trimStart(u8, rest, " \t");
        const value = if (std.ascii.startsWithIgnoreCase(trimmed, "TO")) trimmed[2..] else if (std.mem.startsWith(u8, trimmed, "=")) trimmed[1..] else return false;
        const v = unquote(value);
        params.store(idx, if (std.ascii.eqlIgnoreCase(v, "DEFAULT")) session_params[idx].value else v);
        try wire.commandComplete(out, gpa, "SET");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "RESET")) {
        const name = words.next() orelse return false;
        const idx = Params.find(name) orelse return false;
        params.store(idx, session_params[idx].value);
        try wire.commandComplete(out, gpa, "RESET");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "SHOW")) {
        const name = words.next() orelse return false;
        const idx = Params.find(name) orelse return false;
        try wire.rowDescription(out, gpa, &.{.{ .name = session_params[idx].name, .oid = wire.text_oid }});
        try wire.dataRow(out, gpa, &.{params.get(idx)});
        try wire.commandComplete(out, gpa, "SHOW");
        return true;
    }
    _ = a;
    return false;
}

fn failed(txn: u8) u8 {
    return if (txn == 'I') 'I' else 'E';
}

fn txnTag(sql: []const u8) enum { begin, end, rollback, other } {
    var it = std.mem.tokenizeAny(u8, sql, " \t\r\n;");
    const first = it.next() orelse return .other;
    if (std.ascii.eqlIgnoreCase(first, "begin") or std.ascii.eqlIgnoreCase(first, "start")) return .begin;
    if (std.ascii.eqlIgnoreCase(first, "commit") or std.ascii.eqlIgnoreCase(first, "end")) return .end;
    if (std.ascii.eqlIgnoreCase(first, "rollback") or std.ascii.eqlIgnoreCase(first, "abort")) return .rollback;
    return .other;
}

fn simpleQuery(a: std.mem.Allocator, out: *std.ArrayList(u8), conn: c.duckdb_connection, params: *Params, sql: []const u8, txn_in: u8) !u8 {
    var txn = txn_in;
    var t = std.mem.trim(u8, sql, " \t\r\n;");
    if (t.len == 0) {
        try wire.emptyQuery(out, gpa);
        return txn;
    }
    if (txnTag(t) == .begin) if (isolationIn(t)) |rest| {
        const lvl = parseLevel(rest) orelse {
            try wire.errorResponse(out, gpa, "22023", "invalid value for transaction isolation level");
            return failed(txn);
        };
        params.store(paramIndex("transaction_isolation"), lvl);
        t = "BEGIN";
    };
    const tag = txnTag(t);
    if (txn == 'E' and tag == .end) {
        var res: c.duckdb_result = undefined;
        _ = c.duckdb_query(conn, "ROLLBACK", &res);
        c.duckdb_destroy_result(&res);
        try wire.commandComplete(out, gpa, "ROLLBACK");
        return 'I';
    }
    if (txn == 'E' and tag != .rollback) {
        try wire.errorResponse(out, gpa, "25P02", "current transaction is aborted, commands ignored until end of transaction block");
        return 'E';
    }
    if (try sessionCommand(a, out, params, t)) return txn;

    const z = try a.allocSentinel(u8, t.len, 0);
    @memcpy(z[0..t.len], t);
    var ex: c.duckdb_extracted_statements = null;
    defer c.duckdb_destroy_extracted(&ex);
    const count: usize = @intCast(c.duckdb_extract_statements(conn, z.ptr, &ex));
    if (c.duckdb_extract_statements_error(ex)) |msg| {
        try wire.errorResponse(out, gpa, "42601", std.mem.span(msg));
        return failed(txn);
    }
    if (count == 0) {
        try wire.emptyQuery(out, gpa);
        return txn;
    }

    for (0..count) |i| {
        var stmt: c.duckdb_prepared_statement = null;
        defer c.duckdb_destroy_prepare(&stmt);
        if (c.duckdb_prepare_extracted_statement(conn, ex, @intCast(i), &stmt) != c.DuckDBSuccess) {
            const msg = try a.dupe(u8, std.mem.span(c.duckdb_prepare_error(stmt)));
            try wire.errorResponse(out, gpa, "42000", msg);
            return failed(txn);
        }
        const kind = c.duckdb_prepared_statement_type(stmt);
        var res: c.duckdb_result = undefined;
        if (c.duckdb_execute_prepared(stmt, &res) != c.DuckDBSuccess) {
            const msg = try a.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
            c.duckdb_destroy_result(&res);
            try wire.errorResponse(out, gpa, "42000", msg);
            return failed(txn);
        }
        defer c.duckdb_destroy_result(&res);
        try writeResult(a, out, &res, kind, t);
        if (count == 1) switch (tag) {
            .begin => txn = 'T',
            .end, .rollback => txn = 'I',
            .other => {},
        };
    }
    return txn;
}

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

fn writeResult(a: std.mem.Allocator, out: *std.ArrayList(u8), res: *c.duckdb_result, kind: anytype, sql: []const u8) !void {
    const ncols: usize = @intCast(c.duckdb_column_count(res));
    const nrows: usize = @intCast(c.duckdb_row_count(res));
    if (kind != c.DUCKDB_STATEMENT_TYPE_SELECT or ncols == 0) {
        const changed: usize = @intCast(c.duckdb_rows_changed(res));
        var buf: [128]u8 = undefined;
        const tag = switch (kind) {
            c.DUCKDB_STATEMENT_TYPE_INSERT => try std.fmt.bufPrint(&buf, "INSERT 0 {d}", .{changed}),
            c.DUCKDB_STATEMENT_TYPE_UPDATE => try std.fmt.bufPrint(&buf, "UPDATE {d}", .{changed}),
            c.DUCKDB_STATEMENT_TYPE_DELETE => try std.fmt.bufPrint(&buf, "DELETE {d}", .{changed}),
            else => firstWordUpper(sql, &buf),
        };
        return wire.commandComplete(out, gpa, tag);
    }
    const cols = try a.alloc(wire.Column, ncols);
    for (cols, 0..) |*col, i| col.* = .{
        .name = std.mem.span(c.duckdb_column_name(res, @intCast(i))),
        .oid = oidOf(c.duckdb_column_type(res, @intCast(i))),
    };
    try wire.rowDescription(out, gpa, cols);
    const vals = try a.alloc(?[]const u8, ncols);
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
    var buf: [32]u8 = undefined;
    const tag = try std.fmt.bufPrint(&buf, "SELECT {d}", .{nrows});
    try wire.commandComplete(out, gpa, tag);
}

fn firstWordUpper(sql: []const u8, buf: []u8) []const u8 {
    var it = std.mem.tokenizeAny(u8, sql, " \t\r\n;");
    const first = it.next() orelse return "OK";
    const n = @min(first.len, buf.len);
    for (first[0..n], 0..) |ch, i| buf[i] = std.ascii.toUpper(ch);
    return buf[0..n];
}

const Client = struct {
    fn frame(a: std.mem.Allocator, tag: ?u8, body: []const u8) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        if (tag) |t| try out.append(a, t);
        var lb: [4]u8 = undefined;
        std.mem.writeInt(u32, &lb, @intCast(body.len + 4), .big);
        try out.appendSlice(a, &lb);
        try out.appendSlice(a, body);
        return out.toOwnedSlice(a);
    }

    fn startup(a: std.mem.Allocator, user: []const u8) ![]u8 {
        var body: std.ArrayList(u8) = .empty;
        var vb: [4]u8 = undefined;
        std.mem.writeInt(u32, &vb, wire.protocol_v3, .big);
        try body.appendSlice(a, &vb);
        try body.appendSlice(a, "user\x00");
        try body.appendSlice(a, user);
        try body.appendSlice(a, "\x00\x00");
        var out: std.ArrayList(u8) = .empty;
        var lb: [4]u8 = undefined;
        std.mem.writeInt(u32, &lb, @intCast(body.items.len + 4), .big);
        try out.appendSlice(a, &lb);
        try out.appendSlice(a, body.items);
        return out.toOwnedSlice(a);
    }
};

const Msg = struct { tag: u8, body: []u8 };

fn readMsg(link: tls.Link, a: std.mem.Allocator) !Msg {
    const tag = try link.takeByte();
    const len = try link.takeU32();
    if (len < 4) return error.BadMessage;
    return .{ .tag = tag, .body = try link.take(a, len - 4) };
}

fn connectTo(io: std.Io, port: u16) !tls.Link {
    const stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
    return .{ .fd = stream.socket.handle };
}

fn login(link: tls.Link, a: std.mem.Allocator, password: []const u8) !Msg {
    try link.writeAll(try Client.startup(a, "tester"));
    const ask = try readMsg(link, a);
    try std.testing.expectEqual(@as(u8, 'R'), ask.tag);
    try link.writeAll(try Client.frame(a, 'p', try std.fmt.allocPrint(a, "{s}\x00", .{password})));
    var saw_ok = false;
    while (true) {
        const m = try readMsg(link, a);
        if (m.tag == 'E') return m;
        if (m.tag == 'R' and std.mem.eql(u8, m.body, &.{ 0, 0, 0, 0 })) saw_ok = true;
        if (m.tag == 'Z') {
            try std.testing.expect(saw_ok);
            return m;
        }
    }
}

fn runSimple(link: tls.Link, a: std.mem.Allocator, sql: []const u8) ![]Msg {
    try link.writeAll(try Client.frame(a, 'Q', try std.fmt.allocPrint(a, "{s}\x00", .{sql})));
    var msgs: std.ArrayList(Msg) = .empty;
    while (true) {
        const m = try readMsg(link, a);
        try msgs.append(a, m);
        if (m.tag == 'Z') break;
    }
    return msgs.toOwnedSlice(a);
}

fn hasTag(msgs: []const Msg, tag: u8) bool {
    for (msgs) |m| if (m.tag == tag) return true;
    return false;
}

test "a transaction can name its isolation level, and SET TRANSACTION sets it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    var shared = Shared{ .db = try openDatabase(":memory:"), .password = "secret" };
    defer c.duckdb_close(&shared.db);
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    const begin = try runSimple(link, aa, "BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE");
    try std.testing.expect(!hasTag(begin, 'E'));
    try std.testing.expect(hasTag(begin, 'C'));
    try std.testing.expect(showed(try runSimple(link, aa, "SHOW transaction_isolation"), "repeatable read"));
    _ = try runSimple(link, aa, "COMMIT");

    const set_ans = try runSimple(link, aa, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
    try std.testing.expect(!hasTag(set_ans, 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SHOW transaction_isolation"), "serializable"));

    const bad = try runSimple(link, aa, "BEGIN ISOLATION LEVEL SNAPSHOT");
    try std.testing.expect(hasTag(bad, 'E'));
    _ = try runSimple(link, aa, "ROLLBACK");

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

fn showed(msgs: []const Msg, value: []const u8) bool {
    for (msgs) |m| {
        if (m.tag == 'D' and std.mem.indexOf(u8, m.body, value) != null) return true;
    }
    return false;
}

test "COMMIT after a failed statement ends the block as a rollback, without an error" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    var shared = Shared{ .db = try openDatabase(":memory:"), .password = "secret" };
    defer c.duckdb_close(&shared.db);
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "BEGIN");
    const failed_msgs = try runSimple(link, aa, "SELECT * FROM no_such_table");
    try std.testing.expect(hasTag(failed_msgs, 'E'));
    const commit_msgs = try runSimple(link, aa, "COMMIT");
    try std.testing.expect(!hasTag(commit_msgs, 'E'));
    var rolled_back = false;
    for (commit_msgs) |m| {
        if (m.tag == 'C' and std.mem.indexOf(u8, m.body, "ROLLBACK") != null) rolled_back = true;
    }
    try std.testing.expect(rolled_back);

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "the server refuses a wrong password, and serves DDL, writes and reads over TCP" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    var shared = Shared{ .db = try openDatabase(":memory:"), .password = "secret" };
    defer c.duckdb_close(&shared.db);
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 2) });

    const bad = try connectTo(io, port);
    const refused = try login(bad, aa, "wrong");
    try std.testing.expectEqual(@as(u8, 'E'), refused.tag);

    const good = try connectTo(io, port);
    const ready = try login(good, aa, "secret");
    try std.testing.expectEqual(@as(u8, 'Z'), ready.tag);

    _ = try runSimple(good, aa, "CREATE TABLE t(x int, name varchar)");
    const ins = try runSimple(good, aa, "INSERT INTO t VALUES (1, 'a'), (2, 'b')");
    try std.testing.expect(hasTag(ins, 'C'));
    const sel = try runSimple(good, aa, "SELECT sum(x) AS total FROM t");
    try std.testing.expect(hasTag(sel, 'T'));
    try std.testing.expect(hasTag(sel, 'D'));
    for (sel) |m| {
        if (m.tag == 'D') try std.testing.expect(std.mem.indexOf(u8, m.body, "3") != null);
    }
    const bad_sql = try runSimple(good, aa, "SELECT * FROM no_such_table");
    try std.testing.expect(hasTag(bad_sql, 'E'));
    const set_ans = try runSimple(good, aa, "SET DATESTYLE TO 'ISO'");
    try std.testing.expect(hasTag(set_ans, 'C'));
    try std.testing.expect(!hasTag(set_ans, 'E'));
    const show_ans = try runSimple(good, aa, "SHOW datestyle");
    var shown = false;
    for (show_ans) |m| {
        if (m.tag == 'D' and std.mem.indexOf(u8, m.body, "ISO") != null) shown = true;
    }
    try std.testing.expect(shown);

    try good.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}
