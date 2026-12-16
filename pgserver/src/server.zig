const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const tls = @import("tls");
const locks = @import("locks.zig");

const gpa = std.heap.c_allocator;
const server_version = "16.0 (duck-pgserver)";
const max_startup_len: u32 = 10_000;
const max_password_len: u32 = 4096;
const max_message_len: u32 = 16 << 20;

pub const Database = struct {
    handle: c.duckdb_database,
    sessions: usize = 0,
};

pub const Shared = struct {
    io: std.Io,
    data_dir: []const u8,
    password: []const u8,
    mu: std.c.pthread_mutex_t = std.mem.zeroes(std.c.pthread_mutex_t),
    registry: std.StringHashMapUnmanaged(*Database) = .empty,
    catalog: c.duckdb_connection = null,
    locks: locks.Manager = undefined,

    pub fn init(io: std.Io, data_dir: []const u8, password: []const u8) !Shared {
        var s = Shared{ .io = io, .data_dir = data_dir, .password = password, .locks = locks.Manager.init(io) };
        try s.openSystem();
        return s;
    }

    fn lock(self: *Shared) void {
        _ = std.c.pthread_mutex_lock(&self.mu);
    }

    fn unlock(self: *Shared) void {
        _ = std.c.pthread_mutex_unlock(&self.mu);
    }

    fn pathOf(self: *const Shared, a: std.mem.Allocator, name: []const u8) ![:0]u8 {
        return std.fmt.allocPrintSentinel(a, "{s}/{s}.duckdb", .{ self.data_dir, name }, 0);
    }

    fn openSystem(self: *Shared) !void {
        const path = try self.pathOf(gpa, "postgres");
        defer gpa.free(path);
        const d = try allocDatabase(path);
        try self.registry.put(gpa, "postgres", d);
        if (c.duckdb_connect(d.handle, &self.catalog) != c.DuckDBSuccess) return error.OpenFailed;
        try execOk(self.catalog, "CREATE TABLE IF NOT EXISTS pg_database(oid INTEGER PRIMARY KEY, datname VARCHAR)");
        try execOk(self.catalog, "INSERT INTO pg_database SELECT 1, 'template1' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'template1')");
        try execOk(self.catalog, "INSERT INTO pg_database SELECT 4, 'template0' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'template0')");
        try execOk(self.catalog, "INSERT INTO pg_database SELECT 5, 'postgres' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'postgres')");
        for ([_][]const u8{ "template0", "template1" }) |name| {
            const tp = try self.pathOf(gpa, name);
            defer gpa.free(tp);
            const t = try allocDatabase(tp);
            try self.registry.put(gpa, name, t);
        }
    }

    fn exists(self: *Shared, name: []const u8) !bool {
        var a = std.heap.ArenaAllocator.init(gpa);
        defer a.deinit();
        const sql = try std.fmt.allocPrintSentinel(a.allocator(), "SELECT count(*) FROM pg_database WHERE datname = '{s}'", .{name}, 0);
        var res: c.duckdb_result = undefined;
        if (c.duckdb_query(self.catalog, sql.ptr, &res) != c.DuckDBSuccess) {
            c.duckdb_destroy_result(&res);
            return error.Catalog;
        }
        defer c.duckdb_destroy_result(&res);
        return c.duckdb_value_int64(&res, 0, 0) > 0;
    }

    pub fn acquire(self: *Shared, name: []const u8) !*Database {
        self.lock();
        defer self.unlock();
        if (!try self.exists(name)) return error.NoDatabase;
        if (self.registry.get(name)) |d| {
            d.sessions += 1;
            return d;
        }
        const path = try self.pathOf(gpa, name);
        defer gpa.free(path);
        const d = try allocDatabase(path);
        d.sessions = 1;
        try self.registry.put(gpa, try gpa.dupe(u8, name), d);
        return d;
    }

    pub fn release(self: *Shared, d: *Database) void {
        self.lock();
        defer self.unlock();
        d.sessions -= 1;
    }

    fn create(self: *Shared, name: []const u8, template: ?[]const u8) !void {
        if (!validName(name)) return error.InvalidName;
        self.lock();
        defer self.unlock();
        if (try self.exists(name)) return error.Duplicate;
        const path = try self.pathOf(gpa, name);
        defer gpa.free(path);
        if (template == null or std.mem.eql(u8, template.?, "template0")) {
            const d = try allocDatabase(path);
            c.duckdb_close(&d.handle);
            gpa.destroy(d);
        } else {
            const tname = template.?;
            if (!try self.exists(tname)) return error.NoDatabase;
            const tdb = try self.handleLocked(tname);
            var conn: c.duckdb_connection = null;
            if (c.duckdb_connect(tdb.handle, &conn) != c.DuckDBSuccess) return error.OpenFailed;
            defer c.duckdb_disconnect(&conn);
            var a = std.heap.ArenaAllocator.init(gpa);
            defer a.deinit();
            const sql = try std.fmt.allocPrintSentinel(a.allocator(), "ATTACH '{s}' AS \"{s}\"; COPY FROM DATABASE \"{s}\" TO \"{s}\"; DETACH \"{s}\";", .{ path, name, tname, name, name }, 0);
            try execOk(conn, sql);
        }
        try execOk(self.catalog, try std.fmt.allocPrintSentinel(gpa, "INSERT INTO pg_database SELECT greatest(16384, coalesce(max(oid), 16383) + 1), '{s}' FROM pg_database", .{name}, 0));
    }

    fn handleLocked(self: *Shared, name: []const u8) !*Database {
        if (self.registry.get(name)) |d| return d;
        const path = try self.pathOf(gpa, name);
        defer gpa.free(path);
        const d = try allocDatabase(path);
        try self.registry.put(gpa, try gpa.dupe(u8, name), d);
        return d;
    }

    fn drop(self: *Shared, name: []const u8) !void {
        self.lock();
        defer self.unlock();
        if (std.mem.eql(u8, name, "postgres")) return error.Busy;
        if (!try self.exists(name)) return error.NoDatabase;
        if (self.registry.get(name)) |d| {
            if (d.sessions > 0) return error.Busy;
            c.duckdb_close(&d.handle);
            if (self.registry.fetchRemove(name)) |kv| gpa.free(kv.key);
            gpa.destroy(d);
        }
        const path = try self.pathOf(gpa, name);
        defer gpa.free(path);
        std.Io.Dir.cwd().deleteFile(self.io, path) catch {};
        const wal = try std.fmt.allocPrint(gpa, "{s}.wal", .{path});
        defer gpa.free(wal);
        std.Io.Dir.cwd().deleteFile(self.io, wal) catch {};
        try execOk(self.catalog, try std.fmt.allocPrintSentinel(gpa, "DELETE FROM pg_database WHERE datname = '{s}'", .{name}, 0));
    }
};

fn allocDatabase(path: []const u8) !*Database {
    const z = try gpa.allocSentinel(u8, path.len, 0);
    defer gpa.free(z);
    @memcpy(z[0..path.len], path);
    const d = try gpa.create(Database);
    errdefer gpa.destroy(d);
    if (c.duckdb_open(z.ptr, &d.handle) != c.DuckDBSuccess) return error.OpenFailed;
    d.* = .{ .handle = d.handle, .sessions = 0 };
    return d;
}

fn execOk(conn: c.duckdb_connection, sql: []const u8) !void {
    const z = try gpa.allocSentinel(u8, sql.len, 0);
    defer gpa.free(z);
    @memcpy(z[0..sql.len], sql);
    var res: c.duckdb_result = undefined;
    if (c.duckdb_query(conn, z.ptr, &res) != c.DuckDBSuccess) {
        c.duckdb_destroy_result(&res);
        return error.Catalog;
    }
    c.duckdb_destroy_result(&res);
}

fn validName(name: []const u8) bool {
    if (name.len == 0 or name.len > 63) return false;
    for (name) |ch| {
        if (!std.ascii.isAlphanumeric(ch) and ch != '_') return false;
    }
    return true;
}

fn foldName(a: std.mem.Allocator, raw: []const u8) ![]const u8 {
    if (raw.len >= 2 and raw[0] == '"' and raw[raw.len - 1] == '"') return raw[1 .. raw.len - 1];
    return std.ascii.allocLowerString(a, raw);
}

fn databaseCommand(a: std.mem.Allocator, out: *std.ArrayList(u8), shared: *Shared, sql: []const u8) !bool {
    var words = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const w1 = words.next() orelse return false;
    const w2 = words.next() orelse return false;
    const create = std.ascii.eqlIgnoreCase(w1, "CREATE");
    const drop = std.ascii.eqlIgnoreCase(w1, "DROP");
    if (!((create or drop) and std.ascii.eqlIgnoreCase(w2, "DATABASE"))) return false;
    var next = words.next() orelse return false;
    var if_exists = false;
    if (drop and std.ascii.eqlIgnoreCase(next, "IF")) {
        _ = words.next();
        next = words.next() orelse return false;
        if_exists = true;
    }
    const name = try foldName(a, next);
    if (create) {
        var template: ?[]const u8 = null;
        while (words.next()) |w| {
            if (std.ascii.eqlIgnoreCase(w, "TEMPLATE")) {
                template = try foldName(a, words.next() orelse break);
            }
        }
        shared.create(name, template) catch |e| {
            try databaseError(out, e, name);
            return true;
        };
        try wire.commandComplete(out, gpa, "CREATE DATABASE");
        return true;
    }
    shared.drop(name) catch |e| {
        if (e == error.NoDatabase and if_exists) {
            try wire.commandComplete(out, gpa, "DROP DATABASE");
            return true;
        }
        try databaseError(out, e, name);
        return true;
    };
    try wire.commandComplete(out, gpa, "DROP DATABASE");
    return true;
}

fn databaseError(out: *std.ArrayList(u8), e: anyerror, name: []const u8) !void {
    var buf: [256]u8 = undefined;
    switch (e) {
        error.NoDatabase => try wire.errorResponse(out, gpa, "3D000", try std.fmt.bufPrint(&buf, "database \"{s}\" does not exist", .{name})),
        error.Duplicate => try wire.errorResponse(out, gpa, "42P04", try std.fmt.bufPrint(&buf, "database \"{s}\" already exists", .{name})),
        error.Busy => try wire.errorResponse(out, gpa, "55006", try std.fmt.bufPrint(&buf, "database \"{s}\" is being accessed by other users", .{name})),
        error.InvalidName => try wire.errorResponse(out, gpa, "42602", "invalid database name"),
        else => try wire.errorResponse(out, gpa, "58000", "cannot run the database command"),
    }
}

fn startupValue(body: []const u8, key: []const u8) ?[]const u8 {
    var it = std.mem.splitScalar(u8, body, 0);
    while (it.next()) |k| {
        if (k.len == 0) break;
        const v = it.next() orelse break;
        if (std.mem.eql(u8, k, key)) return v;
    }
    return null;
}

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

    var startup: []u8 = &.{};
    while (true) {
        const len = try link.takeU32();
        const code = try link.takeU32();
        if (len < 8 or len > max_startup_len) return error.BadStartup;
        if (code == wire.ssl_request) {
            try link.writeAll("N");
            continue;
        }
        if (code != wire.protocol_v3) return error.BadStartup;
        startup = try link.take(a, len - 8);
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

    const user = startupValue(startup, "user") orelse "";
    const db_name = startupValue(startup, "database") orelse user;
    const database = shared.acquire(db_name) catch |e| {
        out.clearRetainingCapacity();
        var buf: [256]u8 = undefined;
        switch (e) {
            error.NoDatabase => try wire.errorResponse(&out, gpa, "3D000", try std.fmt.bufPrint(&buf, "database \"{s}\" does not exist", .{db_name})),
            else => try wire.errorResponse(&out, gpa, "58000", "cannot open the database"),
        }
        try link.writeAll(out.items);
        return error.NoDatabase;
    };
    defer shared.release(database);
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
    if (c.duckdb_connect(database.handle, &conn) != c.DuckDBSuccess) {
        try sendError(link, &out, "58000", "cannot open a session on the database");
        return error.OpenFailed;
    }
    defer c.duckdb_disconnect(&conn);
    var sess = Session{ .shared = shared, .conn = conn, .params = Params.init(), .txid = shared.locks.begin(), .ext = Ext.init() };
    defer sess.ext.deinit();
    defer shared.locks.releaseAll(gpa, sess.txid);
    defer endSavepoints(&sess);

    var txn: u8 = 'I';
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
                txn = try simpleQuery(a, &out, &sess, std.mem.sliceTo(body, 0), txn);
                if (txn == 'I') {
                    shared.locks.releaseAll(gpa, sess.txid);
                    endSavepoints(&sess);
                }
                try wire.readyForQuery(&out, gpa, txn);
                try link.writeAll(out.items);
            },
            'S' => {
                out.clearRetainingCapacity();
                sess.ext.skip = false;
                if (txn == 'I') {
                    shared.locks.releaseAll(gpa, sess.txid);
                    endSavepoints(&sess);
                }
                try wire.readyForQuery(&out, gpa, txn);
                try link.writeAll(out.items);
            },
            'P', 'B', 'D', 'E', 'C', 'H' => {
                out.clearRetainingCapacity();
                if (!sess.ext.skip) {
                    txn = switch (mtag) {
                        'P' => try extParse(&sess, &out, txn, body),
                        'B' => try extBind(&sess, &out, txn, body),
                        'D' => try extDescribe(a, &sess, &out, txn, body),
                        'E' => try extExecute(a, &sess, &out, txn, body),
                        'C' => try extClose(&sess, &out, txn, body),
                        else => txn,
                    };
                }
                try link.writeAll(out.items);
            },
            else => {
                out.clearRetainingCapacity();
                try wire.errorResponse(&out, gpa, "0A000", "unknown message type");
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


const Reader = struct {
    b: []const u8,
    pos: usize = 0,

    fn byte(self: *Reader) ?u8 {
        if (self.pos >= self.b.len) return null;
        self.pos += 1;
        return self.b[self.pos - 1];
    }

    fn u16v(self: *Reader) ?u16 {
        if (self.pos + 2 > self.b.len) return null;
        const v = std.mem.readInt(u16, self.b[self.pos..][0..2], .big);
        self.pos += 2;
        return v;
    }

    fn i32v(self: *Reader) ?i32 {
        if (self.pos + 4 > self.b.len) return null;
        const v = std.mem.readInt(i32, self.b[self.pos..][0..4], .big);
        self.pos += 4;
        return v;
    }

    fn str(self: *Reader) ?[]const u8 {
        const end = std.mem.indexOfScalarPos(u8, self.b, self.pos, 0) orelse return null;
        const v = self.b[self.pos..end];
        self.pos = end + 1;
        return v;
    }

    fn bytes(self: *Reader, n: usize) ?[]const u8 {
        if (self.pos + n > self.b.len) return null;
        const v = self.b[self.pos .. self.pos + n];
        self.pos += n;
        return v;
    }
};

const Stmt = struct { sql: []const u8, oids: []const u32 };
const Portal = struct { sql: []const u8, oids: []const u32, params: []const ?[]const u8 };

const Ext = struct {
    arena: std.heap.ArenaAllocator,
    stmts: std.StringHashMapUnmanaged(Stmt) = .empty,
    portals: std.StringHashMapUnmanaged(Portal) = .empty,
    skip: bool = false,

    fn init() Ext {
        return .{ .arena = std.heap.ArenaAllocator.init(gpa) };
    }

    fn deinit(self: *Ext) void {
        self.arena.deinit();
    }

    fn alloc(self: *Ext) std.mem.Allocator {
        return self.arena.allocator();
    }
};

fn emptyMsg(out: *std.ArrayList(u8), tag: u8) !void {
    try out.append(gpa, tag);
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, 4, .big);
    try out.appendSlice(gpa, &b);
}

fn extFail(sess: *Session, out: *std.ArrayList(u8), txn: u8, code: []const u8, msg: []const u8) !u8 {
    try wire.errorResponse(out, gpa, code, msg);
    sess.ext.skip = true;
    return failed(txn);
}

fn extParse(sess: *Session, out: *std.ArrayList(u8), txn: u8, body: []const u8) !u8 {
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
        const msg = try std.fmt.allocPrint(gpa, "prepared statement \"{s}\" already exists", .{name});
        defer gpa.free(msg);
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

fn extBind(sess: *Session, out: *std.ArrayList(u8), txn: u8, body: []const u8) !u8 {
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
        const msg = try std.fmt.allocPrint(gpa, "prepared statement \"{s}\" does not exist", .{stmt_name});
        defer gpa.free(msg);
        return extFail(sess, out, txn, "26000", msg);
    };
    try sess.ext.portals.put(al, try al.dupe(u8, portal), .{ .sql = st.sql, .oids = st.oids, .params = values });
    try emptyMsg(out, '2');
    return txn;
}

fn prepareText(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8, stmt: *c.duckdb_prepared_statement) ![]const u8 {
    const z = try a.allocSentinel(u8, sql.len, 0);
    @memcpy(z[0..sql.len], sql);
    if (c.duckdb_prepare(conn, z.ptr, stmt) != c.DuckDBSuccess) {
        return a.dupe(u8, std.mem.span(c.duckdb_prepare_error(stmt.*)));
    }
    return "";
}

fn oidOfParam(t: c.duckdb_type) u32 {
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

fn extDescribe(a: std.mem.Allocator, sess: *Session, out: *std.ArrayList(u8), txn: u8, body: []const u8) !u8 {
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
    if (perr.len > 0) return extFail(sess, out, txn, "42000", perr);

    if (kind == 'S') {
        const n: usize = @intCast(c.duckdb_nparams(stmt));
        const declared = sess.ext.stmts.get(name).?.oids;
        try wire.writeInt16(out, gpa, @intCast(n));
        for (0..n) |i| {
            const oid: u32 = if (i < declared.len and declared[i] != 0) declared[i] else oidOfParam(c.duckdb_param_type(stmt, @intCast(i + 1)));
            try wire.writeInt32(out, gpa, oid);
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
        .oid = oidOf(c.duckdb_prepared_statement_column_type(stmt, @intCast(i))),
    };
    try wire.rowDescription(out, gpa, cols);
    return txn;
}

const BindError = struct { code: []const u8, msg: []const u8 };

fn bindParams(stmt: c.duckdb_prepared_statement, oids: []const u32, params: []const ?[]const u8) ?BindError {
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

fn extExecute(a: std.mem.Allocator, sess: *Session, out: *std.ArrayList(u8), txn_in: u8, body: []const u8) !u8 {
    var txn = txn_in;
    var r = Reader{ .b = body };
    const name = r.str() orelse return extFail(sess, out, txn, "08P01", "bad Execute message");
    _ = r.i32v() orelse return extFail(sess, out, txn, "08P01", "bad Execute message");
    const portal = sess.ext.portals.get(name) orelse return extFail(sess, out, txn, "34000", "portal does not exist");
    const tag = txnTag(portal.sql);
    if (txn == 'E' and tag != .rollback and tag != .end) return extFail(sess, out, txn, "25P02", "current transaction is aborted, commands ignored until end of transaction block");

    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    const perr = try prepareText(a, sess.conn, portal.sql, &stmt);
    if (perr.len > 0) return extFail(sess, out, txn, "42000", perr);

    if (c.duckdb_nparams(stmt) != portal.params.len) return extFail(sess, out, txn, "08P01", "wrong number of parameters");
    if (bindParams(stmt, portal.oids, portal.params)) |e| return extFail(sess, out, txn, e.code, e.msg);

    if (txn == 'E' and tag == .end) {
        var res: c.duckdb_result = undefined;
        _ = c.duckdb_query(sess.conn, "ROLLBACK", &res);
        c.duckdb_destroy_result(&res);
        try wire.commandComplete(out, gpa, "ROLLBACK");
        return 'I';
    }
    try lockWrites(a, sess, portal.sql, portal.oids, portal.params);
    const kind = c.duckdb_prepared_statement_type(stmt);
    var res: c.duckdb_result = undefined;
    if (c.duckdb_execute_prepared(stmt, &res) != c.DuckDBSuccess) {
        const msg = try a.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
        c.duckdb_destroy_result(&res);
        return extFail(sess, out, txn, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
    }
    defer c.duckdb_destroy_result(&res);
    try writeResult(a, out, &res, kind, portal.sql, false);
    switch (tag) {
        .begin => txn = 'T',
        .end, .rollback => txn = 'I',
        .other => {},
    }
    return txn;
}

fn extClose(sess: *Session, out: *std.ArrayList(u8), txn: u8, body: []const u8) !u8 {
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


fn isIdentChar(ch: u8) bool {
    return std.ascii.isAlphanumeric(ch) or ch == '_';
}

fn rewriteSerial(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![]const u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE")) return sql;
    if (std.ascii.findIgnoreCase(sql, "SERIAL") == null) return sql;
    var words = std.mem.tokenizeAny(u8, sql, " \t\r\n(");
    _ = words.next();
    _ = words.next();
    var tw = words.next() orelse return sql;
    if (std.ascii.eqlIgnoreCase(tw, "IF")) {
        _ = words.next();
        _ = words.next();
        tw = words.next() orelse return sql;
    }
    const table = std.mem.trim(u8, tw, "\"");

    var out: std.ArrayList(u8) = .empty;
    var prev_start: usize = 0;
    var prev_end: usize = 0;
    var quote_start: usize = 0;
    var in_quote: u8 = 0;
    var changed = false;
    var i: usize = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (in_quote != 0) {
            try out.append(a, ch);
            i += 1;
            if (ch == in_quote) {
                if (in_quote == '"') {
                    prev_start = quote_start;
                    prev_end = i;
                }
                in_quote = 0;
            }
            continue;
        }
        if (ch == '\'' or ch == '"') {
            in_quote = ch;
            quote_start = i;
            try out.append(a, ch);
            i += 1;
            continue;
        }
        if (isIdentChar(ch)) {
            const start = i;
            while (i < sql.len and isIdentChar(sql[i])) i += 1;
            const word = sql[start..i];
            const serial = std.ascii.eqlIgnoreCase(word, "SERIAL");
            const big = std.ascii.eqlIgnoreCase(word, "BIGSERIAL");
            if ((serial or big) and prev_end > prev_start) {
                const col = std.mem.trim(u8, sql[prev_start..prev_end], "\"");
                const seq = try std.fmt.allocPrint(a, "{s}_{s}_seq", .{ table, col });
                try execOk(conn, try std.fmt.allocPrint(a, "CREATE SEQUENCE IF NOT EXISTS \"{s}\"", .{seq}));
                try out.appendSlice(a, if (big) "BIGINT" else "INTEGER");
                try out.appendSlice(a, " DEFAULT nextval('");
                try out.appendSlice(a, seq);
                try out.appendSlice(a, "')");
                changed = true;
            } else {
                try out.appendSlice(a, word);
                prev_start = start;
                prev_end = i;
            }
            continue;
        }
        try out.append(a, ch);
        i += 1;
    }
    if (!changed) return sql;
    return out.items;
}

const type_names = [_][2][]const u8{
    .{ "jsonb", "JSON" },
    .{ "bytea", "BLOB" },
    .{ "float8", "DOUBLE" },
    .{ "float4", "REAL" },
    .{ "int2", "SMALLINT" },
};

fn rewriteTypes(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    if (!(std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE") or std.ascii.startsWithIgnoreCase(sql, "ALTER TABLE"))) return sql;
    var out: std.ArrayList(u8) = .empty;
    var changed = false;
    var i: usize = 0;
    var in_quote: u8 = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (in_quote != 0) {
            try out.append(a, ch);
            if (ch == in_quote) in_quote = 0;
            i += 1;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            in_quote = ch;
            try out.append(a, ch);
            i += 1;
            continue;
        }
        if (isIdentChar(ch)) {
            const start = i;
            while (i < sql.len and isIdentChar(sql[i])) i += 1;
            const word = sql[start..i];
            var replaced = false;
            for (type_names) |pair| {
                if (std.ascii.eqlIgnoreCase(word, pair[0])) {
                    try out.appendSlice(a, pair[1]);
                    replaced = true;
                    changed = true;
                    break;
                }
            }
            if (!replaced) try out.appendSlice(a, word);
            continue;
        }
        try out.append(a, ch);
        i += 1;
    }
    if (!changed) return sql;
    return out.items;
}

fn nameUnnamedIndex(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const at = std.ascii.findIgnoreCase(sql, " INDEX ON ") orelse return sql;
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE")) return sql;
    const after = sql[at + " INDEX ON ".len ..];
    const open = std.mem.indexOfScalar(u8, after, '(') orelse return sql;
    const close = std.mem.indexOfScalarPos(u8, after, open, ')') orelse return sql;
    const table = std.mem.trim(u8, after[0..open], " \t\r\n\"");
    var cols: std.ArrayList(u8) = .empty;
    for (after[open + 1 .. close]) |ch| {
        if (std.ascii.isAlphanumeric(ch) or ch == '_') {
            try cols.append(a, ch);
        } else if (ch == ',') {
            try cols.append(a, '_');
        }
    }
    const name = try std.fmt.allocPrint(a, "{s}_{s}_idx", .{ table, cols.items });
    return std.fmt.allocPrint(a, "{s} INDEX \"{s}\" ON {s}", .{ sql[0..at], name, after });
}

fn replaceWordOutsideQuotes(a: std.mem.Allocator, sql: []const u8, word: []const u8, repl: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    var quote: u8 = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (quote != 0) {
            try out.append(a, ch);
            if (ch == quote) quote = 0;
            i += 1;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            quote = ch;
            try out.append(a, ch);
            i += 1;
            continue;
        }
        if (i + word.len <= sql.len and std.ascii.eqlIgnoreCase(sql[i .. i + word.len], word) and
            (i == 0 or !isIdentByte(sql[i - 1])) and
            (i + word.len == sql.len or !isIdentByte(sql[i + word.len])))
        {
            try out.appendSlice(a, repl);
            i += word.len;
            continue;
        }
        try out.append(a, ch);
        i += 1;
    }
    return out.items;
}

fn rewriteJsonMerge(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const op = "'{}'::JSON) || ";
    var cur: []const u8 = sql;
    while (std.ascii.findIgnoreCasePos(cur, 0, op)) |at| {
        const start = std.ascii.findIgnoreCasePos(cur, 0, "COALESCE(") orelse break;
        var last = start;
        while (std.ascii.findIgnoreCasePos(cur, last + 1, "COALESCE(")) |n| {
            if (n > at) break;
            last = n;
        }
        const left_end = at + op.len;
        const left = cur[last .. at + "'{}'::JSON)".len];
        var r = left_end;
        while (r < cur.len and (std.ascii.isAlphanumeric(cur[r]) or cur[r] == '_' or cur[r] == '.' or cur[r] == '"')) r += 1;
        if (r == left_end) break;
        const right = cur[left_end..r];
        const merged = try std.fmt.allocPrint(a, "{s}json_merge_patch({s}, {s}){s}", .{ cur[0..last], left, right, cur[r..] });
        cur = merged;
    }
    return cur;
}

fn rewriteStatement(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![]const u8 {
    const serial = try rewriteSerial(a, conn, sql);
    const typed = try rewriteTypes(a, serial);
    const json = try replaceWordOutsideQuotes(a, typed, "jsonb", "JSON");
    const merged = try rewriteJsonMerge(a, json);
    return nameUnnamedIndex(a, merged);
}

fn noopCommand(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, sql: []const u8) !bool {
    _ = a;
    var words = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const verb = words.next() orelse return false;
    if (std.ascii.eqlIgnoreCase(verb, "GRANT") or std.ascii.eqlIgnoreCase(verb, "REVOKE")) {
        try wire.commandComplete(out, gpa, if (std.ascii.eqlIgnoreCase(verb, "GRANT")) "GRANT" else "REVOKE");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "COMMENT")) {
        try wire.commandComplete(out, gpa, "COMMENT");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "DISCARD")) {
        sess.params = Params.init();
        try wire.commandComplete(out, gpa, "DISCARD ALL");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "CREATE") and std.ascii.eqlIgnoreCase(words.next() orelse "", "EXTENSION")) {
        var name = words.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(name, "IF")) {
            _ = words.next();
            _ = words.next();
            name = words.next() orelse return false;
        }
        const ok = std.ascii.eqlIgnoreCase(name, "plpgsql") or std.ascii.eqlIgnoreCase(name, "pg_trgm");
        if (!ok) {
            var buf: [128]u8 = undefined;
            try wire.errorResponse(out, gpa, "0A000", try std.fmt.bufPrint(&buf, "extension \"{s}\" is not available", .{name}));
            return true;
        }
        try wire.commandComplete(out, gpa, "CREATE EXTENSION");
        return true;
    }
    return false;
}


const Snap = struct { table: []const u8, path: []const u8 };
const Frame = struct { name: []const u8, snaps: std.ArrayList(Snap) = .empty, ddl_count: usize };

const DdlEntry = struct { sql: []const u8, drop_first: ?[]const u8 = null };

const Savepoints = struct {
    frames: std.ArrayList(Frame) = .empty,
    touched: std.ArrayList([]const u8) = .empty,
    ddl: std.ArrayList(DdlEntry) = .empty,
    snap_seq: u64 = 0,
    scratch_made: bool = false,
};

fn hasSnap(f: *const Frame, table: []const u8) bool {
    for (f.snaps.items) |sn| {
        if (std.mem.eql(u8, sn.table, table)) return true;
    }
    return false;
}

fn scratchDir(sess: *Session) ![]const u8 {
    const dir = try std.fmt.allocPrint(sess.ext.alloc(), "{s}/.savepoints/{d}", .{ sess.shared.data_dir, sess.txid });
    if (!sess.sp.scratch_made) {
        try std.Io.Dir.cwd().createDirPath(sess.shared.io, dir);
        sess.sp.scratch_made = true;
    }
    return dir;
}

fn snapshotTable(sess: *Session, conn: c.duckdb_connection, table: []const u8) !void {
    const al = sess.ext.alloc();
    for (sess.sp.frames.items) |*f| {
        if (hasSnap(f, table)) continue;
        sess.sp.snap_seq += 1;
        const path = try std.fmt.allocPrint(al, "{s}/{d}.parquet", .{ try scratchDir(sess), sess.sp.snap_seq });
        try execOk(conn, try std.fmt.allocPrint(al, "COPY (SELECT * FROM \"{s}\") TO '{s}' (FORMAT PARQUET)", .{ table, path }));
        try f.snaps.append(al, .{ .table = try al.dupe(u8, table), .path = path });
    }
}

fn writeTarget(sql: []const u8) ?[]const u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n(");
    const verb = w.next() orelse return null;
    var name: ?[]const u8 = null;
    if (std.ascii.eqlIgnoreCase(verb, "INSERT")) {
        if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "INTO")) return null;
        name = w.next();
    } else if (std.ascii.eqlIgnoreCase(verb, "UPDATE")) {
        name = w.next();
    } else if (std.ascii.eqlIgnoreCase(verb, "DELETE")) {
        if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "FROM")) return null;
        name = w.next();
    } else if (std.ascii.eqlIgnoreCase(verb, "TRUNCATE")) {
        name = w.next();
        if (name) |n| if (std.ascii.eqlIgnoreCase(n, "TABLE")) {
            name = w.next();
        };
    }
    const n = name orelse return null;
    const t = std.mem.trim(u8, n, "\"");
    if (!validName(t)) return null;
    return t;
}

fn trackWrite(sess: *Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !void {
    if (txn != 'T') return;
    const table = writeTarget(sql) orelse return;
    for (try targetsOf(sess.ext.alloc(), conn, table)) |t| try trackTable(sess, conn, t);
}

fn findFrame(sess: *Session, name: []const u8) ?usize {
    var i = sess.sp.frames.items.len;
    while (i > 0) {
        i -= 1;
        if (std.ascii.eqlIgnoreCase(sess.sp.frames.items[i].name, name)) return i;
    }
    return null;
}

fn createdTable(sql: []const u8) ?[]const u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n(");
    _ = w.next();
    _ = w.next();
    var n = w.next() orelse return null;
    if (std.ascii.eqlIgnoreCase(n, "IF")) {
        _ = w.next();
        _ = w.next();
        n = w.next() orelse return null;
    }
    return std.mem.trim(u8, n, "\"");
}

fn savepointCommand(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, conn: c.duckdb_connection, sql: []const u8, txn: *u8) !bool {
    _ = a;
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const verb = w.next() orelse return false;
    const al = sess.ext.alloc();
    if (std.ascii.eqlIgnoreCase(verb, "SAVEPOINT")) {
        const name = try al.dupe(u8, w.next() orelse return false);
        if (txn.* != 'T') {
            try wire.errorResponse(out, gpa, "25P01", "SAVEPOINT can only be used in transaction blocks");
            return true;
        }
        var frame = Frame{ .name = name, .ddl_count = sess.sp.ddl.items.len };
        for (sess.sp.touched.items) |table| try snapshotIntoFrame(sess, conn, &frame, table);
        try sess.sp.frames.append(al, frame);
        try wire.commandComplete(out, gpa, "SAVEPOINT");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "RELEASE")) {
        var name = w.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(name, "SAVEPOINT")) name = w.next() orelse return false;
        if (txn.* != 'T') {
            try wire.errorResponse(out, gpa, "25P01", "RELEASE SAVEPOINT can only be used in transaction blocks");
            return true;
        }
        const i = findFrame(sess, name) orelse {
            try wire.errorResponse(out, gpa, "3B001", "savepoint does not exist");
            return true;
        };
        if (i > 0) {
            for (sess.sp.frames.items[i].snaps.items) |sn| {
                if (!hasSnap(&sess.sp.frames.items[i - 1], sn.table)) try sess.sp.frames.items[i - 1].snaps.append(al, sn);
            }
        }
        sess.sp.frames.shrinkRetainingCapacity(i);
        try wire.commandComplete(out, gpa, "RELEASE");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "ROLLBACK")) {
        var next = w.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(next, "WORK")) next = w.next() orelse return false;
        if (!std.ascii.eqlIgnoreCase(next, "TO")) return false;
        var name = w.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(name, "SAVEPOINT")) name = w.next() orelse return false;
        if (txn.* == 'I') {
            try wire.errorResponse(out, gpa, "25P01", "ROLLBACK TO SAVEPOINT can only be used in transaction blocks");
            return true;
        }
        const i = findFrame(sess, name) orelse {
            try wire.errorResponse(out, gpa, "3B001", "savepoint does not exist");
            return true;
        };
        if (try rollbackToFrame(sess, conn, i)) |msg| {
            try wire.errorResponse(out, gpa, "58000", msg);
            txn.* = 'E';
            return true;
        }
        txn.* = 'T';
        try wire.commandComplete(out, gpa, "ROLLBACK");
        return true;
    }
    return false;
}

fn snapshotIntoFrame(sess: *Session, conn: c.duckdb_connection, frame: *Frame, table: []const u8) !void {
    const al = sess.ext.alloc();
    sess.sp.snap_seq += 1;
    const path = try std.fmt.allocPrint(al, "{s}/{d}.parquet", .{ try scratchDir(sess), sess.sp.snap_seq });
    try execOk(conn, try std.fmt.allocPrint(al, "COPY (SELECT * FROM \"{s}\") TO '{s}' (FORMAT PARQUET)", .{ table, path }));
    try frame.snaps.append(al, .{ .table = try al.dupe(u8, table), .path = path });
}

fn rollbackToFrame(sess: *Session, conn: c.duckdb_connection, i: usize) !?[]const u8 {
    const al = sess.ext.alloc();
    const frame = &sess.sp.frames.items[i];
    if (try execMessage(al, conn, "ROLLBACK")) |msg| return msg;
    if (try execMessage(al, conn, "BEGIN TRANSACTION")) |msg| return msg;
    for (sess.sp.ddl.items[0..frame.ddl_count]) |d| {
        if (d.drop_first) |name| if (try execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE IF EXISTS \"{s}\"", .{name}))) |msg| return msg;
        if (try execMessage(al, conn, d.sql)) |msg| return msg;
    }
    for (frame.snaps.items) |sn| {
        if (try execMessage(al, conn, try std.fmt.allocPrint(al, "DELETE FROM \"{s}\"", .{sn.table}))) |msg| return msg;
        if (try execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" SELECT * FROM read_parquet('{s}')", .{ sn.table, sn.path }))) |msg| return msg;
    }
    sess.sp.ddl.shrinkRetainingCapacity(frame.ddl_count);
    sess.sp.frames.shrinkRetainingCapacity(i + 1);
    return null;
}

fn sqlStateOf(msg: []const u8) []const u8 {
    if (std.mem.indexOf(u8, msg, "violates foreign key constraint") != null) return "23503";
    if (std.ascii.findIgnoreCase(msg, "duplicate key") != null or std.ascii.findIgnoreCase(msg, "constraint violation") != null) return "23505";
    if (std.mem.indexOf(u8, msg, "Conflict on") != null) return "40001";
    if (std.mem.indexOf(u8, msg, "Table with name") != null and std.mem.indexOf(u8, msg, "does not exist") != null) return "42P01";
    return "42000";
}

fn messageOf(code: []const u8, msg: []const u8) []const u8 {
    if (std.mem.eql(u8, code, "40001")) return "could not serialize access due to concurrent update";
    return msg;
}

fn execMessage(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) !?[]const u8 {
    const z = try a.allocSentinel(u8, sql.len, 0);
    @memcpy(z[0..sql.len], sql);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(conn, z.ptr, &res) != c.DuckDBSuccess) {
        return try a.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
    }
    return null;
}

fn firstCell(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) !?[]const u8 {
    var res = (try queryRows(a, conn, sql)) orelse return null;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_row_count(&res) == 0) return null;
    const v = c.duckdb_value_varchar(&res, 0, 0);
    defer c.duckdb_free(v);
    return try a.dupe(u8, std.mem.span(v));
}

fn alterAddConstraint(out: *std.ArrayList(u8), sess: *Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ALTER")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "TABLE")) return null;
    const table = std.mem.trim(u8, w.next() orelse return null, "\"");
    if (!validName(table)) return null;
    var rest: []const u8 = undefined;
    if (std.ascii.findIgnoreCase(sql, "ADD CONSTRAINT ")) |at| {
        var named = std.mem.trimStart(u8, sql[at + "ADD CONSTRAINT ".len ..], " \t\r\n");
        const name_end = std.mem.indexOfAny(u8, named, " \t\r\n") orelse return null;
        rest = std.mem.trim(u8, named[name_end..], " \t\r\n;");
    } else {
        const at = std.ascii.findIgnoreCase(sql, " ADD ") orelse return null;
        rest = std.mem.trim(u8, sql[at + " ADD ".len ..], " \t\r\n;");
    }
    const kinds = [_][]const u8{ "UNIQUE", "CHECK", "PRIMARY KEY", "FOREIGN KEY" };
    var supported = false;
    for (kinds) |k| {
        if (std.ascii.startsWithIgnoreCase(rest, k)) supported = true;
    }
    if (!supported) return null;

    const al = sess.ext.alloc();
    const create = (try firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_tables() WHERE table_name = '{s}'", .{table}))) orelse {
        try wire.errorResponse(out, gpa, "42P01", try std.fmt.allocPrint(al, "relation \"{s}\" does not exist", .{table}));
        return failed(txn);
    };
    const head = std.mem.indexOfScalar(u8, create, '(') orelse return null;
    const close = std.mem.lastIndexOfScalar(u8, create, ')') orelse return null;
    const fks = try parseForeignKeys(al, try std.fmt.allocPrint(al, "CREATE TABLE x ({s})", .{rest}));
    const is_fk = std.ascii.startsWithIgnoreCase(rest, "FOREIGN KEY");
    const body = if (is_fk) create[head..] else try std.fmt.allocPrint(al, "{s}, {s}{s}", .{ create[head..close], try stripActions(al, rest), create[close..] });
    const new_t = try std.fmt.allocPrint(al, "CREATE TABLE \"{s}\"{s}", .{ table, body });
    const index_list = try queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}'", .{table}));

    if (txn == 'T') {
        var known = false;
        for (sess.sp.touched.items) |t| {
            if (std.mem.eql(u8, t, table)) known = true;
        }
        if (!known) try sess.sp.touched.append(al, try al.dupe(u8, table));
        try snapshotTable(sess, conn, table);
    }
    if (txn == 'I') {
        if (try execMessage(al, conn, "BEGIN TRANSACTION")) |msg| {
            try wire.errorResponse(out, gpa, sqlStateOf(msg), msg);
            return 'I';
        }
    }
    const deps = try queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT DISTINCT table_name FROM duckdb_constraints() WHERE constraint_type = 'FOREIGN KEY' AND referenced_table = '{s}' AND table_name <> '{s}'", .{ table, table }));
    var dep_sql: std.ArrayList([]const u8) = .empty;
    var dep_indexes: std.ArrayList([]const u8) = .empty;
    for (deps) |dep| {
        try dep_sql.append(al, (try firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_tables() WHERE table_name = '{s}'", .{dep}))) orelse return null);
        for (try queryStrings(al, conn, try std.fmt.allocPrint(al, "SELECT sql FROM duckdb_indexes() WHERE table_name = '{s}'", .{dep}))) |ix| try dep_indexes.append(al, ix);
    }
    var failure: ?[]const u8 = null;
    for (deps) |dep| {
        if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "CREATE TABLE \"{s}__data\" AS SELECT * FROM \"{s}\"", .{ dep, dep }));
    }
    if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "CREATE TABLE \"{s}__data\" AS SELECT * FROM \"{s}\"", .{ table, table }));
    for (deps) |dep| {
        if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}\"", .{dep}));
    }
    if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}\"", .{table}));
    if (failure == null) failure = try execMessage(al, conn, new_t);
    for (dep_sql.items) |sql_dep| {
        if (failure == null) failure = try execMessage(al, conn, sql_dep);
    }
    if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" SELECT * FROM \"{s}__data\"", .{ table, table }));
    for (deps) |dep| {
        if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" SELECT * FROM \"{s}__data\"", .{ dep, dep }));
    }
    if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}__data\"", .{table}));
    for (deps) |dep| {
        if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE \"{s}__data\"", .{dep}));
    }
    for (index_list) |ix| {
        if (failure == null) failure = try execMessage(al, conn, ix);
    }
    for (dep_indexes.items) |ix| {
        if (failure == null) failure = try execMessage(al, conn, ix);
    }
    if (failure == null and fks.len > 0) failure = try fkValidate(al, conn, table, fks);
    if (txn == 'I') {
        if (failure != null) {
            _ = try execMessage(al, conn, "ROLLBACK");
        } else {
            _ = try execMessage(al, conn, "COMMIT");
        }
    }
    if (failure) |msg| {
        try wire.errorResponse(out, gpa, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
        return failed(txn);
    }
    if (fks.len > 0) {
        if (try registerForeignKeys(al, conn, table, fks)) |msg| {
            try wire.errorResponse(out, gpa, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
            return failed(txn);
        }
    }
    if (txn == 'T') {
        try sess.sp.ddl.append(al, .{ .sql = new_t, .drop_first = try al.dupe(u8, table) });
        for (deps, dep_sql.items) |dep, sql_dep| try sess.sp.ddl.append(al, .{ .sql = sql_dep, .drop_first = try al.dupe(u8, dep) });
    }
    try wire.commandComplete(out, gpa, "ALTER TABLE");
    return txn;
}

fn queryStrings(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![][]const u8 {
    var res = (try queryRows(a, conn, sql)) orelse return try a.alloc([]const u8, 0);
    defer c.duckdb_destroy_result(&res);
    const n: usize = @intCast(c.duckdb_row_count(&res));
    const out = try a.alloc([]const u8, n);
    for (0..n) |row| {
        const v = c.duckdb_value_varchar(&res, 0, @intCast(row));
        defer c.duckdb_free(v);
        out[row] = try a.dupe(u8, std.mem.span(v));
    }
    return out;
}


fn isParent(a: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) bool {
    const registry_cell = firstCell(a, conn, "SELECT count(*)::varchar FROM duckdb_tables() WHERE table_name = '_pg_inherits'") catch return false;
    const registry = registry_cell orelse return false;
    if (std.mem.eql(u8, registry, "0")) return false;
    const n = firstCell(a, conn, std.fmt.allocPrint(a, "SELECT count(*)::varchar FROM _pg_inherits WHERE parent = '{s}'", .{name}) catch return false) catch return false;
    const v = n orelse return false;
    return !std.mem.eql(u8, v, "0");
}

fn childrenOf(a: std.mem.Allocator, conn: c.duckdb_connection, parent: []const u8) ![][]const u8 {
    return queryStrings(a, conn, try std.fmt.allocPrint(a, "SELECT child FROM _pg_inherits WHERE parent = '{s}' ORDER BY child", .{parent}));
}

fn columnNames(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) ![][]const u8 {
    return queryStrings(a, conn, try std.fmt.allocPrint(a, "SELECT column_name FROM duckdb_columns() WHERE table_name = '{s}' ORDER BY column_index", .{table}));
}

fn columnDefs(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) ![]const u8 {
    var res = (try queryRows(a, conn, try std.fmt.allocPrint(a, "SELECT column_name, data_type, column_default, is_nullable FROM duckdb_columns() WHERE table_name = '{s}' ORDER BY column_index", .{table}))) orelse return error.Catalog;
    defer c.duckdb_destroy_result(&res);
    var out: std.ArrayList(u8) = .empty;
    const n: usize = @intCast(c.duckdb_row_count(&res));
    for (0..n) |row| {
        if (row > 0) try out.appendSlice(a, ", ");
        const name = c.duckdb_value_varchar(&res, 0, @intCast(row));
        defer c.duckdb_free(name);
        const ty = c.duckdb_value_varchar(&res, 1, @intCast(row));
        defer c.duckdb_free(ty);
        try out.print(a, "\"{s}\" {s}", .{ std.mem.span(name), std.mem.span(ty) });
        if (!c.duckdb_value_is_null(&res, 2, @intCast(row))) {
            const def = c.duckdb_value_varchar(&res, 2, @intCast(row));
            defer c.duckdb_free(def);
            try out.print(a, " DEFAULT {s}", .{std.mem.span(def)});
        }
        const nullable = c.duckdb_value_varchar(&res, 3, @intCast(row));
        defer c.duckdb_free(nullable);
        if (std.mem.eql(u8, std.mem.span(nullable), "false")) try out.appendSlice(a, " NOT NULL");
    }
    return out.items;
}

fn baseOf(a: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) ![]const u8 {
    if (isParent(a, conn, name)) return std.fmt.allocPrint(a, "{s}__base", .{name});
    return name;
}

fn rebuildParentView(a: std.mem.Allocator, conn: c.duckdb_connection, parent: []const u8) !?[]const u8 {
    const base = try std.fmt.allocPrint(a, "{s}__base", .{parent});
    const cols = try columnNames(a, conn, base);
    var list: std.ArrayList(u8) = .empty;
    for (cols, 0..) |col, i| {
        if (i > 0) try list.appendSlice(a, ", ");
        try list.print(a, "\"{s}\"", .{col});
    }
    var sql: std.ArrayList(u8) = .empty;
    try sql.print(a, "CREATE OR REPLACE VIEW \"{s}\" AS SELECT {s} FROM \"{s}\"", .{ parent, list.items, base });
    for (try childrenOf(a, conn, parent)) |child| {
        try sql.print(a, " UNION ALL SELECT {s} FROM \"{s}\"", .{ list.items, child });
    }
    return execMessage(a, conn, sql.items);
}

fn targetsOf(a: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) ![][]const u8 {
    if (!isParent(a, conn, name)) {
        const one = try a.alloc([]const u8, 1);
        one[0] = name;
        return one;
    }
    const kids = try childrenOf(a, conn, name);
    const all = try a.alloc([]const u8, kids.len + 1);
    all[0] = try std.fmt.allocPrint(a, "{s}__base", .{name});
    @memcpy(all[1..], kids);
    return all;
}

fn replaceTable(a: std.mem.Allocator, sql: []const u8, start: usize, new_name: []const u8) ![]const u8 {
    var end = start;
    while (end < sql.len and sql[end] != ' ' and sql[end] != '\t' and sql[end] != '\n' and sql[end] != '\r') end += 1;
    return std.fmt.allocPrint(a, "{s}\"{s}\"{s}", .{ sql[0..start], new_name, sql[end..] });
}

fn tableTokenStart(sql: []const u8, prefix_words: []const []const u8) ?usize {
    var i: usize = 0;
    for (prefix_words) |w| {
        while (i < sql.len and (sql[i] == ' ' or sql[i] == '\t' or sql[i] == '\n' or sql[i] == '\r')) i += 1;
        if (i + w.len > sql.len or !std.ascii.eqlIgnoreCase(sql[i .. i + w.len], w)) return null;
        i += w.len;
    }
    while (i < sql.len and (sql[i] == ' ' or sql[i] == '\t' or sql[i] == '\n' or sql[i] == '\r')) i += 1;
    return if (i < sql.len) i else null;
}

fn redirectInsert(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) ![]const u8 {
    if (!std.ascii.startsWithIgnoreCase(std.mem.trimStart(u8, sql, " \t\r\n"), "INSERT")) return sql;
    const start = tableTokenStart(sql, &.{ "INSERT", "INTO" }) orelse return sql;
    var end = start;
    while (end < sql.len and sql[end] != ' ' and sql[end] != '\t' and sql[end] != '(' and sql[end] != '\n') end += 1;
    const name = std.mem.trim(u8, sql[start..end], "\"");
    if (!isParent(a, conn, name)) return sql;
    return replaceTable(a, sql, start, try std.fmt.allocPrint(a, "{s}__base", .{name}));
}

fn inheritedWrite(out: *std.ArrayList(u8), sess: *Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    const al = sess.ext.alloc();
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const verb = w.next() orelse return null;
    if (std.ascii.eqlIgnoreCase(verb, "INSERT")) return null;
    const is_update = std.ascii.eqlIgnoreCase(verb, "UPDATE");
    const is_delete = std.ascii.eqlIgnoreCase(verb, "DELETE");
    if (!is_update and !is_delete) return null;
    const start = (if (is_update) tableTokenStart(sql, &.{"UPDATE"}) else tableTokenStart(sql, &.{ "DELETE", "FROM" })) orelse return null;
    var end = start;
    while (end < sql.len and sql[end] != ' ' and sql[end] != '\t' and sql[end] != '\n' and sql[end] != '\r') end += 1;
    const name = std.mem.trim(u8, sql[start..end], "\"");
    if (!isParent(al, conn, name)) return null;

    const targets = try targetsOf(al, conn, name);
    const wrap = txn == 'I' and !is_delete;
    if (wrap) {
        if (try execMessage(al, conn, "BEGIN TRANSACTION")) |msg| {
            try wire.errorResponse(out, gpa, sqlStateOf(msg), msg);
            return 'I';
        }
    }
    var total: u64 = 0;
    var failure: ?[]const u8 = null;
    for (targets) |target| {
        if (failure != null) break;
        if (txn == 'T') {
            try trackTable(sess, conn, target);
        }
        if (is_delete) {
            if (try fkDelete(sess, conn, target, whereOf(sql), txn, 0)) |msg| {
                failure = msg;
                break;
            }
        }
        const one = try replaceTable(al, sql, start, target);
        const z = try al.allocSentinel(u8, one.len, 0);
        @memcpy(z[0..one.len], one);
        var res: c.duckdb_result = undefined;
        if (c.duckdb_query(conn, z.ptr, &res) != c.DuckDBSuccess) {
            failure = try al.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
        } else {
            total += @intCast(c.duckdb_rows_changed(&res));
        }
        c.duckdb_destroy_result(&res);
    }
    if (wrap) {
        _ = try execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    }
    if (failure) |msg| {
        try wire.errorResponse(out, gpa, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
        return failed(txn);
    }
    var buf: [64]u8 = undefined;
    try wire.commandComplete(out, gpa, try std.fmt.bufPrint(&buf, "{s} {d}", .{ if (is_update) "UPDATE" else "DELETE", total }));
    return txn;
}

fn constraintAfterAdd(sql: []const u8) bool {
    if (std.ascii.findIgnoreCase(sql, " ADD CONSTRAINT ") != null) return true;
    const at = std.ascii.findIgnoreCase(sql, " ADD ") orelse return false;
    const rest = std.mem.trimStart(u8, sql[at + " ADD ".len ..], " \t\r\n");
    const kinds = [_][]const u8{ "UNIQUE", "CHECK", "PRIMARY KEY", "FOREIGN KEY" };
    for (kinds) |k| {
        if (std.ascii.startsWithIgnoreCase(rest, k)) return true;
    }
    return false;
}

fn alterInheritedParent(out: *std.ArrayList(u8), sess: *Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ALTER")) return null;
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "TABLE")) return null;
    const name = std.mem.trim(u8, w.next() orelse return null, "\"");
    const al = sess.ext.alloc();
    if (!isParent(al, conn, name)) return null;
    if (constraintAfterAdd(sql)) {
        const start = tableTokenStart(sql, &.{ "ALTER", "TABLE" }) orelse return null;
        const rewritten = try replaceTable(al, sql, start, try std.fmt.allocPrint(al, "{s}__base", .{name}));
        return alterAddConstraint(out, sess, conn, rewritten, txn);
    }
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "ADD")) {
        try wire.errorResponse(out, gpa, "0A000", "this ALTER TABLE is not supported on an inheritance parent");
        return failed(txn);
    }
    var def = std.mem.trim(u8, w.rest(), " \t\r\n;");
    if (std.ascii.startsWithIgnoreCase(def, "COLUMN ")) def = std.mem.trimStart(u8, def["COLUMN ".len..], " \t\r\n");
    if (txn == 'I') {
        _ = try execMessage(al, conn, "BEGIN TRANSACTION");
    }
    var failure: ?[]const u8 = null;
    for (try targetsOf(al, conn, name)) |target| {
        if (failure == null) failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "ALTER TABLE \"{s}\" ADD COLUMN {s}", .{ target, def }));
    }
    if (failure == null) failure = try rebuildParentView(al, conn, name);
    if (txn == 'I') {
        _ = try execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    }
    if (failure) |msg| {
        try wire.errorResponse(out, gpa, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
        return failed(txn);
    }
    try wire.commandComplete(out, gpa, "ALTER TABLE");
    return txn;
}

fn trackTable(sess: *Session, conn: c.duckdb_connection, table: []const u8) !void {
    const al = sess.ext.alloc();
    var known = false;
    for (sess.sp.touched.items) |t| {
        if (std.mem.eql(u8, t, table)) known = true;
    }
    if (!known) try sess.sp.touched.append(al, try al.dupe(u8, table));
    try snapshotTable(sess, conn, table);
}

fn createInherits(out: *std.ArrayList(u8), sess: *Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE")) return null;
    const at = std.ascii.findIgnoreCase(sql, " INHERITS (") orelse return null;
    const al = sess.ext.alloc();
    const child = createdTable(sql) orelse return null;
    const close_paren = std.mem.indexOfScalarPos(u8, sql, at + " INHERITS (".len, ')') orelse return null;
    const parent = std.mem.trim(u8, sql[at + " INHERITS (".len .. close_paren], " \t\r\n\"");
    if (!validName(child) or !validName(parent)) return null;
    const head = std.mem.indexOfScalar(u8, sql, '(') orelse return null;
    const close = std.mem.lastIndexOfScalar(u8, sql[0..at], ')') orelse return null;
    const own = std.mem.trim(u8, sql[head + 1 .. close], " \t\r\n");

    if (txn == 'I') {
        _ = try execMessage(al, conn, "BEGIN TRANSACTION");
    }
    var failure: ?[]const u8 = try execMessage(al, conn, "CREATE TABLE IF NOT EXISTS _pg_inherits(child VARCHAR, parent VARCHAR)");
    if (failure == null and !isParent(al, conn, parent)) {
        failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "ALTER TABLE \"{s}\" RENAME TO \"{s}__base\"", .{ parent, parent }));
    }
    const base = try std.fmt.allocPrint(al, "{s}__base", .{parent});
    if (failure == null) {
        const defs = columnDefs(al, conn, base) catch null;
        if (defs) |d| {
            const body = if (own.len > 0) try std.fmt.allocPrint(al, "{s}, {s}", .{ d, own }) else d;
            const create = try std.fmt.allocPrint(al, "CREATE TABLE \"{s}\" ({s})", .{ child, body });
            failure = try execMessage(al, conn, create);
            if (failure == null) {
                failure = try execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO _pg_inherits VALUES ('{s}', '{s}')", .{ child, parent }));
            }
            if (failure == null) failure = try rebuildParentView(al, conn, parent);
            if (failure == null and txn == 'T') try sess.sp.ddl.append(al, .{ .sql = create });
        } else {
            failure = try al.dupe(u8, "cannot read the columns of the parent table");
        }
    }
    if (txn == 'I') {
        _ = try execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    }
    if (failure) |msg| {
        try wire.errorResponse(out, gpa, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
        return failed(txn);
    }
    try wire.commandComplete(out, gpa, "CREATE TABLE");
    return txn;
}


const FkDef = struct { child_col: []const u8, parent: []const u8, parent_col: []const u8, action: []const u8 };

fn tableExistsNow(a: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) bool {
    const cell = firstCell(a, conn, std.fmt.allocPrint(a, "SELECT count(*)::varchar FROM duckdb_tables() WHERE table_name = '{s}'", .{name}) catch return false) catch return false;
    const v = cell orelse return false;
    return !std.mem.eql(u8, v, "0");
}

fn between(sql: []const u8, from: usize, open_ch: u8, close_ch: u8) ?[]const u8 {
    const o = std.mem.indexOfScalarPos(u8, sql, from, open_ch) orelse return null;
    const c_ = std.mem.indexOfScalarPos(u8, sql, o + 1, close_ch) orelse return null;
    return std.mem.trim(u8, sql[o + 1 .. c_], " \t\r\n\"");
}

fn actionAt(sql: []const u8, from: usize) ?struct { text: []const u8, end: usize } {
    var i = from;
    while (i < sql.len and sql[i] == ' ') i += 1;
    const words = [_][]const u8{ "CASCADE", "SET NULL", "SET DEFAULT", "RESTRICT", "NO ACTION" };
    for (words) |w| {
        if (i + w.len <= sql.len and std.ascii.eqlIgnoreCase(sql[i .. i + w.len], w)) {
            return .{ .text = w, .end = i + w.len };
        }
    }
    return null;
}

fn parseForeignKeys(a: std.mem.Allocator, sql: []const u8) ![]FkDef {
    var out: std.ArrayList(FkDef) = .empty;
    const head = std.mem.indexOfScalar(u8, sql, '(') orelse 0;
    var pos: usize = 0;
    while (std.ascii.findIgnoreCasePos(sql, pos, "REFERENCES")) |ref| {
        const r = refClause(sql, ref) orelse {
            pos = ref + "REFERENCES".len;
            continue;
        };
        pos = r.end;
        const item_start = blk: {
            const last_comma = std.mem.lastIndexOfScalar(u8, sql[0..ref], ',');
            const from = if (last_comma) |lc| lc + 1 else head + 1;
            break :blk @max(from, head + 1);
        };
        const item = sql[item_start..ref];
        const child_col = if (std.ascii.findIgnoreCase(item, "FOREIGN KEY")) |fk_at|
            between(sql, item_start + fk_at + "FOREIGN KEY".len, '(', ')') orelse continue
        else blk: {
            const t = std.mem.trim(u8, item, " \t\r\n");
            const end = std.mem.indexOfAny(u8, t, " \t\r\n") orelse t.len;
            break :blk std.mem.trim(u8, t[0..end], "\"");
        };
        try out.append(a, .{ .child_col = child_col, .parent = r.parent, .parent_col = r.parent_col, .action = r.action });
    }
    return out.items;
}

fn stripActions(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < sql.len) {
        const od = std.ascii.findIgnoreCasePos(sql, i, "ON DELETE ");
        const ou = std.ascii.findIgnoreCasePos(sql, i, "ON UPDATE ");
        const next = if (od) |d| (if (ou) |u| @min(d, u) else d) else ou orelse {
            try out.appendSlice(a, sql[i..]);
            break;
        };
        const kw_len: usize = if (od != null and od.? == next) "ON DELETE ".len else "ON UPDATE ".len;
        const act = actionAt(sql, next + kw_len) orelse {
            try out.appendSlice(a, sql[i .. next + kw_len]);
            i = next + kw_len;
            continue;
        };
        try out.appendSlice(a, sql[i..next]);
        i = act.end;
    }
    return out.items;
}

fn registerForeignKeys(a: std.mem.Allocator, conn: c.duckdb_connection, child: []const u8, fks: []const FkDef) !?[]const u8 {
    if (fks.len == 0) return null;
    if (execMessage(a, conn, "CREATE TABLE IF NOT EXISTS _pg_fk(child VARCHAR, child_col VARCHAR, parent VARCHAR, parent_col VARCHAR, action VARCHAR)") catch null) |msg| return msg;
    for (fks) |fk0| {
        var fk = fk0;
        fk.parent_col = (try resolvedParentCol(a, conn, fk.parent, fk.parent_col)) orelse return try std.fmt.allocPrint(a, "there is no unique constraint matching given keys for referenced table \"{s}\"", .{fk.parent});
        if (try execMessage(a, conn, try std.fmt.allocPrint(a, "INSERT INTO _pg_fk VALUES ('{s}', '{s}', '{s}', '{s}', '{s}')", .{ child, fk.child_col, fk.parent, fk.parent_col, fk.action }))) |msg| return msg;
    }
    return null;
}

fn fkDelete(sess: *Session, conn: c.duckdb_connection, table: []const u8, where: []const u8, txn: u8, depth: usize) !?[]const u8 {
    const al = sess.ext.alloc();
    if (depth > 32) return "a foreign key cascade is nested too deep";
    if (!tableExistsNow(al, conn, "_pg_fk")) return null;
    var res = (try queryRows(al, conn, try std.fmt.allocPrint(al, "SELECT child, child_col, parent_col, action FROM _pg_fk WHERE parent = '{s}'", .{table}))) orelse return null;
    defer c.duckdb_destroy_result(&res);
    const n: usize = @intCast(c.duckdb_row_count(&res));
    for (0..n) |row| {
        var cells: [4][]const u8 = undefined;
        for (0..4) |col| {
            const v = c.duckdb_value_varchar(&res, @intCast(col), @intCast(row));
            defer c.duckdb_free(v);
            cells[col] = try al.dupe(u8, std.mem.span(v));
        }
        const child = cells[0];
        const child_col = cells[1];
        const parent_col = cells[2];
        const action = cells[3];
        const cond = try std.fmt.allocPrint(al, "\"{s}\" IN (SELECT \"{s}\" FROM \"{s}\" WHERE {s})", .{ child_col, parent_col, table, where });
        if (std.mem.eql(u8, action, "RESTRICT") or std.mem.eql(u8, action, "NO ACTION")) {
            const left = (try firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT count(*)::varchar FROM \"{s}\" WHERE {s}", .{ child, cond }))) orelse "0";
            if (!std.mem.eql(u8, left, "0")) return try std.fmt.allocPrint(al, "update or delete on table \"{s}\" violates foreign key constraint on table \"{s}\"", .{ table, child });
        } else if (std.mem.eql(u8, action, "SET DEFAULT")) {
            if (txn == 'T') try trackTable(sess, conn, child);
            if (try execMessage(al, conn, try std.fmt.allocPrint(al, "UPDATE \"{s}\" SET \"{s}\" = DEFAULT WHERE {s}", .{ child, child_col, cond }))) |msg| return msg;
        } else if (std.mem.eql(u8, action, "CASCADE")) {
            if (try fkDelete(sess, conn, child, cond, txn, depth + 1)) |msg| return msg;
            if (txn == 'T') try trackTable(sess, conn, child);
            if (try execMessage(al, conn, try std.fmt.allocPrint(al, "DELETE FROM \"{s}\" WHERE {s}", .{ child, cond }))) |msg| return msg;
        } else if (std.mem.eql(u8, action, "SET NULL")) {
            if (txn == 'T') try trackTable(sess, conn, child);
            if (try execMessage(al, conn, try std.fmt.allocPrint(al, "UPDATE \"{s}\" SET \"{s}\" = NULL WHERE {s}", .{ child, child_col, cond }))) |msg| return msg;
        }
    }
    return null;
}

fn deleteEffects(sess: *Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?[]const u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "DELETE")) return null;
    const table = writeTarget(sql) orelse return null;
    return fkDelete(sess, conn, table, whereOf(sql), txn, 0);
}

fn createWithForeignKeys(out: *std.ArrayList(u8), sess: *Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !?u8 {
    if (!std.ascii.startsWithIgnoreCase(sql, "CREATE TABLE")) return null;
    if (std.ascii.findIgnoreCase(sql, "REFERENCES") == null) return null;
    if (std.ascii.findIgnoreCase(sql, " INHERITS (") != null) return null;
    const al = sess.ext.alloc();
    const child = createdTable(sql) orelse return null;
    const fks = try parseForeignKeys(al, sql);
    const stripped = try stripForeignKeys(al, sql);
    if (txn == 'I') _ = try execMessage(al, conn, "BEGIN TRANSACTION");
    var failure = try execMessage(al, conn, stripped);
    if (failure == null) failure = try registerForeignKeys(al, conn, child, fks);
    if (txn == 'I') _ = try execMessage(al, conn, if (failure == null) "COMMIT" else "ROLLBACK");
    if (failure) |msg| {
        try wire.errorResponse(out, gpa, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
        return failed(txn);
    }
    if (txn == 'T') try sess.sp.ddl.append(al, .{ .sql = stripped });
    try wire.commandComplete(out, gpa, "CREATE TABLE");
    return txn;
}

fn endSavepoints(sess: *Session) void {
    sess.sp.frames.clearRetainingCapacity();
    sess.sp.touched.clearRetainingCapacity();
    sess.sp.ddl.clearRetainingCapacity();
    if (sess.sp.scratch_made) {
        const dir = std.fmt.allocPrint(gpa, "{s}/.savepoints/{d}", .{ sess.shared.data_dir, sess.txid }) catch return;
        defer gpa.free(dir);
        std.Io.Dir.cwd().deleteTree(sess.shared.io, dir) catch {};
        sess.sp.scratch_made = false;
    }
}


const FkRow = struct { child: []const u8, child_col: []const u8, parent: []const u8, parent_col: []const u8, action: []const u8 };

fn fkRowsWhere(a: std.mem.Allocator, conn: c.duckdb_connection, column: []const u8, value: []const u8) ![]FkRow {
    if (!tableExistsNow(a, conn, "_pg_fk")) return &.{};
    var res = (try queryRows(a, conn, try std.fmt.allocPrint(a, "SELECT child, child_col, parent, parent_col, action FROM _pg_fk WHERE {s} = '{s}'", .{ column, value }))) orelse return &.{};
    defer c.duckdb_destroy_result(&res);
    const n: usize = @intCast(c.duckdb_row_count(&res));
    const out = try a.alloc(FkRow, n);
    for (0..n) |row| {
        var cells: [5][]const u8 = undefined;
        for (0..5) |col| {
            const v = c.duckdb_value_varchar(&res, @intCast(col), @intCast(row));
            defer c.duckdb_free(v);
            cells[col] = try a.dupe(u8, std.mem.span(v));
        }
        out[row] = .{ .child = cells[0], .child_col = cells[1], .parent = cells[2], .parent_col = cells[3], .action = cells[4] };
    }
    return out;
}

const RefClause = struct { parent: []const u8, parent_col: []const u8, action: []const u8, end: usize };

fn refClause(sql: []const u8, ref: usize) ?RefClause {
    var pos = ref + "REFERENCES".len;
    while (pos < sql.len and sql[pos] == ' ') pos += 1;
    const name_start = pos;
    while (pos < sql.len and std.mem.indexOfScalar(u8, " \t\r\n(,)", sql[pos]) == null) pos += 1;
    const parent = std.mem.trim(u8, sql[name_start..pos], "\"");
    if (parent.len == 0) return null;
    while (pos < sql.len and (sql[pos] == ' ' or sql[pos] == '\n' or sql[pos] == '\t')) pos += 1;
    var parent_col: []const u8 = "";
    if (pos < sql.len and sql[pos] == '(') {
        const close = std.mem.indexOfScalarPos(u8, sql, pos, ')') orelse return null;
        parent_col = std.mem.trim(u8, sql[pos + 1 .. close], " \t\r\n\"");
        pos = close + 1;
    }
    var action: []const u8 = "NO ACTION";
    var end = pos;
    while (true) {
        var i = end;
        while (i < sql.len and (sql[i] == ' ' or sql[i] == '\n' or sql[i] == '\t')) i += 1;
        if (std.ascii.startsWithIgnoreCase(sql[i..], "ON DELETE ")) {
            const act = actionAt(sql, i + "ON DELETE ".len) orelse break;
            action = act.text;
            end = act.end;
        } else if (std.ascii.startsWithIgnoreCase(sql[i..], "ON UPDATE ")) {
            const act = actionAt(sql, i + "ON UPDATE ".len) orelse break;
            end = act.end;
        } else break;
    }
    return .{ .parent = parent, .parent_col = parent_col, .action = action, .end = end };
}

fn fkClauseEnd(sql: []const u8, from: usize) ?usize {
    const ref = std.ascii.findIgnoreCasePos(sql, from, "REFERENCES") orelse return null;
    return (refClause(sql, ref) orelse return null).end;
}

fn stripForeignKeys(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var cur: []const u8 = sql;
    while (std.ascii.findIgnoreCase(cur, "FOREIGN KEY")) |f| {
        const end0 = fkClauseEnd(cur, f) orelse break;
        var start = f;
        var b = f;
        while (b > 0 and (cur[b - 1] == ' ' or cur[b - 1] == '\n' or cur[b - 1] == '\t' or cur[b - 1] == '\r')) b -= 1;
        var end = end0;
        if (b > 0 and cur[b - 1] == ',') {
            start = b - 1;
        } else {
            var e = end0;
            while (e < cur.len and (cur[e] == ' ' or cur[e] == '\n' or cur[e] == '\t' or cur[e] == '\r')) e += 1;
            if (e < cur.len and cur[e] == ',') end = e + 1;
        }
        cur = try std.fmt.allocPrint(a, "{s}{s}", .{ cur[0..start], cur[end..] });
    }
    while (std.ascii.findIgnoreCase(cur, "REFERENCES")) |ref| {
        const end = fkClauseEnd(cur, ref) orelse break;
        var start = ref;
        while (start > 0 and cur[start - 1] == ' ') start -= 1;
        cur = try std.fmt.allocPrint(a, "{s}{s}", .{ cur[0..start], cur[end..] });
    }
    return cur;
}

fn fkInvolved(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, is_update: bool) bool {
    const as_child = fkRowsWhere(a, conn, "child", table) catch return false;
    if (as_child.len > 0) return true;
    if (!is_update) return false;
    const as_parent = fkRowsWhere(a, conn, "parent", table) catch return false;
    return as_parent.len > 0;
}

fn isIdentByte(ch: u8) bool {
    return std.ascii.isAlphanumeric(ch) or ch == '_';
}

fn mentionsColumn(text: []const u8, col: []const u8) bool {
    if (col.len == 0) return false;
    var i: usize = 0;
    while (std.ascii.findIgnoreCasePos(text, i, col)) |p| {
        const before_ok = p == 0 or !isIdentByte(text[p - 1]);
        const after = p + col.len;
        const after_ok = after >= text.len or !isIdentByte(text[after]);
        if (before_ok and after_ok) return true;
        i = p + 1;
    }
    return false;
}

fn setClauseOf(sql: []const u8) []const u8 {
    const start = std.ascii.findIgnoreCase(sql, " SET ") orelse return sql;
    const end = std.ascii.findIgnoreCasePos(sql, start, " WHERE ") orelse sql.len;
    return sql[start..end];
}

fn maxRowid(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) i64 {
    const cell = (firstCell(a, conn, std.fmt.allocPrint(a, "SELECT coalesce(max(rowid), -1)::varchar FROM \"{s}\"", .{table}) catch return -1) catch return -1) orelse return -1;
    return std.fmt.parseInt(i64, cell, 10) catch -1;
}

fn resolvedParentCol(a: std.mem.Allocator, conn: c.duckdb_connection, parent: []const u8, col: []const u8) !?[]const u8 {
    if (col.len > 0) return col;
    return try firstCell(a, conn, try std.fmt.allocPrint(a, "SELECT array_to_string(constraint_column_names, ',') FROM duckdb_constraints() WHERE constraint_type = 'PRIMARY KEY' AND table_name = '{s}'", .{parent}));
}

fn orphanCount(a: std.mem.Allocator, conn: c.duckdb_connection, r: FkRow, since: i64) !?[]const u8 {
    const pc = (try resolvedParentCol(a, conn, r.parent, r.parent_col)) orelse return null;
    const filter = if (since >= 0) try std.fmt.allocPrint(a, " AND x.rowid > {d}", .{since}) else "";
    return try firstCell(a, conn, try std.fmt.allocPrint(a, "SELECT count(*)::varchar FROM \"{s}\" x WHERE x.\"{s}\" IS NOT NULL AND NOT EXISTS (SELECT 1 FROM \"{s}\" y WHERE y.\"{s}\" = x.\"{s}\"){s}", .{ r.child, r.child_col, r.parent, pc, r.child_col, filter }));
}

fn fkViolation(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, is_update: bool, since: i64, set_text: []const u8) !?[]const u8 {
    for (try fkRowsWhere(a, conn, "child", table)) |r| {
        if (is_update and !mentionsColumn(set_text, r.child_col)) continue;
        const bad = (try orphanCount(a, conn, r, if (is_update) -1 else since)) orelse return try std.fmt.allocPrint(a, "could not check the foreign key on table \"{s}\"", .{table});
        if (!std.mem.eql(u8, bad, "0")) return try std.fmt.allocPrint(a, "insert or update on table \"{s}\" violates foreign key constraint", .{r.child});
    }
    if (is_update) {
        for (try fkRowsWhere(a, conn, "parent", table)) |r| {
            if (!mentionsColumn(set_text, r.parent_col)) continue;
            const bad = (try orphanCount(a, conn, r, -1)) orelse return try std.fmt.allocPrint(a, "could not check the foreign key on table \"{s}\"", .{table});
            if (!std.mem.eql(u8, bad, "0")) return try std.fmt.allocPrint(a, "update or delete on table \"{s}\" violates foreign key constraint on table \"{s}\"", .{ table, r.child });
        }
    }
    return null;
}

fn fkValidate(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8, fks: []const FkDef) !?[]const u8 {
    for (fks) |fk| {
        const pc = (try resolvedParentCol(a, conn, fk.parent, fk.parent_col)) orelse return try std.fmt.allocPrint(a, "there is no unique constraint matching given keys for referenced table \"{s}\"", .{fk.parent});
        const r = FkRow{ .child = table, .child_col = fk.child_col, .parent = fk.parent, .parent_col = pc, .action = fk.action };
        const bad = (try orphanCount(a, conn, r, -1)) orelse return try std.fmt.allocPrint(a, "could not check the foreign key on table \"{s}\"", .{table});
        if (!std.mem.eql(u8, bad, "0")) return try std.fmt.allocPrint(a, "insert or update on table \"{s}\" violates foreign key constraint", .{table});
    }
    return null;
}

fn simpleChecked(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, part: []const u8, txn: u8) !u8 {
    var w = std.mem.tokenizeAny(u8, part, " \t\r\n");
    const verb = w.next() orelse return simpleOne(a, out, sess, part, txn);
    const is_insert = std.ascii.eqlIgnoreCase(verb, "INSERT");
    const is_update = std.ascii.eqlIgnoreCase(verb, "UPDATE");
    if (!is_insert and !is_update) return simpleOne(a, out, sess, part, txn);
    const table = writeTarget(part) orelse return simpleOne(a, out, sess, part, txn);
    const conn = sess.conn;
    if (!fkInvolved(a, conn, table, is_update)) return simpleOne(a, out, sess, part, txn);

    const before = out.items.len;
    const auto = txn == 'I';
    if (auto) _ = try execMessage(a, conn, "BEGIN TRANSACTION");
    const since: i64 = if (is_insert) maxRowid(a, conn, table) else -1;
    const new_txn = try simpleOne(a, out, sess, part, txn);
    if (hasErrorIn(out.items[before..])) {
        if (auto) _ = try execMessage(a, conn, "ROLLBACK");
        return new_txn;
    }
    if (try fkViolation(a, conn, table, is_update, since, setClauseOf(part))) |msg| {
        out.shrinkRetainingCapacity(before);
        if (auto) _ = try execMessage(a, conn, "ROLLBACK");
        try wire.errorResponse(out, gpa, "23503", msg);
        return if (auto) 'I' else failed(new_txn);
    }
    if (auto) _ = try execMessage(a, conn, "COMMIT");
    return new_txn;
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

const Session = struct {
    shared: *Shared,
    conn: c.duckdb_connection,
    params: Params,
    txid: u64,
    ext: Ext,
    sp: Savepoints = .{},
};

fn whereOf(t: []const u8) []const u8 {
    const at = std.ascii.findIgnoreCase(t, " where ") orelse return "TRUE";
    var rest = t[at + " where ".len ..];
    if (std.ascii.findIgnoreCase(rest, " returning ")) |r| rest = rest[0..r];
    return std.mem.trim(u8, rest, " \t\r\n;");
}

fn queryRows(a: std.mem.Allocator, conn: c.duckdb_connection, sql: []const u8) !?c.duckdb_result {
    const z = try a.allocSentinel(u8, sql.len, 0);
    @memcpy(z[0..sql.len], sql);
    var res: c.duckdb_result = undefined;
    if (c.duckdb_query(conn, z.ptr, &res) != c.DuckDBSuccess) {
        c.duckdb_destroy_result(&res);
        return null;
    }
    return res;
}

fn primaryKey(a: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) !?[]const u8 {
    var res = (try queryRows(a, conn, try std.fmt.allocPrint(a, "SELECT constraint_column_names[1] FROM duckdb_constraints() WHERE table_name = '{s}' AND constraint_type = 'PRIMARY KEY'", .{table}))) orelse return null;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_row_count(&res) == 0) return null;
    const v = c.duckdb_value_varchar(&res, 0, 0);
    defer c.duckdb_free(v);
    return try a.dupe(u8, std.mem.span(v));
}

fn lockWrites(a: std.mem.Allocator, sess: *Session, t: []const u8, oids: []const u32, params: []const ?[]const u8) !void {
    var words = std.mem.tokenizeAny(u8, t, " \t\r\n(");
    const w1 = words.next() orelse return;
    const table = if (std.ascii.eqlIgnoreCase(w1, "UPDATE"))
        words.next() orelse return
    else if (std.ascii.eqlIgnoreCase(w1, "DELETE")) blk: {
        const w2 = words.next() orelse return;
        if (!std.ascii.eqlIgnoreCase(w2, "FROM")) return;
        break :blk words.next() orelse return;
    } else return;
    if (!validName(table)) return;

    const pk = primaryKey(a, sess.conn, table) catch return;
    if (pk == null) {
        try sess.shared.locks.lock(gpa, sess.txid, try std.fmt.allocPrint(a, "{s}\x1f*", .{table}));
        return;
    }
    const probe_sql = try std.fmt.allocPrint(a, "SELECT CAST(\"{s}\" AS VARCHAR) FROM \"{s}\" WHERE {s}", .{ pk.?, table, whereOf(t) });
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    if ((try prepareText(a, sess.conn, probe_sql, &stmt)).len > 0) return;
    if (bindParams(stmt, oids, params) != null) return;
    var res: c.duckdb_result = undefined;
    if (c.duckdb_execute_prepared(stmt, &res) != c.DuckDBSuccess) {
        c.duckdb_destroy_result(&res);
        return;
    }
    defer c.duckdb_destroy_result(&res);
    const n: usize = @intCast(c.duckdb_row_count(&res));
    for (0..n) |row| {
        if (c.duckdb_value_is_null(&res, 0, @intCast(row))) continue;
        const v = c.duckdb_value_varchar(&res, 0, @intCast(row));
        defer c.duckdb_free(v);
        try sess.shared.locks.lock(gpa, sess.txid, try std.fmt.allocPrint(a, "{s}\x1f{s}", .{ table, std.mem.span(v) }));
    }
}


fn splitStatements(a: std.mem.Allocator, sql: []const u8) ![]const []const u8 {
    var parts: std.ArrayList([]const u8) = .empty;
    var quote: u8 = 0;
    var start: usize = 0;
    for (sql, 0..) |ch, i| {
        if (quote != 0) {
            if (ch == quote) quote = 0;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            quote = ch;
        } else if (ch == ';') {
            const piece = std.mem.trim(u8, sql[start..i], " \t\r\n");
            if (piece.len > 0) try parts.append(a, piece);
            start = i + 1;
        }
    }
    const last = std.mem.trim(u8, sql[start..], " \t\r\n");
    if (last.len > 0) try parts.append(a, last);
    return parts.items;
}

fn hasErrorIn(bytes: []const u8) bool {
    var i: usize = 0;
    while (i + 5 <= bytes.len) {
        if (bytes[i] == 'E') return true;
        const mlen = std.mem.readInt(u32, bytes[i + 1 ..][0..4], .big);
        i += 1 + mlen;
    }
    return false;
}

fn stripComments(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var quote: u8 = 0;
    var i: usize = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (quote != 0) {
            try out.append(a, ch);
            if (ch == quote) quote = 0;
            i += 1;
            continue;
        }
        if (ch == '\'' or ch == '"') {
            quote = ch;
            try out.append(a, ch);
            i += 1;
        } else if (ch == '-' and i + 1 < sql.len and sql[i + 1] == '-') {
            while (i < sql.len and sql[i] != '\n') i += 1;
        } else if (ch == '/' and i + 1 < sql.len and sql[i + 1] == '*') {
            i += 2;
            while (i + 1 < sql.len and !(sql[i] == '*' and sql[i + 1] == '/')) i += 1;
            i += 2;
            try out.append(a, ' ');
        } else {
            try out.append(a, ch);
            i += 1;
        }
    }
    return out.items;
}

fn simpleQuery(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, sql_raw: []const u8, txn_in: u8) !u8 {
    const sql = try stripComments(a, sql_raw);
    const parts = try splitStatements(a, sql);
    if (parts.len <= 1) return simpleChecked(a, out, sess, sql, txn_in);
    var txn = txn_in;
    for (parts) |part| {
        const before = out.items.len;
        txn = try simpleChecked(a, out, sess, part, txn);
        if (hasErrorIn(out.items[before..])) break;
    }
    return txn;
}

fn simpleOne(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *Session, sql: []const u8, txn_in: u8) !u8 {
    const conn = sess.conn;
    const params = &sess.params;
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
    if (try savepointCommand(a, out, sess, conn, t, &txn)) return txn;
    if (txn == 'I' and tag == .end) {
        try wire.commandComplete(out, gpa, "COMMIT");
        return 'I';
    }
    if (txn == 'I' and tag == .rollback) {
        try wire.commandComplete(out, gpa, "ROLLBACK");
        return 'I';
    }
    if (try sessionCommand(a, out, params, t)) return txn;
    if (try databaseCommand(a, out, sess.shared, t)) return txn;
    if (try noopCommand(a, out, sess, t)) return txn;
    t = try rewriteStatement(a, conn, t);
    t = try redirectInsert(a, conn, t);
    if (try createInherits(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try createWithForeignKeys(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try deleteEffects(sess, conn, t, txn)) |msg| {
        try wire.errorResponse(out, gpa, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
        return failed(txn);
    }
    if (try inheritedWrite(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try alterInheritedParent(out, sess, conn, t, txn)) |new_txn| return new_txn;
    if (try alterAddConstraint(out, sess, conn, t, txn)) |new_txn| return new_txn;
    try trackWrite(sess, conn, t, txn);
    try lockWrites(a, sess, t, &.{}, &.{});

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
            try wire.errorResponse(out, gpa, sqlStateOf(msg), messageOf(sqlStateOf(msg), msg));
            return failed(txn);
        }
        defer c.duckdb_destroy_result(&res);
        try writeResult(a, out, &res, kind, t, true);
        if (count == 1) switch (tag) {
            .begin => txn = 'T',
            .end, .rollback => txn = 'I',
            .other => {},
        };
    }
    if (count == 1 and txn == 'T' and std.ascii.startsWithIgnoreCase(t, "CREATE TABLE")) {
        try sess.sp.ddl.append(sess.ext.alloc(), .{ .sql = try sess.ext.alloc().dupe(u8, t) });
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

fn writeResult(a: std.mem.Allocator, out: *std.ArrayList(u8), res: *c.duckdb_result, kind: anytype, sql: []const u8, describe: bool) !void {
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
    if (describe) {
        const cols = try a.alloc(wire.Column, ncols);
        for (cols, 0..) |*col, i| col.* = .{
            .name = std.mem.span(c.duckdb_column_name(res, @intCast(i))),
            .oid = oidOf(c.duckdb_column_type(res, @intCast(i))),
        };
        try wire.rowDescription(out, gpa, cols);
    }
    const vals = try a.alloc(?[]const u8, ncols);
    for (0..nrows) |row| {
        for (0..ncols) |col| {
            if (c.duckdb_value_is_null(res, @intCast(col), @intCast(row))) {
                vals[col] = null;
            } else {
                const v = c.duckdb_value_varchar(res, @intCast(col), @intCast(row));
                defer c.duckdb_free(v);
                if (v == null) {
                    try wire.errorResponse(out, gpa, "0A000", "a value of this type cannot be sent as text yet");
                    return;
                }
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

    fn startup(a: std.mem.Allocator, user: []const u8, database: []const u8) ![]u8 {
        var body: std.ArrayList(u8) = .empty;
        var vb: [4]u8 = undefined;
        std.mem.writeInt(u32, &vb, wire.protocol_v3, .big);
        try body.appendSlice(a, &vb);
        try body.appendSlice(a, "user\x00");
        try body.appendSlice(a, user);
        try body.appendSlice(a, "\x00database\x00");
        try body.appendSlice(a, database);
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
    return loginDb(link, a, "postgres", password);
}

fn loginDb(link: tls.Link, a: std.mem.Allocator, database: []const u8, password: []const u8) !Msg {
    try link.writeAll(try Client.startup(a, "tester", database));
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

test "CREATE DATABASE adds a database to pg_database, and DROP DATABASE removes it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-1";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    const created = try runSimple(link, aa, "CREATE DATABASE app");
    try std.testing.expect(!hasTag(created, 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT datname FROM pg_database WHERE datname = 'app'"), "app"));
    const dropped = try runSimple(link, aa, "DROP DATABASE app");
    try std.testing.expect(!hasTag(dropped, 'E'));
    try std.testing.expect(!showed(try runSimple(link, aa, "SELECT datname FROM pg_database WHERE datname = 'app'"), "app"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a session reaches the database named in its startup message, and an unknown one is refused" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-routing";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 4) });

    const admin = try connectTo(io, port);
    _ = try login(admin, aa, "secret");
    _ = try runSimple(admin, aa, "CREATE DATABASE shop TEMPLATE template0");

    const unknown = try connectTo(io, port);
    const refused = try loginDb(unknown, aa, "nowhere", "secret");
    try std.testing.expectEqual(@as(u8, 'E'), refused.tag);
    try std.testing.expect(std.mem.indexOf(u8, refused.body, "3D000") != null);

    const shop = try connectTo(io, port);
    _ = try loginDb(shop, aa, "shop", "secret");
    _ = try runSimple(shop, aa, "CREATE TABLE only_in_shop(x int)");
    try std.testing.expect(!hasTag(try runSimple(shop, aa, "INSERT INTO only_in_shop VALUES (7)"), 'E'));

    const other = try connectTo(io, port);
    _ = try loginDb(other, aa, "postgres", "secret");
    try std.testing.expect(hasTag(try runSimple(other, aa, "SELECT * FROM only_in_shop"), 'E'));
    try std.testing.expect(hasTag(try runSimple(admin, aa, "DROP DATABASE shop"), 'E'));

    try shop.writeAll(try Client.frame(aa, 'X', ""));
    try other.writeAll(try Client.frame(aa, 'X', ""));
    try admin.writeAll(try Client.frame(aa, 'X', ""));
    try unknown.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

const LockProbe = struct {
    port: u16,
    ok: bool = false,
    waited_ms: i64 = 0,
    first_error: [256]u8 = undefined,
    first_error_len: usize = 0,
};

fn monotonicMs() i64 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.MONOTONIC, &ts);
    return @as(i64, @intCast(ts.sec)) * 1000 + @divTrunc(@as(i64, @intCast(ts.nsec)), 1_000_000);
}

fn rowUpdater(probe: *LockProbe) void {
    const a = std.heap.c_allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const link = connectTo(io, probe.port) catch return;
    _ = loginDb(link, aa, "postgres", "secret") catch return;
    _ = runSimple(link, aa, "BEGIN ISOLATION LEVEL REPEATABLE READ") catch return;
    const start = monotonicMs();
    const msgs = runSimple(link, aa, "UPDATE acc SET bal = 2 WHERE id = 1") catch return;
    probe.waited_ms = monotonicMs() - start;
    for (msgs) |m| {
        if (m.tag == 'E' and probe.first_error_len == 0) {
            probe.first_error_len = @min(m.body.len, probe.first_error.len);
            @memcpy(probe.first_error[0..probe.first_error_len], m.body[0..probe.first_error_len]);
        }
    }
    probe.ok = hasTag(msgs, 'E') and probe.first_error_len > 0 and std.mem.indexOf(u8, probe.first_error[0..probe.first_error_len], "40001") != null;
    _ = runSimple(link, aa, "COMMIT") catch {};
    link.writeAll(Client.frame(aa, 'X', "") catch return) catch {};
}

test "an UPDATE waits for the transaction that holds its row, then fails with 40001 under repeatable read" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-locks";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 3) });

    const admin = try connectTo(io, port);
    _ = try login(admin, aa, "secret");
    _ = try runSimple(admin, aa, "CREATE TABLE acc(id int PRIMARY KEY, bal int)");
    _ = try runSimple(admin, aa, "INSERT INTO acc VALUES (1, 100), (2, 100)");

    const holder = try connectTo(io, port);
    _ = try login(holder, aa, "secret");
    _ = try runSimple(holder, aa, "BEGIN");
    _ = try runSimple(holder, aa, "UPDATE acc SET bal = 1 WHERE id = 1");

    var probe = LockProbe{ .port = port };
    const waiter = try std.Thread.spawn(.{}, rowUpdater, .{&probe});
    std.Io.sleep(io, .fromMilliseconds(400), .awake) catch {};
    _ = try runSimple(holder, aa, "COMMIT");
    waiter.join();

    try std.testing.expect(probe.ok);
    try std.testing.expect(probe.waited_ms >= 250);

    try holder.writeAll(try Client.frame(aa, 'X', ""));
    try admin.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

fn cstr(a: std.mem.Allocator, out: *std.ArrayList(u8), text: []const u8) !void {
    try out.appendSlice(a, text);
    try out.append(a, 0);
}

fn be16(a: std.mem.Allocator, out: *std.ArrayList(u8), v: u16) !void {
    var b: [2]u8 = undefined;
    std.mem.writeInt(u16, &b, v, .big);
    try out.appendSlice(a, &b);
}

fn be32(a: std.mem.Allocator, out: *std.ArrayList(u8), v: u32) !void {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, v, .big);
    try out.appendSlice(a, &b);
}

fn sendMsg(link: tls.Link, a: std.mem.Allocator, tag: u8, body: []const u8) !void {
    try link.writeAll(try Client.frame(a, tag, body));
}

fn tagsUntilReady(link: tls.Link, a: std.mem.Allocator) ![]Msg {
    var msgs: std.ArrayList(Msg) = .empty;
    while (true) {
        const m = try readMsg(link, a);
        try msgs.append(a, m);
        if (m.tag == 'Z') break;
    }
    return msgs.toOwnedSlice(a);
}

fn tagSeq(msgs: []const Msg, a: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    for (msgs) |m| try out.append(a, m.tag);
    return out.toOwnedSlice(a);
}

test "extended query: Parse, Bind, Describe, Execute and Sync run a statement with a parameter" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-extended";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE kv(k bigint, v varchar)");

    var body: std.ArrayList(u8) = .empty;
    try cstr(aa, &body, "");
    try cstr(aa, &body, "INSERT INTO kv VALUES ($1, $2)");
    try be16(aa, &body, 2);
    try be32(aa, &body, 20);
    try be32(aa, &body, 25);
    try sendMsg(link, aa, 'P', body.items);

    body.clearRetainingCapacity();
    try cstr(aa, &body, "");
    try cstr(aa, &body, "");
    try be16(aa, &body, 0);
    try be16(aa, &body, 2);
    try be32(aa, &body, 1);
    try body.appendSlice(aa, "7");
    try be32(aa, &body, 3);
    try body.appendSlice(aa, "one");
    try be16(aa, &body, 0);
    try sendMsg(link, aa, 'B', body.items);

    body.clearRetainingCapacity();
    try body.append(aa, 'P');
    try cstr(aa, &body, "");
    try sendMsg(link, aa, 'D', body.items);

    body.clearRetainingCapacity();
    try cstr(aa, &body, "");
    try be32(aa, &body, 0);
    try sendMsg(link, aa, 'E', body.items);
    try sendMsg(link, aa, 'S', "");

    const msgs = try tagsUntilReady(link, aa);
    try std.testing.expectEqualStrings("12nCZ", try tagSeq(msgs, aa));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT v FROM kv WHERE k = 7"), "one"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "extended query: after an error, the messages are skipped until Sync" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-extended-error";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");

    var body: std.ArrayList(u8) = .empty;
    try cstr(aa, &body, "bad");
    try cstr(aa, &body, "SELEKT 1");
    try be16(aa, &body, 0);
    try sendMsg(link, aa, 'P', body.items);
    body.clearRetainingCapacity();
    try cstr(aa, &body, "");
    try cstr(aa, &body, "bad");
    try be16(aa, &body, 0);
    try be16(aa, &body, 0);
    try be16(aa, &body, 0);
    try sendMsg(link, aa, 'B', body.items);
    try sendMsg(link, aa, 'S', "");

    const msgs = try tagsUntilReady(link, aa);
    try std.testing.expectEqualStrings("EZ", try tagSeq(msgs, aa));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT 5"), "5"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

fn extendedExec(link: tls.Link, a: std.mem.Allocator, sql: []const u8, params: []const []const u8) ![]Msg {
    var body: std.ArrayList(u8) = .empty;
    try cstr(a, &body, "");
    try cstr(a, &body, sql);
    try be16(a, &body, 0);
    try sendMsg(link, a, 'P', body.items);

    body.clearRetainingCapacity();
    try cstr(a, &body, "");
    try cstr(a, &body, "");
    try be16(a, &body, 0);
    try be16(a, &body, @intCast(params.len));
    for (params) |v| {
        try be32(a, &body, @intCast(v.len));
        try body.appendSlice(a, v);
    }
    try be16(a, &body, 0);
    try sendMsg(link, a, 'B', body.items);

    body.clearRetainingCapacity();
    try cstr(a, &body, "");
    try be32(a, &body, 0);
    try sendMsg(link, a, 'E', body.items);
    try sendMsg(link, a, 'S', "");
    return tagsUntilReady(link, a);
}

const ParamProbe = struct {
    port: u16,
    waited_ms: i64 = 0,
    ok: bool = false,
    error_code: [8]u8 = undefined,
    error_len: usize = 0,
};

fn parameterUpdater(probe: *ParamProbe) void {
    const a = std.heap.c_allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const link = connectTo(std.testing.io, probe.port) catch return;
    _ = loginDb(link, aa, "postgres", "secret") catch return;
    _ = runSimple(link, aa, "BEGIN ISOLATION LEVEL REPEATABLE READ") catch return;
    const start = monotonicMs();
    const msgs = extendedExec(link, aa, "UPDATE acc SET bal = $2 WHERE id = $1", &.{ "1", "2" }) catch return;
    probe.waited_ms = monotonicMs() - start;
    for (msgs) |m| {
        if (m.tag == 'E' and m.body.len >= 6) {
            var i: usize = 0;
            while (i + 1 < m.body.len) : (i += 1) {
                if (m.body[i] == 'C' and probe.error_len == 0) {
                    probe.error_len = @min(5, m.body.len - i - 1);
                    @memcpy(probe.error_code[0..probe.error_len], m.body[i + 1 .. i + 1 + probe.error_len]);
                    break;
                }
            }
        }
    }
    probe.ok = std.mem.eql(u8, probe.error_code[0..probe.error_len], "40001");
    _ = runSimple(link, aa, "ROLLBACK") catch {};
    link.writeAll(Client.frame(aa, 'X', "") catch return) catch {};
}

test "an UPDATE with $n parameters waits for the row another transaction holds" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-param-locks";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 3) });

    const admin = try connectTo(io, port);
    _ = try login(admin, aa, "secret");
    _ = try runSimple(admin, aa, "CREATE TABLE acc(id int PRIMARY KEY, bal int)");
    _ = try runSimple(admin, aa, "INSERT INTO acc VALUES (1, 100), (2, 100)");

    const holder = try connectTo(io, port);
    _ = try login(holder, aa, "secret");
    _ = try runSimple(holder, aa, "BEGIN");
    _ = try runSimple(holder, aa, "UPDATE acc SET bal = 1 WHERE id = 1");

    var probe = ParamProbe{ .port = port };
    const waiter = try std.Thread.spawn(.{}, parameterUpdater, .{&probe});
    std.Io.sleep(io, .fromMilliseconds(400), .awake) catch {};
    _ = try runSimple(holder, aa, "COMMIT");
    waiter.join();

    try std.testing.expect(probe.ok);
    try std.testing.expect(probe.waited_ms >= 250);

    try holder.writeAll(try Client.frame(aa, 'X', ""));
    try admin.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "statements Odoo sends at install time are accepted: no-op transaction ends, DISCARD, GRANT, CREATE EXTENSION, COMMENT ON" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-odoo-stmts";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE commented(id int)");
    const stmts = [_][]const u8{
        "COMMIT",
        "ROLLBACK",
        "DISCARD ALL",
        "GRANT CREATE ON SCHEMA PUBLIC TO PUBLIC",
        "CREATE EXTENSION IF NOT EXISTS pg_trgm",
        "COMMENT ON TABLE commented IS 'a table'",
    };
    for (stmts) |sql| {
        const msgs = try runSimple(link, aa, sql);
        if (hasTag(msgs, 'E')) {
            std.debug.print("refused: {s}\n", .{sql});
            return error.TestUnexpectedResult;
        }
    }
    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "SERIAL columns get a sequence default, and inserts without the column number the rows" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-serial";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE TABLE serial_t (id SERIAL PRIMARY KEY, name varchar)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO serial_t (name) VALUES ('a')"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO serial_t (name) VALUES ('b')"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT max(id) FROM serial_t"), "2"));
    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "type names Postgres accepts are mapped, and an index without a name gets one" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-types";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE TABLE typed (id int8, doc jsonb, raw bytea, f float8)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO typed VALUES (1, '{\"a\": 5}', NULL, 2.5)"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT doc->>'a' FROM typed"), "5"));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE INDEX ON typed (id)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE UNIQUE INDEX ON typed (id, f)"), 'E'));
    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a value DuckDB cannot write as text is an error, and the server keeps serving" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-nulltext";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 2) });

    const first = try connectTo(io, port);
    _ = try login(first, aa, "secret");
    const msgs = try runSimple(first, aa, "SELECT ARRAY_AGG(x ORDER BY x) FROM (VALUES (1),(2)) t(x)");
    try std.testing.expect(hasTag(msgs, 'Z'));

    const second = try connectTo(io, port);
    _ = try login(second, aa, "secret");
    try std.testing.expect(showed(try runSimple(second, aa, "SELECT 42"), "42"));

    try first.writeAll(try Client.frame(aa, 'X', ""));
    try second.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a savepoint undoes the writes after it, after a unique violation, and keeps the writes before it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-savepoint";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE sp(id int PRIMARY KEY, v varchar)");
    _ = try runSimple(link, aa, "BEGIN");
    _ = try runSimple(link, aa, "INSERT INTO sp VALUES (1, 'before')");
    _ = try runSimple(link, aa, "SAVEPOINT s");
    _ = try runSimple(link, aa, "INSERT INTO sp VALUES (2, 'inside')");
    const dup = try runSimple(link, aa, "INSERT INTO sp VALUES (1, 'dup')");
    try std.testing.expect(hasTag(dup, 'E'));
    const back = try runSimple(link, aa, "ROLLBACK TO SAVEPOINT s");
    try std.testing.expect(!hasTag(back, 'E'));
    _ = try runSimple(link, aa, "INSERT INTO sp VALUES (3, 'after')");
    _ = try runSimple(link, aa, "COMMIT");
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM sp"), "2"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT string_agg(v, ',' ORDER BY id) FROM sp"), "before,after"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "nested savepoints: ROLLBACK TO the inner one keeps the outer writes, RELEASE keeps the writes, and a table created inside is dropped" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-nested-savepoint";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE nest(id int PRIMARY KEY)");
    _ = try runSimple(link, aa, "BEGIN");
    _ = try runSimple(link, aa, "SAVEPOINT a");
    _ = try runSimple(link, aa, "INSERT INTO nest VALUES (1)");
    _ = try runSimple(link, aa, "SAVEPOINT b");
    _ = try runSimple(link, aa, "INSERT INTO nest VALUES (2)");
    _ = try runSimple(link, aa, "CREATE TABLE temp_in_b(x int)");
    _ = try runSimple(link, aa, "ROLLBACK TO SAVEPOINT b");
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'temp_in_b'"), "0"));
    _ = try runSimple(link, aa, "RELEASE SAVEPOINT a");
    _ = try runSimple(link, aa, "COMMIT");
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT string_agg(id::varchar, ',') FROM nest"), "1"));
    try std.testing.expect(!showed(try runSimple(link, aa, "SELECT string_agg(id::varchar, ',') FROM nest"), "2"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a unique violation is reported with SQLSTATE 23505" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-23505";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE uq(id int PRIMARY KEY)");
    _ = try runSimple(link, aa, "INSERT INTO uq VALUES (1)");
    const dup = try runSimple(link, aa, "INSERT INTO uq VALUES (1)");
    var code_ok = false;
    for (dup) |m| {
        if (m.tag == 'E' and std.mem.indexOf(u8, m.body, "C23505\x00") != null) code_ok = true;
    }
    try std.testing.expect(code_ok);

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "ALTER TABLE ADD CONSTRAINT UNIQUE and CHECK apply to the rows written afterwards" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-alter-constraint";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE cn(id int PRIMARY KEY, code varchar)");
    _ = try runSimple(link, aa, "INSERT INTO cn VALUES (1, 'a')");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE cn ADD CONSTRAINT cn_code_uq UNIQUE (code)"), 'E'));
    try std.testing.expect(hasTag(try runSimple(link, aa, "INSERT INTO cn VALUES (2, 'a')"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE cn ADD CONSTRAINT cn_pos CHECK (id > 0)"), 'E'));
    try std.testing.expect(hasTag(try runSimple(link, aa, "INSERT INTO cn VALUES (-5, 'z')"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO cn VALUES (3, 'c')"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM cn"), "2"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "an ALTER TABLE ADD CONSTRAINT inside a savepoint is undone by ROLLBACK TO" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-alter-savepoint";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE cs(id int PRIMARY KEY, code varchar)");
    _ = try runSimple(link, aa, "INSERT INTO cs VALUES (1, 'a')");
    _ = try runSimple(link, aa, "BEGIN");
    _ = try runSimple(link, aa, "SAVEPOINT s");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE cs ADD CONSTRAINT cs_uq UNIQUE (code)"), 'E'));
    _ = try runSimple(link, aa, "ROLLBACK TO SAVEPOINT s");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO cs VALUES (2, 'a')"), 'E'));
    _ = try runSimple(link, aa, "COMMIT");
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM cs"), "2"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a table created INHERITS another: the parent reads its own rows and the child's, and writes through it reach the child" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-inherits";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE inh_p(id int PRIMARY KEY, name varchar)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE TABLE inh_c(extra int, PRIMARY KEY (id)) INHERITS (inh_p)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO inh_c (id, name, extra) VALUES (1, 'a', 10)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO inh_p VALUES (2, 'b')"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM inh_p"), "2"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT string_agg(name, ',' ORDER BY id) FROM inh_p"), "a,b"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM inh_c"), "1"));
    try std.testing.expect(commandTagIs(try runSimple(link, aa, "UPDATE inh_p SET name = 'z' WHERE id = 1"), "UPDATE 1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT name FROM inh_c"), "z"));
    try std.testing.expect(commandTagIs(try runSimple(link, aa, "DELETE FROM inh_p WHERE id = 2"), "DELETE 1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM inh_p"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a column added to an inheritance parent is added to its children, and the parent reads it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-inherit-column";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE col_p(id int PRIMARY KEY)");
    _ = try runSimple(link, aa, "CREATE TABLE col_c(extra int) INHERITS (col_p)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE col_p ADD COLUMN note varchar"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO col_p (id, note) VALUES (1, 'n1')"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO col_c (id, note, extra) VALUES (2, 'n2', 5)"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT string_agg(note, ',' ORDER BY id) FROM col_p"), "n1,n2"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a simple query with several statements runs them in order, and stops at the first error" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-multi";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    const script = "CREATE TABLE ms1(id int PRIMARY KEY); INSERT INTO ms1 VALUES (1); CREATE TABLE ms2(x int) INHERITS (ms1); INSERT INTO ms1 VALUES (2); SELECT count(*) FROM ms1; SELECT * FROM no_such_table; INSERT INTO ms1 VALUES (3)";
    const msgs = try runSimple(link, aa, script);
    try std.testing.expect(hasTag(msgs, 'E'));
    try std.testing.expect(commandTagIs(msgs, "CREATE TABLE"));
    try std.testing.expect(commandTagIs(msgs, "INSERT 0 1"));
    try std.testing.expect(!commandTagIs(msgs, "INSERT 0 3"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM ms1"), "2"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "comments before a statement are ignored, so SERIAL is still rewritten" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-comments";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "-- Pure SQL\n/* block */ CREATE TABLE cm(id serial primary key, v varchar)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO cm (v) VALUES ('a')"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT max(id) FROM cm"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "ON DELETE CASCADE removes the referencing rows, SET NULL clears them, and the cascade goes on down the chain" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-actions";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE fk_p(id int PRIMARY KEY)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE TABLE fk_c(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES fk_p(id) ON DELETE CASCADE)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE TABLE fk_s(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES fk_p(id) ON DELETE SET NULL)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE TABLE fk_g(id int PRIMARY KEY, cid int, FOREIGN KEY (cid) REFERENCES fk_c(id) ON DELETE CASCADE)"), 'E'));
    _ = try runSimple(link, aa, "INSERT INTO fk_p VALUES (1), (2)");
    _ = try runSimple(link, aa, "INSERT INTO fk_c VALUES (10, 1), (11, 2)");
    _ = try runSimple(link, aa, "INSERT INTO fk_s VALUES (20, 1), (21, 2)");
    _ = try runSimple(link, aa, "INSERT INTO fk_g VALUES (30, 10)");
    try std.testing.expect(commandTagIs(try runSimple(link, aa, "DELETE FROM fk_p WHERE id = 1"), "DELETE 1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM fk_c"), "1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM fk_g"), "0"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM fk_s WHERE pid IS NULL"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a column-level REFERENCES with ON DELETE CASCADE is registered too" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-column";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE cl_p(id int PRIMARY KEY)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE TABLE IF NOT EXISTS cl_c(id serial primary key, pid integer not null REFERENCES cl_p(id) ON DELETE CASCADE, name varchar)"), 'E'));
    _ = try runSimple(link, aa, "INSERT INTO cl_p VALUES (1), (2)");
    _ = try runSimple(link, aa, "INSERT INTO cl_c (pid, name) VALUES (1, 'a'), (2, 'b')");
    try std.testing.expect(commandTagIs(try runSimple(link, aa, "DELETE FROM cl_p WHERE id = 1"), "DELETE 1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM cl_c"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "ALTER TABLE ADD UNIQUE and ADD FOREIGN KEY without a name, and a constraint on an inheritance parent" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-unnamed-alter";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE un_p(id int PRIMARY KEY, code varchar)");
    _ = try runSimple(link, aa, "CREATE TABLE un_c(id int PRIMARY KEY, pid int, code varchar)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE un_c ADD UNIQUE (code)"), 'E'));
    try std.testing.expect(hasTag(try runSimple(link, aa, "INSERT INTO un_c VALUES (1, 1, 'x'), (2, 1, 'x')"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE un_c ADD FOREIGN KEY (pid) REFERENCES un_p(id) ON DELETE CASCADE"), 'E'));
    _ = try runSimple(link, aa, "INSERT INTO un_p VALUES (7, 'p')");
    _ = try runSimple(link, aa, "INSERT INTO un_c VALUES (3, 7, 'y')");
    try std.testing.expect(commandTagIs(try runSimple(link, aa, "DELETE FROM un_p WHERE id = 7"), "DELETE 1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM un_c WHERE pid = 7"), "0"));
    _ = try runSimple(link, aa, "CREATE TABLE un_ip(id int, code varchar)");
    _ = try runSimple(link, aa, "CREATE TABLE un_ic(extra int) INHERITS (un_ip)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE un_ip ADD CONSTRAINT un_ip_code_uq UNIQUE (code)"), 'E'));
    _ = try runSimple(link, aa, "INSERT INTO un_ip VALUES (1, 'a')");
    try std.testing.expect(hasTag(try runSimple(link, aa, "INSERT INTO un_ip VALUES (2, 'a')"), 'E'));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "ALTER TABLE ADD CONSTRAINT on a table that a foreign key references keeps the references and the rows" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-referenced-alter";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE rf_p(id int PRIMARY KEY, code varchar)");
    _ = try runSimple(link, aa, "CREATE TABLE rf_c(id int PRIMARY KEY, pid int REFERENCES rf_p(id))");
    _ = try runSimple(link, aa, "INSERT INTO rf_p VALUES (1, 'a')");
    _ = try runSimple(link, aa, "INSERT INTO rf_c VALUES (10, 1)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE rf_p ADD CONSTRAINT rf_p_code_uq UNIQUE (code)"), 'E'));
    try std.testing.expect(hasTag(try runSimple(link, aa, "INSERT INTO rf_p VALUES (2, 'a')"), 'E'));
    try std.testing.expect(hasTag(try runSimple(link, aa, "INSERT INTO rf_c VALUES (11, 99)"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM rf_c"), "1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM rf_p"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "DELETE through an inheritance parent also cascades to a foreign key of the child" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-inherit-fk";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE ifk_p(id int PRIMARY KEY, name varchar)");
    _ = try runSimple(link, aa, "CREATE TABLE ifk_c(extra int, PRIMARY KEY (id)) INHERITS (ifk_p)");
    _ = try runSimple(link, aa, "CREATE TABLE ifk_ref(id int PRIMARY KEY, pid int REFERENCES ifk_c(id) ON DELETE CASCADE)");
    _ = try runSimple(link, aa, "INSERT INTO ifk_c (id, name, extra) VALUES (1, 'a', 1), (2, 'b', 2)");
    _ = try runSimple(link, aa, "INSERT INTO ifk_ref VALUES (10, 1), (11, 2)");
    try std.testing.expect(commandTagIs(try runSimple(link, aa, "DELETE FROM ifk_p WHERE id = 1"), "DELETE 1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM ifk_ref"), "1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM ifk_p"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "ON DELETE RESTRICT refuses the delete, and ON UPDATE clauses are accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-restrict";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE rs_p(id int PRIMARY KEY)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "CREATE TABLE rs_c(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES rs_p(id) ON DELETE RESTRICT ON UPDATE CASCADE)"), 'E'));
    _ = try runSimple(link, aa, "INSERT INTO rs_p VALUES (1)");
    _ = try runSimple(link, aa, "INSERT INTO rs_c VALUES (5, 1)");
    try std.testing.expect(hasTag(try runSimple(link, aa, "DELETE FROM rs_p WHERE id = 1"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM rs_p"), "1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM rs_c"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "an index survives the rebuild of its table by ALTER TABLE ADD CONSTRAINT, and literals keep -- and ; inside them" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-index-literal";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE ix_t(id int PRIMARY KEY, code varchar)");
    _ = try runSimple(link, aa, "CREATE INDEX ix_code ON ix_t(code)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ALTER TABLE ix_t ADD CONSTRAINT ix_t_code_uq UNIQUE (code)"), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM duckdb_indexes() WHERE index_name = 'ix_code'"), "1"));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM duckdb_constraints() WHERE table_name = 'ix_t' AND constraint_type = 'UNIQUE'"), "1"));
    _ = try runSimple(link, aa, "INSERT INTO ix_t VALUES (1, 'a -- b; c')");
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT code FROM ix_t WHERE id = 1"), "a -- b; c"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a savepoint that drops a table is not undone for the drop, and SAVEPOINT is refused in the extended protocol" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-savepoint-limits";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE dl_t(id int)");
    _ = try runSimple(link, aa, "BEGIN");
    _ = try runSimple(link, aa, "SAVEPOINT s");
    _ = try runSimple(link, aa, "DROP TABLE dl_t");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "ROLLBACK TO SAVEPOINT s"), 'E'));
    _ = try runSimple(link, aa, "COMMIT");
    const ext = try extendedExec(link, aa, "SAVEPOINT x", &.{});
    try std.testing.expect(hasTag(ext, 'E'));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "foreign keys are checked by the server: a cascade works inside BEGIN, and violations are SQLSTATE 23503" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-server";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE fs_p(id int PRIMARY KEY)");
    _ = try runSimple(link, aa, "CREATE TABLE fs_c(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES fs_p(id) ON DELETE CASCADE)");
    _ = try runSimple(link, aa, "CREATE TABLE fs_r(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES fs_p(id) ON DELETE RESTRICT)");
    _ = try runSimple(link, aa, "INSERT INTO fs_p VALUES (1), (2)");
    _ = try runSimple(link, aa, "INSERT INTO fs_c VALUES (10, 1)");
    _ = try runSimple(link, aa, "INSERT INTO fs_r VALUES (20, 2)");

    const missing = try runSimple(link, aa, "INSERT INTO fs_c VALUES (11, 99)");
    try std.testing.expect(hasTag(missing, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, missing[0].body, "C23503\x00") != null or std.mem.indexOf(u8, missing[1].body, "C23503\x00") != null);
    _ = try runSimple(link, aa, "ROLLBACK");

    _ = try runSimple(link, aa, "BEGIN");
    try std.testing.expect(commandTagIs(try runSimple(link, aa, "DELETE FROM fs_p WHERE id = 1"), "DELETE 1"));
    _ = try runSimple(link, aa, "COMMIT");
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM fs_c"), "0"));

    const restricted = try runSimple(link, aa, "DELETE FROM fs_p WHERE id = 2");
    try std.testing.expect(hasTag(restricted, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, restricted[0].body, "C23503\x00") != null or std.mem.indexOf(u8, restricted[1].body, "C23503\x00") != null);
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM fs_p"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a column-level REFERENCES without a column list keeps the columns after it, and is enforced on the parent's key" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-nolist";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE nl_cat(id int PRIMARY KEY)");
    _ = try runSimple(link, aa, "CREATE TABLE nl_mod(id int NOT NULL, parent_id int REFERENCES nl_cat ON DELETE SET NULL, description varchar, active boolean DEFAULT (1 = 1), PRIMARY KEY (id))");
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'nl_mod' AND column_name = 'description'"), "1"));
    _ = try runSimple(link, aa, "INSERT INTO nl_cat VALUES (1)");
    _ = try runSimple(link, aa, "INSERT INTO nl_mod (id, parent_id, description) VALUES (5, 1, 'd')");
    const missing = try runSimple(link, aa, "INSERT INTO nl_mod (id, parent_id) VALUES (6, 42)");
    try std.testing.expect(hasTag(missing, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, missing[0].body, "C23503\x00") != null or std.mem.indexOf(u8, missing[1].body, "C23503\x00") != null);
    _ = try runSimple(link, aa, "DELETE FROM nl_cat WHERE id = 1");
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT parent_id FROM nl_mod WHERE id = 5"), ""));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "ALTER TABLE ADD FOREIGN KEY is refused while a row refers to a missing parent, as in Postgres" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-validate";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE vf_p(id int PRIMARY KEY)");
    _ = try runSimple(link, aa, "CREATE TABLE vf_c(id int PRIMARY KEY, pid int)");
    _ = try runSimple(link, aa, "INSERT INTO vf_c VALUES (1, 99)");
    const add = try runSimple(link, aa, "ALTER TABLE vf_c ADD CONSTRAINT vf_c_pid_fk FOREIGN KEY (pid) REFERENCES vf_p(id)");
    try std.testing.expect(hasTag(add, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, add[0].body, "C23503\x00") != null or std.mem.indexOf(u8, add[1].body, "C23503\x00") != null);
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT count(*) FROM vf_c"), "1"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "jsonb casts in DML work, and ON CONFLICT merges the keys of a jsonb column as Postgres does" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-jsonb";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
    var server = try listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, serveOn, .{ io, &server, &shared, @as(?usize, 1) });

    const link = try connectTo(io, port);
    _ = try login(link, aa, "secret");
    _ = try runSimple(link, aa, "CREATE TABLE jb(id int PRIMARY KEY, name jsonb)");
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO jb (id, name) VALUES (1, '{\"en_US\": \"Base\"}'::jsonb)"), 'E'));
    try std.testing.expect(!hasTag(try runSimple(link, aa, "INSERT INTO jb (id, name) VALUES (1, '{\"fr_FR\": \"Co so\"}'::jsonb) ON CONFLICT (id) DO UPDATE SET name = COALESCE(\"jb\".\"name\", '{}'::jsonb) || EXCLUDED.\"name\""), 'E'));
    try std.testing.expect(showed(try runSimple(link, aa, "SELECT json_extract_string(name, '$.en_US') || '|' || json_extract_string(name, '$.fr_FR') FROM jb WHERE id = 1"), "Base|Co so"));

    try link.writeAll(try Client.frame(aa, 'X', ""));
    thread.join();
}

test "a transaction can name its isolation level, and SET TRANSACTION sets it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-2";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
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

fn commandTagIs(msgs: []const Msg, tag: []const u8) bool {
    for (msgs) |m| {
        if (m.tag == 'C' and std.mem.indexOf(u8, m.body, tag) != null) return true;
    }
    return false;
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

    const dir = "pgs-test-3";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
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

    const dir = "pgs-test-4";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try Shared.init(io, dir, "secret");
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
