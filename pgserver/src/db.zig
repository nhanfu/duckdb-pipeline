const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const locks = @import("locks.zig");
const common = @import("common.zig");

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

    pub fn lock(self: *Shared) void {
        _ = std.c.pthread_mutex_lock(&self.mu);
    }

    pub fn unlock(self: *Shared) void {
        _ = std.c.pthread_mutex_unlock(&self.mu);
    }

    pub fn pathOf(self: *const Shared, a: std.mem.Allocator, name: []const u8) ![:0]u8 {
        return std.fmt.allocPrintSentinel(a, "{s}/{s}.duckdb", .{ self.data_dir, name }, 0);
    }

    pub fn openSystem(self: *Shared) !void {
        const path = try self.pathOf(common.gpa, "postgres");
        defer common.gpa.free(path);
        const d = try allocDatabase(path);
        try self.registry.put(common.gpa, "postgres", d);
        if (c.duckdb_connect(d.handle, &self.catalog) != c.DuckDBSuccess) return error.OpenFailed;
        try execOk(self.catalog, "CREATE TABLE IF NOT EXISTS pg_database(oid INTEGER PRIMARY KEY, datname VARCHAR)");
        try execOk(self.catalog, "INSERT INTO pg_database SELECT 1, 'template1' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'template1')");
        try execOk(self.catalog, "INSERT INTO pg_database SELECT 4, 'template0' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'template0')");
        try execOk(self.catalog, "INSERT INTO pg_database SELECT 5, 'postgres' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'postgres')");
        for ([_][]const u8{ "template0", "template1" }) |name| {
            const tp = try self.pathOf(common.gpa, name);
            defer common.gpa.free(tp);
            const t = try allocDatabase(tp);
            try self.registry.put(common.gpa, name, t);
        }
    }

    pub fn exists(self: *Shared, name: []const u8) !bool {
        var a = std.heap.ArenaAllocator.init(common.gpa);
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
        const path = try self.pathOf(common.gpa, name);
        defer common.gpa.free(path);
        const d = try allocDatabase(path);
        d.sessions = 1;
        try self.registry.put(common.gpa, try common.gpa.dupe(u8, name), d);
        return d;
    }

    pub fn release(self: *Shared, d: *Database) void {
        self.lock();
        defer self.unlock();
        d.sessions -= 1;
    }

    pub fn create(self: *Shared, name: []const u8, template: ?[]const u8) !void {
        if (!common.validName(name)) return error.InvalidName;
        self.lock();
        defer self.unlock();
        if (try self.exists(name)) return error.Duplicate;
        const path = try self.pathOf(common.gpa, name);
        defer common.gpa.free(path);
        if (template == null or std.mem.eql(u8, template.?, "template0")) {
            const d = try allocDatabase(path);
            c.duckdb_close(&d.handle);
            common.gpa.destroy(d);
        } else {
            const tname = template.?;
            if (!try self.exists(tname)) return error.NoDatabase;
            const tdb = try self.handleLocked(tname);
            var conn: c.duckdb_connection = null;
            if (c.duckdb_connect(tdb.handle, &conn) != c.DuckDBSuccess) return error.OpenFailed;
            defer c.duckdb_disconnect(&conn);
            var a = std.heap.ArenaAllocator.init(common.gpa);
            defer a.deinit();
            const sql = try std.fmt.allocPrintSentinel(a.allocator(), "ATTACH '{s}' AS \"{s}\"; COPY FROM DATABASE \"{s}\" TO \"{s}\"; DETACH \"{s}\";", .{ path, name, tname, name, name }, 0);
            try execOk(conn, sql);
        }
        try execOk(self.catalog, try std.fmt.allocPrintSentinel(common.gpa, "INSERT INTO pg_database SELECT greatest(16384, coalesce(max(oid), 16383) + 1), '{s}' FROM pg_database", .{name}, 0));
    }

    pub fn handleLocked(self: *Shared, name: []const u8) !*Database {
        if (self.registry.get(name)) |d| return d;
        const path = try self.pathOf(common.gpa, name);
        defer common.gpa.free(path);
        const d = try allocDatabase(path);
        try self.registry.put(common.gpa, try common.gpa.dupe(u8, name), d);
        return d;
    }

    pub fn drop(self: *Shared, name: []const u8) !void {
        self.lock();
        defer self.unlock();
        if (std.mem.eql(u8, name, "postgres")) return error.Busy;
        if (!try self.exists(name)) return error.NoDatabase;
        if (self.registry.get(name)) |d| {
            if (d.sessions > 0) return error.Busy;
            c.duckdb_close(&d.handle);
            if (self.registry.fetchRemove(name)) |kv| common.gpa.free(kv.key);
            common.gpa.destroy(d);
        }
        const path = try self.pathOf(common.gpa, name);
        defer common.gpa.free(path);
        std.Io.Dir.cwd().deleteFile(self.io, path) catch {};
        const wal = try std.fmt.allocPrint(common.gpa, "{s}.wal", .{path});
        defer common.gpa.free(wal);
        std.Io.Dir.cwd().deleteFile(self.io, wal) catch {};
        try execOk(self.catalog, try std.fmt.allocPrintSentinel(common.gpa, "DELETE FROM pg_database WHERE datname = '{s}'", .{name}, 0));
    }
};

pub fn allocDatabase(path: []const u8) !*Database {
    const z = try common.gpa.allocSentinel(u8, path.len, 0);
    defer common.gpa.free(z);
    @memcpy(z[0..path.len], path);
    const d = try common.gpa.create(Database);
    errdefer common.gpa.destroy(d);
    if (c.duckdb_open(z.ptr, &d.handle) != c.DuckDBSuccess) return error.OpenFailed;
    d.* = .{ .handle = d.handle, .sessions = 0 };
    return d;
}

pub fn execOk(conn: c.duckdb_connection, sql: []const u8) !void {
    const z = try common.gpa.allocSentinel(u8, sql.len, 0);
    defer common.gpa.free(z);
    @memcpy(z[0..sql.len], sql);
    var res: c.duckdb_result = undefined;
    if (c.duckdb_query(conn, z.ptr, &res) != c.DuckDBSuccess) {
        c.duckdb_destroy_result(&res);
        return error.Catalog;
    }
    c.duckdb_destroy_result(&res);
}

pub fn databaseCommand(a: std.mem.Allocator, out: *std.ArrayList(u8), shared: *Shared, sql: []const u8) !bool {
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
    const name = try common.foldName(a, next);
    if (create) {
        var template: ?[]const u8 = null;
        while (words.next()) |w| {
            if (std.ascii.eqlIgnoreCase(w, "TEMPLATE")) {
                template = try common.foldName(a, words.next() orelse break);
            }
        }
        shared.create(name, template) catch |e| {
            try databaseError(out, e, name);
            return true;
        };
        try wire.commandComplete(out, common.gpa, "CREATE DATABASE");
        return true;
    }
    shared.drop(name) catch |e| {
        if (e == error.NoDatabase and if_exists) {
            try wire.commandComplete(out, common.gpa, "DROP DATABASE");
            return true;
        }
        try databaseError(out, e, name);
        return true;
    };
    try wire.commandComplete(out, common.gpa, "DROP DATABASE");
    return true;
}

pub fn databaseError(out: *std.ArrayList(u8), e: anyerror, name: []const u8) !void {
    var buf: [256]u8 = undefined;
    switch (e) {
        error.NoDatabase => try wire.errorResponse(out, common.gpa, "3D000", try std.fmt.bufPrint(&buf, "database \"{s}\" does not exist", .{name})),
        error.Duplicate => try wire.errorResponse(out, common.gpa, "42P04", try std.fmt.bufPrint(&buf, "database \"{s}\" already exists", .{name})),
        error.Busy => try wire.errorResponse(out, common.gpa, "55006", try std.fmt.bufPrint(&buf, "database \"{s}\" is being accessed by other users", .{name})),
        error.InvalidName => try wire.errorResponse(out, common.gpa, "42602", "invalid database name"),
        else => try wire.errorResponse(out, common.gpa, "58000", "cannot run the database command"),
    }
}

pub fn startupValue(body: []const u8, key: []const u8) ?[]const u8 {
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

pub fn installCompatMacros(conn: c.duckdb_connection) !void {
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_advisory_lock(k) AS NULL");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_advisory_unlock(k) AS true");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_advisory_xact_lock(k) AS NULL");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_advisory_lock_shared(k) AS NULL");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_advisory_unlock_shared(k) AS true");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_advisory_xact_lock_shared(k) AS NULL");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_try_advisory_lock(k) AS true");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_try_advisory_lock_shared(k) AS true");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_try_advisory_xact_lock(k) AS true");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_try_advisory_xact_lock_shared(k) AS true");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_current_snapshot() AS '1:1:'");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_current_xact_id_if_assigned() AS NULL");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_notify(channel, payload) AS NULL");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO to_jsonb(v) AS to_json(v)");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO hashtext(x) AS (hash(x) & 2147483647)::INTEGER");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY VIEW pg_depend AS SELECT CAST(NULL AS BIGINT) AS classid, CAST(NULL AS BIGINT) AS objid, CAST(NULL AS INTEGER) AS objsubid, CAST(NULL AS BIGINT) AS refclassid, CAST(NULL AS BIGINT) AS refobjid, CAST(NULL AS INTEGER) AS refobjsubid, CAST(NULL AS VARCHAR) AS deptype WHERE FALSE");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY VIEW pg_rewrite AS SELECT CAST(NULL AS BIGINT) AS oid, CAST(NULL AS BIGINT) AS ev_class, CAST(NULL AS VARCHAR) AS rulename WHERE FALSE");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY VIEW pg_type AS SELECT * FROM pg_catalog.pg_type UNION ALL BY NAME SELECT CAST(3802 AS BIGINT) AS oid, 'jsonb' AS typname UNION ALL BY NAME SELECT CAST(25 AS BIGINT) AS oid, 'text' AS typname");
    try execOk(conn, "CREATE TABLE IF NOT EXISTS _pg_coltype(child VARCHAR, col VARCHAR, pgtype VARCHAR)");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY VIEW pg_attribute AS SELECT a.* REPLACE (CASE WHEN j.column_name IS NOT NULL THEN CAST(3802 AS BIGINT) WHEN x.col IS NOT NULL THEN CAST(25 AS BIGINT) ELSE a.atttypid END AS atttypid) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid LEFT JOIN (SELECT DISTINCT table_name, column_name FROM duckdb_columns() WHERE data_type = 'JSON') j ON j.table_name = c.relname AND j.column_name = a.attname LEFT JOIN _pg_coltype x ON x.child = c.relname AND x.col = a.attname WHERE NOT starts_with(a.attname, '__pu_')");
    try execOk(conn, "CREATE TABLE IF NOT EXISTS _pg_cname(child VARCHAR, conname VARCHAR, kind VARCHAR, def VARCHAR, expr VARCHAR)");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO pg_get_constraintdef(o) AS NULL");
    try refreshFkCatalog(conn);
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO jsonb_path_query_first(j, p) AS json_extract(j, '$.' || json_keys(j)[1])");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO jsonb_path_query_array(j, p) AS to_json(list_transform(json_keys(j), lambda k: json_extract(j, '$.' || k)))");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO jsonb_build_object(k, v) AS json_object(CAST(k AS VARCHAR), v)");
    try execOk(conn, "CREATE OR REPLACE TEMPORARY MACRO jsonb_typeof(j) AS CASE json_type(j) WHEN 'OBJECT' THEN 'object' WHEN 'ARRAY' THEN 'array' WHEN 'VARCHAR' THEN 'string' WHEN 'BOOLEAN' THEN 'boolean' WHEN 'NULL' THEN 'null' ELSE 'number' END");
}

const fk_catalog_union =
    \\UNION ALL BY NAME
    \\SELECT
    \\  child || '_' || child_col || '_fkey' AS conname,
    \\  'f' AS contype,
    \\  (SELECT oid FROM pg_catalog.pg_class WHERE relname = child LIMIT 1) AS conrelid,
    \\  (SELECT oid FROM pg_catalog.pg_class WHERE relname = parent LIMIT 1) AS confrelid,
    \\  [(SELECT a.attnum FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON a.attrelid = c.oid WHERE c.relname = child AND a.attname = child_col)] AS conkey,
    \\  [(SELECT a.attnum FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON a.attrelid = c.oid WHERE c.relname = parent AND a.attname = parent_col)] AS confkey,
    \\  CASE upper(action) WHEN 'CASCADE' THEN 'c' WHEN 'SET NULL' THEN 'n' WHEN 'SET DEFAULT' THEN 'd' WHEN 'RESTRICT' THEN 'r' ELSE 'a' END AS confdeltype,
    \\  TRUE AS convalidated
    \\FROM _pg_fk
;

const check_catalog_union =
    \\UNION ALL BY NAME
    \\SELECT
    \\  conname,
    \\  kind AS contype,
    \\  CAST(hash(child || '.' || conname) >> 1 AS BIGINT) AS oid,
    \\  (SELECT oid FROM pg_catalog.pg_class WHERE relname = child LIMIT 1) AS conrelid,
    \\  TRUE AS convalidated
    \\FROM _pg_cname
    \\WHERE kind IN ('c', 'u')
;

fn tableCount(al: std.mem.Allocator, conn: c.duckdb_connection, name: []const u8) !usize {
    const n = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT count(*)::varchar FROM duckdb_tables() WHERE table_name = '{s}'", .{name}))) orelse return 0;
    return std.fmt.parseInt(usize, n, 10) catch 0;
}

pub fn refreshFkCatalog(conn: c.duckdb_connection) !void {
    var arena = std.heap.ArenaAllocator.init(common.gpa);
    defer arena.deinit();
    const al = arena.allocator();
    var sql: std.ArrayList(u8) = .empty;
    try sql.appendSlice(al, "CREATE OR REPLACE TEMPORARY VIEW pg_constraint AS SELECT * FROM pg_catalog.pg_constraint ");
    if (try tableCount(al, conn, "_pg_fk") > 0) try sql.appendSlice(al, " " ++ fk_catalog_union);
    if (try tableCount(al, conn, "_pg_cname") > 0) try sql.appendSlice(al, " " ++ check_catalog_union);
    try execOk(conn, try std.fmt.allocPrintSentinel(al, "{s}", .{sql.items}, 0));
    try execOk(conn, "CREATE OR REPLACE TEMPORARY VIEW pg_description AS SELECT CAST(hash(child || '.' || conname) >> 1 AS BIGINT) AS objoid, def AS description FROM _pg_cname WHERE def IS NOT NULL");
}
