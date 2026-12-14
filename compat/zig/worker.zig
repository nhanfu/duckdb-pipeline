//! The worker of one database managed by duck_compat: it opens the database's DuckDB file
//! and serves it on the SQL endpoint (<dir>/db.duckdb.sock) until it is asked to stop.
const std = @import("std");
const c = @import("c");
const duck = @import("duck");
const pgfuncs = @import("pgfuncs.zig");

const partmanager = duck.partmanager;
const sqlendpoint = duck.sqlendpoint;
const os = duck.os;

const gpa = std.heap.c_allocator;

fn log(comptime fmt: []const u8, args: anytype) void {
    std.debug.print("duckpg: " ++ fmt ++ "\n", args);
}

/// Opens <dir>/db.duckdb, starts the endpoint and returns when `should_stop` answers non-zero.
/// Returns 0 after a clean stop, 1 when the file or the endpoint cannot be opened.
pub export fn duckpg_worker_run(dir: [*:0]const u8, memory_limit: [*:0]const u8, should_stop: *const fn () callconv(.c) c_int) c_int {
    const d = std.mem.span(dir);
    const path = std.fmt.allocPrint(gpa, "{s}/db.duckdb", .{d}) catch return 1;
    defer gpa.free(path);
    const sock = std.fmt.allocPrint(gpa, "{s}.sock", .{path}) catch return 1;
    defer gpa.free(sock);
    var db: c.duckdb_database = null;
    if (!partmanager.openDuck(path, std.mem.span(memory_limit), "", false, &db)) {
        log("cannot open {s}", .{path});
        return 1;
    }
    defer c.duckdb_close(&db);
    if (!prepareMeta(db)) return 1;
    if (!prepareSession(db)) return 1;
    if (!sqlendpoint.start(.{ .path = sock, .db = db, .dir = d })) {
        log("cannot start the SQL endpoint at {s}", .{sock});
        return 1;
    }
    defer sqlendpoint.stop();
    while (should_stop() == 0) os.sleepMs(100);
    checkpoint(db);
    return 0;
}

/// The tables where backends record which Postgres table and column each DuckDB table and
/// column stands for (compat/pg/schema.c), and which worker start the file was last checked
/// against the Postgres catalog for.
const meta_sql = [_][:0]const u8{
    "CREATE SCHEMA IF NOT EXISTS duckpg_meta",
    "CREATE TABLE IF NOT EXISTS duckpg_meta.tables(relid BIGINT NOT NULL, nspname VARCHAR, relname VARCHAR)",
    "CREATE TABLE IF NOT EXISTS duckpg_meta.columns(relid BIGINT NOT NULL, attnum INTEGER NOT NULL, attname VARCHAR, type VARCHAR NOT NULL, not_null BOOLEAN NOT NULL)",
    "CREATE TABLE IF NOT EXISTS duckpg_meta.state(generation BIGINT NOT NULL)",
    "INSERT INTO duckpg_meta.state SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM duckpg_meta.state)",
};

fn prepareMeta(db: c.duckdb_database) bool {
    var conn: c.duckdb_connection = null;
    if (!partmanager.connectFile(db, &conn)) return false;
    defer c.duckdb_disconnect(&conn);
    for (meta_sql) |sql| {
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(conn, sql.ptr, &r) != c.DuckDBSuccess) {
            const e = c.duckdb_result_error(&r);
            log("cannot prepare the metadata tables: {s}", .{if (e != null) std.mem.span(e) else "unknown error"});
            return false;
        }
    }
    return true;
}

/// Registers the Postgres functions translated queries call (pgfuncs.zig), then closes the
/// database to files of the server: a query that reaches DuckDB cannot read or write any
/// file but the database's own (gap 6.16 of the plan).
fn prepareSession(db: c.duckdb_database) bool {
    var conn: c.duckdb_connection = null;
    if (!partmanager.connectFile(db, &conn)) return false;
    defer c.duckdb_disconnect(&conn);
    if (!pgfuncs.registerAll(conn)) {
        log("cannot register the Postgres functions", .{});
        return false;
    }
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, "SET GLOBAL enable_external_access = false", &r) != c.DuckDBSuccess) {
        const e = c.duckdb_result_error(&r);
        log("cannot turn off external access: {s}", .{if (e != null) std.mem.span(e) else "unknown error"});
        return false;
    }
    return true;
}

/// Writes the WAL into the file before the worker exits, so a copy taken while no worker
/// runs needs no WAL.
fn checkpoint(db: c.duckdb_database) void {
    var conn: c.duckdb_connection = null;
    if (!partmanager.connectFile(db, &conn)) return;
    defer c.duckdb_disconnect(&conn);
    var r: c.duckdb_result = undefined;
    if (c.duckdb_query(conn, "CHECKPOINT", &r) != c.DuckDBSuccess) {
        const e = c.duckdb_result_error(&r);
        log("CHECKPOINT at stop failed: {s}", .{if (e != null) std.mem.span(e) else "unknown error"});
    }
    c.duckdb_destroy_result(&r);
}
