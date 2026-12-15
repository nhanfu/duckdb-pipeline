//! The worker of one database managed by duck_compat: it opens the database's DuckDB file
//! and serves it on the SQL endpoint (<dir>/db.duckdb.sock) until it is asked to stop.
const std = @import("std");
const c = @import("c");
const duck = @import("duck");
const pgfuncs = @import("pgfuncs.zig");

const partmanager = duck.partmanager;
const sqlendpoint = duck.sqlendpoint;
const os = duck.os;
const dblock = duck.dblock;
const replog = duck.replog;
const wlog = duck.wlog;
const replsrc = duck.replsrc;
const replica = duck.replica;

const gpa = std.heap.c_allocator;

fn log(comptime fmt: []const u8, args: anytype) void {
    std.debug.print("duckpg: " ++ fmt ++ "\n", args);
}

/// What the worker is started with (compat/pg/compat.c, DuckpgWorkerOptions: same layout).
pub const Options = extern struct {
    dir: [*:0]const u8,
    memory_limit: [*:0]const u8,
    should_stop: *const fn () callconv(.c) c_int,
    in_recovery: *const fn () callconv(.c) c_int,
    system_id: u64,
    dboid: u32,
    /// duckpg.log: write the database's commits to a duck log that standbys follow.
    log: i32,
    /// The server was in recovery when the worker started: follow the primary's log.
    standby: i32,
    sync_replicas: i32,
    dbname: [*:0]const u8,
    primary_conninfo: [*:0]const u8,
    sync_timeout_ms: i32,
    /// duckpg.sync_replicas after the last configuration reload.
    sync_replicas_now: *const fn () callconv(.c) c_int,
};

var g_should_stop: ?*const fn () callconv(.c) c_int = null;

fn stopAsked() bool {
    const f = g_should_stop orelse return false;
    return f() != 0;
}

/// The key of the database's duck log: SHA-256 of the cluster's system identifier and the
/// database's oid, so a primary and its standbys (one system identifier) derive the same key
/// and no other cluster does. The log keeps nothing secret from the server; the key only ties
/// it to this database.
fn logKey(o: *const Options) [64]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    var b: [12]u8 = undefined;
    std.mem.writeInt(u64, b[0..8], o.system_id, .little);
    std.mem.writeInt(u32, b[8..12], o.dboid, .little);
    h.update(&b);
    var d: [32]u8 = undefined;
    h.final(&d);
    return std.fmt.bytesToHex(d, .lower);
}

/// Opens <dir>/db.duckdb, starts the endpoint and returns when `should_stop` answers non-zero.
/// With duckpg.log on, a primary writes its commits to the duck log (sqlendpoint g_row_log)
/// and a standby copies a snapshot from the primary, then replays its log
/// (src/common/replica.zig) through the functions of schema duckpg in the primary's
/// database postgres (compat/pg/repl.c).
/// Returns 0 after a clean stop, 1 when the file or the endpoint cannot be opened, or when a
/// standby was promoted or needs a new snapshot (the launcher starts it again).
pub export fn duckpg_worker_run(o: *const Options) c_int {
    const d = std.mem.span(o.dir);
    const path = std.fmt.allocPrint(gpa, "{s}/db.duckdb", .{d}) catch return 1;
    defer gpa.free(path);
    const sock = std.fmt.allocPrint(gpa, "{s}.sock", .{path}) catch return 1;
    defer gpa.free(sock);
    g_should_stop = o.should_stop;
    const logged = o.log != 0;
    const standby = logged and o.standby != 0;
    const key = logKey(o);
    if (logged) {
        replog.settings.log = true;
        replog.settings.standby = standby;
        replog.settings.primary_conninfo = std.mem.span(o.primary_conninfo);
        replog.settings.sync_replicas = @intCast(@max(o.sync_replicas, 0));
        replog.settings.sync_timeout_ms = @intCast(@max(o.sync_timeout_ms, 0));
        // Commits wait for their standbys as Postgres's synchronous_standby_names does.
        replog.settings.sync_strict = true;
        replog.sync_replicas_now = o.sync_replicas_now;
        replog.should_stop = o.should_stop;
        replog.in_recovery = o.in_recovery;
        dblock.init();
    }
    var start: replica.State = .{};
    if (standby) {
        replica.g_rpc = .{
            .snapshot_begin = "SELECT duckpg.snapshot_begin($1)",
            .snapshot_read = "SELECT duckpg.snapshot_read($1, $2, $3::int, $4::bigint, $5::int)",
            .snapshot_end = "SELECT duckpg.snapshot_end($1, $2)::text",
            .log_read = "SELECT duckpg.log_read($1, $2::bigint, $3::int, $4::int, $5::bigint, $6::bigint, $7::bigint, $8)",
            .db = gpa.dupeSentinel(u8, std.mem.span(o.dbname), 0) catch return 1,
        };
        replica.setPrimaryInfo("dbname=postgres");
        start = replica.prepare(path, stopAsked) catch |e| {
            if (e == error.Stopped) return 0;
            log("the standby cannot copy a snapshot of {s} from the primary: {s}", .{ std.mem.span(o.dbname), @errorName(e) });
            return 1;
        };
    }
    var db: c.duckdb_database = null;
    if (!partmanager.openDuck(path, std.mem.span(o.memory_limit), "", false, &db)) {
        log("cannot open {s}", .{path});
        return 1;
    }
    defer c.duckdb_close(&db);
    // A standby's file is the primary's: its metadata tables come with it.
    if (!standby and !prepareMeta(db)) return 1;
    if (!prepareSession(db)) return 1;
    if (logged and !standby) {
        replsrc.init();
        wlog.g_db_path = path;
        replsrc.cleanSnapshots();
        if (!wlog.openPrimary(path, &key)) {
            log("cannot open the duck log of {s}", .{path});
            return 1;
        }
        sqlendpoint.g_row_log = true;
    }
    if (standby) sqlendpoint.g_readonly = true;
    if (!sqlendpoint.start(.{ .path = sock, .db = db, .dir = d })) {
        log("cannot start the SQL endpoint at {s}", .{sock});
        return 1;
    }
    defer sqlendpoint.stop();
    if (standby) {
        const how = replica.run(path, &key, start, stopAsked) catch |e| {
            log("the standby of {s} stopped: {s}", .{ std.mem.span(o.dbname), @errorName(e) });
            return 1;
        };
        return switch (how) {
            .stopped => 0,
            .promoted => blk: {
                log("{s}: promoted; starting again as the primary", .{std.mem.span(o.dbname)});
                break :blk 1;
            },
            .resnapshot => 1,
        };
    }
    while (!stopAsked()) os.sleepMs(100);
    sqlendpoint.drainCommits(3000);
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
