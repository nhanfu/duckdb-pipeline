//! The worker of one database managed by duck_compat: it opens the database's DuckDB file
//! and serves it on the SQL endpoint (<dir>/db.duckdb.sock) until it is asked to stop.
const std = @import("std");
const c = @import("c");
const duck = @import("duck");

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
    if (!sqlendpoint.start(.{ .path = sock, .db = db, .dir = d })) {
        log("cannot start the SQL endpoint at {s}", .{sock});
        return 1;
    }
    defer sqlendpoint.stop();
    while (should_stop() == 0) os.sleepMs(100);
    checkpoint(db);
    return 0;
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
