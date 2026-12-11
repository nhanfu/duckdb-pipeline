const std = @import("std");
const cl = @import("../framework/cluster.zig");

const port_logged: u16 = 9681;
const port_squat: u16 = 9682;
const db_logged = "duck_keylog";
const db_squat = "duck_squat";
const refusal = "is not owned by the replicator role";

test "the encryption key never reaches the Postgres log and a squatted duck schema gets no key" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "encryption_key_bootstrap");
    var failed = true;
    defer c.deinit(failed);

    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=kv:appender only=off listen=127.0.0.1:{d}
        \\db={s} tables=kv:appender only=off listen=127.0.0.1:{d}
        \\
    , .{ db_logged, port_logged, db_squat, port_squat }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'\nmax_worker_processes = 16", .{ conf, c.work }));
    try c.start();

    _ = try c.psql("postgres", "ALTER SYSTEM SET log_statement = 'all'");
    _ = try c.psql("postgres", "ALTER SYSTEM SET log_min_duration_statement = 0");
    _ = try c.psql("postgres", "ALTER SYSTEM SET log_min_error_statement = 'debug5'");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(1);
    _ = try c.psql("postgres", "SELECT 'LOGPROBE_9x2'");

    _ = try c.psql("postgres", "CREATE DATABASE " ++ db_logged);
    var key: []const u8 = "";
    for (0..60) |_| {
        key = c.psqlQuiet(db_logged, "SELECT k FROM duck.encryption_key") orelse "";
        if (key.len > 0) break;
        c.sleepSec(1);
    }
    try cl.expect(key.len == 64, "{s} did not get a 64-character key", .{db_logged});
    _ = try c.psql(db_logged, "CREATE TABLE kv(id int4 PRIMARY KEY, v text)");
    _ = try c.psql(db_logged, "CREATE PUBLICATION duck_" ++ db_logged ++ "_pub FOR TABLE kv");
    _ = try c.psql(db_logged, "INSERT INTO kv VALUES (1, 'one')");
    var got: []const u8 = "";
    for (0..60) |_| {
        got = cl.Cluster.line(c.queryAt(port_logged, cl.token, "SELECT v FROM kv WHERE id = 1") catch "", 2);
        if (std.mem.eql(u8, got, "one")) break;
        c.sleepSec(1);
    }
    try cl.expect(std.mem.eql(u8, got, "one"), "{s} did not replicate: '{s}'", .{ db_logged, got });

    _ = try c.psql("postgres", "CREATE ROLE squatter LOGIN");
    _ = try c.psql("postgres", "CREATE DATABASE squat_tpl");
    _ = try c.psql("squat_tpl", "CREATE SCHEMA duck AUTHORIZATION squatter");
    _ = try c.psql("squat_tpl", "SET ROLE squatter; CREATE TABLE duck.encryption_key(k text NOT NULL)");
    _ = try c.psql("postgres", "CREATE DATABASE " ++ db_squat ++ " TEMPLATE squat_tpl");

    var refused = false;
    for (0..30) |_| {
        const log = try c.readLog();
        if (std.mem.indexOf(u8, log, refusal) != null) {
            refused = true;
            break;
        }
        c.sleepSec(1);
    }
    try cl.expect(refused, "the worker for {s} did not refuse the squatted schema", .{db_squat});
    c.sleepSec(2);
    const rows = try c.psql(db_squat, "SET ROLE squatter; SELECT count(*) FROM duck.encryption_key");
    try cl.expect(std.mem.eql(u8, cl.lastLine(rows), "0"), "the squatter's table received {s} key rows", .{rows});
    const squat_ep = c.queryAt(port_squat, cl.token, "SELECT 1") catch "unreachable";
    try cl.expect(std.mem.eql(u8, squat_ep, "unreachable"), "the endpoint of {s} started: {s}", .{ db_squat, squat_ep });
    try cl.expect(!c.fileExists(try c.path(db_squat ++ ".duckdb")), "a DuckDB file was created for {s}", .{db_squat});

    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, "LOGPROBE_9x2") != null, "control: log_statement = 'all' did not log the probe statement", .{});
    try cl.expect(std.mem.indexOf(u8, log, key) == null, "the Postgres log contains the encryption key of {s}", .{db_logged});
    try cl.expect(std.mem.indexOf(u8, log, key[0..16]) == null and std.mem.indexOf(u8, log, key[48..64]) == null, "the Postgres log contains part of the encryption key of {s}", .{db_logged});

    _ = try c.psql("postgres", "ALTER SYSTEM RESET log_statement");
    _ = try c.psql("postgres", "ALTER SYSTEM RESET log_min_duration_statement");
    _ = try c.psql("postgres", "ALTER SYSTEM RESET log_min_error_statement");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    failed = false;
}
