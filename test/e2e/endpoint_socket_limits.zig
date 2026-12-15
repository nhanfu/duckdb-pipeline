const std = @import("std");
const cl = @import("../framework/cluster.zig");

fn nameForWorkLen(a: std.mem.Allocator, target: usize) ![]const u8 {
    const tmp = cl.envOr("TMPDIR", "/tmp");
    const pid_digits = (try std.fmt.allocPrint(a, "{d}", .{std.c.getpid()})).len;
    const fixed = tmp.len + "/duck-e2e-".len + "-".len + pid_digits;
    if (target <= fixed) {
        std.debug.print("skipped: TMPDIR is too long for a work directory of {d} bytes\n", .{target});
        return error.SkipZigTest;
    }
    const name = try a.alloc(u8, target - fixed);
    @memset(name, 'n');
    return name;
}

fn shortSockDir(c: *cl.Cluster, a: std.mem.Allocator) ![]const u8 {
    const dir = try std.fmt.allocPrint(a, "/tmp/duck-sock-{d}", .{std.c.getpid()});
    try std.Io.Dir.cwd().createDirPath(c.io, dir);
    return dir;
}

fn hasWarningAbout(log: []const u8, name: []const u8) bool {
    var it = std.mem.splitScalar(u8, log, '\n');
    while (it.next()) |ln| {
        if (std.mem.indexOf(u8, ln, "WARNING") != null and std.mem.indexOf(u8, ln, name) != null) return true;
    }
    return false;
}

fn waitLog(c: *cl.Cluster, needle: []const u8) !bool {
    for (0..30) |_| {
        if (std.mem.indexOf(u8, try c.readLog(), needle) != null) return true;
        c.sleepSec(1);
    }
    return false;
}

fn waitSlot(c: *cl.Cluster, slot: []const u8, timeout_s: usize) !void {
    const sql = try std.fmt.allocPrint(c.gpa, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '{s}'", .{slot});
    for (0..timeout_s) |_| {
        const n = c.psql(c.db_name, sql) catch "";
        if (std.mem.eql(u8, n, "1")) return;
        c.sleepSec(1);
    }
    return cl.fail("replication slot {s} never appeared", .{slot});
}

test "endpoint still works when the database file path is exactly 102 bytes, the largest size the server accepts" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, try nameForWorkLen(a, 85));
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const sock = try c.dbSock(db);
    const db_file_len = sock.len - ".sock".len;
    try cl.expect(db_file_len == 102, "database file path is {d} bytes, want 102", .{db_file_len});
    c.ep = sock;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=orders:appender wtdo=on\n", .{db}));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE orders(id int4 PRIMARY KEY, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE orders");
    try waitSlot(&c, "duck_duck_test", 60);

    const ins = try c.psqlOutcome(db, "INSERT INTO orders VALUES (1, 'written through the endpoint')");
    try cl.expect(ins.ok, "INSERT with a 102-byte database path failed: {s}", .{ins.err});
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM orders"), "1"), "endpoint does not show the written row", .{});
    c.stop();
    try cl.expect(!c.fileExists(sock), "the socket file is still there after Postgres stopped", .{});
    failed = false;
}

test "replication keeps running when the endpoint socket path is too long for the server" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, try nameForWorkLen(a, 100));
    var failed = true;
    defer c.deinit(failed);

    const sock_dir = try shortSockDir(&c, a);
    defer std.Io.Dir.cwd().deleteTree(c.io, sock_dir) catch {};
    c.sock = sock_dir;

    try cl.expect((try c.path("replica.duckdb.sock")).len >= 108, "socket path is only {d} bytes, want at least 108", .{(try c.path("replica.duckdb.sock")).len});
    try c.init_db("duck.tables = 'readings:appender'\nduck.slot = 'duck_duck_test'\nduck.publication = 'duck_duck_test_pub'");
    try c.start();
    c.sleepSec(3);

    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE readings(id int4 PRIMARY KEY, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE readings");
    try waitSlot(&c, "duck_duck_test", 60);
    _ = try c.psql(db, "INSERT INTO readings SELECT g, 'row' FROM generate_series(1, 10) g");
    try c.waitFlush();
    try cl.expect(try waitLog(&c, "SQL endpoint not started: socket path is too long"), "the log does not say why the endpoint was not started", .{});

    failed = false;
}

test "a regular file already at the socket path is not deleted" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_socket_regular_file");
    var failed = true;
    defer c.deinit(failed);

    const sock_file = try c.writeWork("replica.duckdb.sock", "keep-me");
    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    try cl.expect(try waitLog(&c, "a file that is not a socket is at the socket path"), "the endpoint did not report the regular file at the socket path", .{});

    const data = c.readFileAt(sock_file) catch "";
    try cl.expect(std.mem.eql(u8, data, "keep-me"), "the file at the socket path was replaced, its content is now '{s}'", .{data});
    failed = false;
}

test "removed duck.sql_listen and duck.token_file settings are reported in the server log" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_legacy_guc");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'readings:appender'\nduck.sql_listen = '127.0.0.1:9999'\nduck.token_file = '/etc/duck/token'");
    try c.start();
    c.sleepSec(3);

    const log = try c.readLog();
    try cl.expect(hasWarningAbout(log, "duck.sql_listen"), "no WARNING in the log about the removed duck.sql_listen setting", .{});
    try cl.expect(hasWarningAbout(log, "duck.token_file"), "no WARNING in the log about the removed duck.token_file setting", .{});
    failed = false;
}

test "waitListening fails when no socket ever appears" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_wait_timeout");
    var failed = true;
    defer c.deinit(failed);

    const missing = try c.path("never-created.duckdb.sock");
    var timed_out = false;
    c.waitListening(missing, 2) catch {
        timed_out = true;
    };
    try cl.expect(timed_out, "waitListening returned success although nothing listens on {s}", .{missing});
    failed = false;
}

test "waitSlot fails when the replication slot never appears" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_wait_slot");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    var timed_out = false;
    waitSlot(&c, "no_such_slot", 5) catch {
        timed_out = true;
    };
    try cl.expect(timed_out, "waitSlot returned success although the slot does not exist", .{});
    failed = false;
}

fn countLines(log: []const u8, needle: []const u8) usize {
    var n: usize = 0;
    var it = std.mem.splitScalar(u8, log, '\n');
    while (it.next()) |ln| {
        if (std.mem.indexOf(u8, ln, needle) != null) n += 1;
    }
    return n;
}

test "reloading the configuration does not repeat the removed-setting warning" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_guc_reload");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'readings:appender'\nduck.sql_listen = '127.0.0.1:9999'");
    try c.start();
    c.sleepSec(3);
    const before = countLines(try c.readLog(), "duck.sql_listen was removed");
    try cl.expect(before >= 1, "no warning at start for the removed duck.sql_listen setting", .{});

    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(3);
    _ = try c.psql(c.db_name, "SELECT 1");
    c.sleepSec(2);
    const after = countLines(try c.readLog(), "duck.sql_listen was removed");
    try cl.expect(after == before, "reload repeated the warning: {d} lines before, {d} after", .{ before, after });
    failed = false;
}

const probe_script =
    \\import socket, sys
    \\s = socket.socket(socket.AF_UNIX)
    \\s.settimeout(5)
    \\s.connect(sys.argv[1])
    \\try:
    \\    d = s.recv(1)
    \\except OSError:
    \\    d = b""
    \\print("closed" if d == b"" else "got " + repr(d))
;

test "a connection from another OS user is refused by the endpoint" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const id_run = std.process.run(a, std.testing.io, .{ .argv = &.{ "id", "-u", "duckprobe" } }) catch null;
    const probe_uid = if (id_run) |r| std.mem.trim(u8, r.stdout, " \r\n\t") else "";
    if (probe_uid.len == 0) {
        std.debug.print("skipped: create the OS user duckprobe to run this test\n", .{});
        return error.SkipZigTest;
    }

    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_peer_uid");
    var failed = true;
    defer c.deinit(failed);
    const sock_dir = try shortSockDir(&c, a);
    defer std.Io.Dir.cwd().deleteTree(c.io, sock_dir) catch {};

    const db = c.db_name;
    const sock = try std.fmt.allocPrint(a, "{s}/{s}.duckdb.sock", .{ sock_dir, db });
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=orders:appender wtdo=on\n", .{db}));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, sock_dir }));
    try c.start();
    try c.waitListening(sock, 100);
    _ = try c.runOut(&.{ "chmod", "666", sock });

    const owner = try c.runOut(&.{ "python3", "-c", probe_script, sock });
    try cl.expect(std.mem.startsWith(u8, owner, "got "), "the server user could not get the greeting: '{s}'", .{owner});

    const other = try c.runOut(&.{ "sudo", "-n", "-u", "duckprobe", "python3", "-c", probe_script, sock });
    try cl.expect(std.mem.eql(u8, other, "closed"), "a connection from uid {s} got through: '{s}'", .{ probe_uid, other });
    const needle = try std.fmt.allocPrint(a, "refused a connection from uid {s}", .{probe_uid});
    try cl.expect(try waitLog(&c, needle), "the refusal was not logged", .{});
    failed = false;
}

test "a database missing from databases.conf is served by Postgres and never reaches the configured DuckDB" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_stray_db");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=orders:appender wtdo=on\n", .{db}));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'\nduck.database_file = '{s}/{s}.duckdb'", .{ conf, c.work, c.work, db }));
    try c.start();
    const main_sock = try c.dbSock(db);
    try c.waitListening(main_sock, 100);
    c.ep = main_sock;
    _ = try c.psql(db, "CREATE TABLE orders(id int4 PRIMARY KEY, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE orders");
    try waitSlot(&c, try std.fmt.allocPrint(a, "duck_{s}", .{db}), 60);

    _ = try c.psql("postgres", "CREATE DATABASE duck_stray");
    _ = try c.psql("duck_stray", "CREATE TABLE orders(id int4 PRIMARY KEY, note text)");
    const ins = try c.psqlOutcome("duck_stray", "INSERT INTO orders VALUES (1, 'stray row')");
    try cl.expect(ins.ok, "INSERT into the database missing from databases.conf failed: {s}", .{ins.err});
    try cl.expect(std.mem.eql(u8, try c.psql("duck_stray", "SELECT count(*) FROM orders"), "1"), "Postgres does not hold the row written to the stray database", .{});

    const got_count = try c.scalar("SELECT count(*) FROM orders");
    try cl.expect(std.mem.eql(u8, got_count, "0"), "the configured DuckDB holds {s} rows of orders, want 0", .{got_count});
    const stray_sock = try std.fmt.allocPrint(a, "{s}/duck_stray.duckdb.sock", .{c.work});
    try cl.expect(!c.fileExists(stray_sock), "an endpoint socket was created for the database that is not configured", .{});
    failed = false;
}
