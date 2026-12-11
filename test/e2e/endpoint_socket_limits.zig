const std = @import("std");
const cl = @import("../framework/cluster.zig");

/// Name length that makes the work directory exactly `target` bytes long.
/// Cluster.init builds the work directory as "<TMPDIR>/duck-e2e-<name>-<pid>".
fn nameForWorkLen(a: std.mem.Allocator, target: usize) ![]const u8 {
    const tmp = cl.envOr("TMPDIR", "/tmp");
    const pid_digits = (try std.fmt.allocPrint(a, "{d}", .{std.c.getpid()})).len;
    const fixed = tmp.len + "/duck-e2e-".len + "-".len + pid_digits;
    if (target <= fixed) return error.TargetTooShort;
    const name = try a.alloc(u8, target - fixed);
    @memset(name, 'n');
    return name;
}

/// A short PostgreSQL socket directory, so a long work directory does not break Postgres itself.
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

fn waitSlot(c: *cl.Cluster, slot: []const u8) !void {
    const sql = try std.fmt.allocPrint(c.gpa, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '{s}'", .{slot});
    for (0..60) |_| {
        const n = c.psql(c.db_name, sql) catch "";
        if (std.mem.eql(u8, n, "1")) return;
        c.sleepSec(1);
    }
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
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=orders:appender only=on\n", .{db}));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE orders(id int4 PRIMARY KEY, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE orders");
    try waitSlot(&c, "duck_duck_test");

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
    try waitSlot(&c, "duck_duck_test");
    _ = try c.psql(db, "INSERT INTO readings SELECT g, 'row' FROM generate_series(1, 10) g");
    try c.waitFlush();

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
    c.sleepSec(3);

    const data = c.readFileAt(sock_file) catch "";
    try cl.expect(std.mem.eql(u8, data, "keep-me"), "the file at the socket path was replaced, its content is now '{s}'", .{data});
    failed = false;
}

test "a removed duck.sql_listen setting is reported in the server log" {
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
    failed = false;
}
