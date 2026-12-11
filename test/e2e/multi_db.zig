const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "two databases each get their own DuckDB file and endpoint, with only=on and only=off side by side" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "multi_db");
    var failed = true;
    defer c.deinit(failed);

    const db_a = c.db_name;
    const db_b = "duck_other";
    const sock_a = try c.dbSock(db_a);
    const sock_b = try c.dbSock(db_b);
    c.ep = sock_a;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=orders:appender only=on\ndb={s} tables=items:appender only=off\n", .{ db_a, db_b }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'\nmax_worker_processes = 16", .{ conf, c.work }));
    try c.start();
    try c.waitListening(sock_a, 100);
    _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s}", .{db_b}));

    _ = try c.psql(db_a, "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8, status text)");
    _ = try c.psql(db_a, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE orders");
    _ = try c.psql(db_a, "INSERT INTO orders SELECT g, g * 1.0, 'new' FROM generate_series(1, 100) g");
    _ = try c.psql(db_b, "CREATE TABLE items(id bigint PRIMARY KEY, name text)");
    _ = try c.psql(db_b, "CREATE PUBLICATION duck_duck_other_pub FOR TABLE items");
    _ = try c.psql(db_b, "INSERT INTO items SELECT g, 'i' || g FROM generate_series(1, 50) g");

    try waitSockCount(&c, sock_a, "SELECT count(*) FROM orders", "100");
    try waitSockCount(&c, sock_b, "SELECT count(*) FROM items", "50");

    const wrong_a = try c.queryAt(sock_a, "SELECT count(*) FROM items");
    try cl.expect(std.mem.startsWith(u8, wrong_a, "E"), "database A file has the table of database B: {s}", .{wrong_a});
    const wrong_b = try c.queryAt(sock_b, "SELECT count(*) FROM orders");
    try cl.expect(std.mem.startsWith(u8, wrong_b, "E"), "database B file has the table of database A: {s}", .{wrong_b});

    const before = cl.lastLine(try c.psql(db_a, "SET duck.route_reads = off; SELECT count(*) FROM orders"));
    _ = try c.psql(db_a, "INSERT INTO orders VALUES (9000001, 1.5, 'api')");
    const after = cl.lastLine(try c.psql(db_a, "SET duck.route_reads = off; SELECT count(*) FROM orders"));
    try cl.expect(std.mem.eql(u8, before, after), "database A (only=on) still wrote to Postgres: {s} -> {s}", .{ before, after });
    try waitSockCount(&c, sock_a, "SELECT count(*) FROM orders", "101");

    _ = try c.psql(db_b, "INSERT INTO items VALUES (9001, 'x')");
    const pg_b = cl.lastLine(try c.psql(db_b, "SET duck.route_reads = off; SELECT count(*) FROM items"));
    try cl.expect(std.mem.eql(u8, pg_b, "51"), "database B (only=off) did not write to Postgres: {s}", .{pg_b});
    try waitSockCount(&c, sock_b, "SELECT count(*) FROM items", "51");
    c.stop();
    failed = false;
}

fn waitSockCount(c: *cl.Cluster, port: []const u8, sql: []const u8, want: []const u8) !void {
    var got: []const u8 = "";
    for (0..60) |_| {
        got = cl.Cluster.line(c.queryAt(port, sql) catch "", 2);
        if (std.mem.eql(u8, got, want)) return;
        c.sleepSec(1);
    }
    return cl.fail("socket {s}: '{s}' = '{s}', want '{s}'", .{ port, sql, got, want });
}
