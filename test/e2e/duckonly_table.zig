const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "a table with only=on writes to DuckDB only while the other tables of the database keep writing to Postgres and replicating" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckonly_table");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=orders:appender,events:appender only=off
        \\table db={s} name=events only=on
        \\
    , .{ db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    try c.waitListening(c.ep, 100);
    try cl.expect(std.mem.indexOf(u8, try c.readLog(), "table events of db duck_test is DuckDB-only (only=on)") != null, "log does not report events as DuckDB-only", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "off"), "duck.duckdb_only must stay off", .{});

    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8, status text)");
    _ = try c.psql(db, "CREATE TABLE events(id bigint PRIMARY KEY, kind text, n int)");
    try c.waitEndpoint("SELECT count(*) FROM events", "0", 30);
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE orders, events", .{db}));
    try waitSnapshot(&c);

    _ = try c.psql(db, "INSERT INTO events VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events"), "3"), "INSERT into the DuckDB-only table did not reach DuckDB", .{});
    _ = try c.psql(db, "UPDATE events SET n = 99 WHERE id = 2");
    _ = try c.psql(db, "DELETE FROM events WHERE id = 3");
    const dk = try c.scalar("SELECT string_agg(id || ':' || n, ',' ORDER BY id) FROM events");
    try cl.expect(std.mem.eql(u8, dk, "1:10,2:99"), "DuckDB rows after UPDATE and DELETE: '{s}'", .{dk});
    try expectPg(&c, "SELECT count(*) FROM events", "0", "Postgres got rows of the DuckDB-only table");

    _ = try c.psql(db, "INSERT INTO orders SELECT g, g * 1.5, 'new' FROM generate_series(1, 20) g");
    _ = try c.psql(db, "UPDATE orders SET status = 'paid' WHERE id <= 5");
    _ = try c.psql(db, "DELETE FROM orders WHERE id = 20");
    try expectPg(&c, "SELECT count(*) FROM orders", "19", "orders did not write to Postgres");
    try expectPg(&c, "SELECT count(*) FROM orders WHERE status = 'paid'", "5", "orders UPDATE did not write to Postgres");
    try c.waitEndpoint("SELECT count(*) FROM orders", "19", 60);
    try c.waitEndpoint("SELECT count(*) FROM orders WHERE status = 'paid'", "5", 60);

    const via_pg = cl.lastLine(try c.psql(db, "SET duck.route_reads = on; SELECT string_agg(id || ':' || n, ',' ORDER BY id) FROM events"));
    try cl.expect(std.mem.eql(u8, via_pg, "1:10,2:99"), "reading the DuckDB-only table through Postgres returned '{s}'", .{via_pg});
    try c.waitFlush();
    const joined = cl.lastLine(try c.psql(db, "SET duck.route_reads = on; SELECT count(*) FROM events e JOIN orders o ON o.id = e.id"));
    try cl.expect(std.mem.eql(u8, joined, "2"), "join of the DuckDB-only table with a replicated table returned '{s}'", .{joined});
    const plain = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM events"));
    try cl.expect(std.mem.eql(u8, plain, "0"), "duck.route_reads = off must read the Postgres table: '{s}'", .{plain});

    _ = try c.psql(db, "BEGIN; INSERT INTO events VALUES (10, 'rb', 1); INSERT INTO orders VALUES (100, 1, 'rb'); ROLLBACK;");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events WHERE id = 10"), "0"), "ROLLBACK did not undo the DuckDB-only INSERT", .{});
    try expectPg(&c, "SELECT count(*) FROM orders WHERE id = 100", "0", "ROLLBACK did not undo the Postgres INSERT");
    _ = try c.psql(db, "BEGIN; INSERT INTO events VALUES (11, 'cm', 1); INSERT INTO orders VALUES (101, 1, 'cm'); COMMIT;");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events WHERE id = 11"), "1"), "COMMIT did not apply the DuckDB-only INSERT", .{});
    try expectPg(&c, "SELECT count(*) FROM orders WHERE id = 101", "1", "COMMIT did not apply the Postgres INSERT");
    try c.waitEndpoint("SELECT count(*) FROM orders WHERE id = 101", "1", 60);
    try expectPg(&c, "SELECT count(*) FROM events", "0", "Postgres got rows of the DuckDB-only table inside a transaction");

    try c.waitFlush();
    c.stop();
    const file = try std.fmt.allocPrint(a, "{s}/{s}.duckdb", .{ c.work, db });
    const ev = try c.duckdbCli(file, "SELECT string_agg(id || ':' || n, ' ' ORDER BY id) FROM events");
    try cl.expect(std.mem.eql(u8, ev, "1:10 2:99 11:1"), "DuckDB file has events '{s}'", .{ev});
    const ord = try c.duckdbCli(file, "SELECT count(*) FROM orders");
    try cl.expect(std.mem.eql(u8, ord, "20"), "DuckDB file has {s} orders, want 20", .{ord});

    try c.restart();
    try c.waitEndpoint("SELECT count(*) FROM events", "3", 60);
    _ = try c.psql(db, "INSERT INTO events VALUES (12, 'after', 2)");
    _ = try c.psql(db, "INSERT INTO orders VALUES (102, 1, 'after')");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events"), "4"), "DuckDB-only INSERT after restart did not reach DuckDB", .{});
    try c.waitEndpoint("SELECT count(*) FROM orders", "21", 60);
    try expectPg(&c, "SELECT count(*) FROM events", "0", "Postgres got rows of the DuckDB-only table after restart");
    c.stop();
    failed = false;
}

fn waitSnapshot(c: *cl.Cluster) !void {
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) return;
        c.sleepSec(1);
    }
    return cl.fail("replicator did not finish the snapshot (lsn '{s}')", .{lsn});
}

fn expectPg(c: *cl.Cluster, sql: []const u8, want: []const u8, what: []const u8) !void {
    const got = cl.lastLine(try c.psql(c.db_name, try std.fmt.allocPrint(c.gpa, "SET duck.route_reads = off; {s}", .{sql})));
    try cl.expect(std.mem.eql(u8, got, want), "{s}: {s} = '{s}', want '{s}'", .{ what, sql, got, want });
}
