const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "DDL on a DuckDB-only table runs on DuckDB then Postgres, other tables replicate DDL through WAL, and unsupported statements are rejected" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckonly_table_ddl");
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

    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8)");
    _ = try c.psql(db, "CREATE TABLE events(id bigint PRIMARY KEY, kind text)");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events"), "0"), "CREATE TABLE of the DuckDB-only table did not reach DuckDB", .{});
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE orders, events", .{db}));
    try waitSnapshot(&c);
    const errors_before = std.mem.count(u8, try c.readLog(), "stream stopped with error");

    _ = try c.psql(db, "ALTER TABLE events ADD COLUMN n int DEFAULT 7");
    try expectPgColumns(&c, "events", "id,kind,n");
    _ = try c.psql(db, "INSERT INTO events (id, kind) VALUES (1, 'a')");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT n FROM events WHERE id = 1"), "7"), "ALTER TABLE ADD COLUMN did not reach DuckDB", .{});

    _ = try c.psql(db, "CREATE INDEX events_kind ON events(kind)");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM duckdb_indexes() WHERE index_name = 'events_kind'"), "1"), "CREATE INDEX did not reach DuckDB", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM pg_indexes WHERE indexname = 'events_kind'"), "1"), "CREATE INDEX did not run on Postgres", .{});
    _ = try c.psql(db, "DROP INDEX events_kind");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM duckdb_indexes() WHERE index_name = 'events_kind'"), "0"), "DROP INDEX did not reach DuckDB", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM pg_indexes WHERE indexname = 'events_kind'"), "0"), "DROP INDEX did not run on Postgres", .{});

    const bad = try c.psqlOutcome(db, "ALTER TABLE events ADD COLUMN doc tsvector");
    try cl.expect(!bad.ok and std.mem.indexOf(u8, bad.err, "rejected by DuckDB") != null, "DDL DuckDB cannot run was not rejected: {s}", .{bad.err});
    try expectPgColumns(&c, "events", "id,kind,n");

    _ = try c.psql(db, "BEGIN; ALTER TABLE events ADD COLUMN z int; ROLLBACK;");
    try cl.expect(std.mem.startsWith(u8, try c.query("SELECT z FROM events"), "E"), "ROLLBACK did not undo ALTER TABLE on DuckDB", .{});
    try expectPgColumns(&c, "events", "id,kind,n");

    _ = try c.psql(db, "CREATE FUNCTION one() RETURNS int LANGUAGE sql AS 'SELECT 1'");
    _ = try c.psql(db, "DROP FUNCTION one()");
    _ = try c.psql(db, "ALTER TABLE orders ADD COLUMN note text");
    _ = try c.psql(db, "INSERT INTO orders VALUES (1, 1.5, 'x'), (2, 2.5, 'y')");
    try c.waitEndpoint("SELECT note FROM orders WHERE id = 1", "x", 60);

    try rejected(&c, "DROP TABLE events, orders", "DDL cannot change DuckDB-only table \"events\" together with table \"orders\"");
    try rejected(&c, "INSERT INTO events VALUES (1, 'dup', 1) RETURNING id", "rejected by DuckDB");
    try rejected(&c, "WITH x AS (INSERT INTO events VALUES (3, 'c', 1) RETURNING id) INSERT INTO orders SELECT id, 1 FROM x", "cannot write to DuckDB-only table \"events\" and Postgres table \"orders\"");
    try rejected(&c, "INSERT INTO orders SELECT id + 100, 1.0, kind FROM events", "a write to a Postgres table cannot read DuckDB-only table \"events\"");
    try rejected(&c, "TRUNCATE events", "TRUNCATE is not supported for DuckDB-only table \"events\"");
    try rejected(&c, "COPY events TO STDOUT", "COPY TO is not supported for DuckDB-only table \"events\"");
    try rejected(&c, "COPY events FROM '/nonexistent/file.csv' (FORMAT csv)", "COPY into DuckDB-only table \"events\" only supports FROM STDIN");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events"), "1"), "a rejected statement changed the DuckDB-only table", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM orders"), "2"), "a rejected statement changed orders", .{});

    const script = try c.writeWork("copy.sql", "COPY events (id, kind, n) FROM STDIN (FORMAT csv);\n5,e,50\n6,f,60\n\\.\n");
    _ = try c.psqlFile(db, script);
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events WHERE id IN (5, 6)"), "2"), "COPY FROM STDIN did not reach DuckDB", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM events"), "0"), "COPY into the DuckDB-only table wrote to Postgres", .{});

    _ = try c.psql(db, "DROP TABLE events");
    try cl.expect(std.mem.startsWith(u8, try c.query("SELECT count(*) FROM events"), "E"), "DROP TABLE did not reach DuckDB", .{});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'events'"), "0"), "DROP TABLE did not run on Postgres", .{});
    _ = try c.psql(db, "CREATE TABLE events(id bigint PRIMARY KEY, kind text)");
    _ = try c.psql(db, "INSERT INTO events VALUES (1, 'again')");
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT kind FROM events"), "again"), "recreated DuckDB-only table did not take the INSERT", .{});

    _ = try c.psql(db, "INSERT INTO orders VALUES (3, 3.5, 'z')");
    try c.waitEndpoint("SELECT count(*) FROM orders", "3", 60);
    try c.waitFlush();
    try cl.expect(std.mem.count(u8, try c.readLog(), "stream stopped with error") == errors_before, "the replicator stopped with an error after the snapshot", .{});
    c.stop();
    failed = false;
}

fn rejected(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    const err = try c.psqlRejected(c.db_name, sql);
    try cl.expect(std.mem.indexOf(u8, err, want) != null, "[{s}] error '{s}' does not contain '{s}'", .{ sql, std.mem.trim(u8, err, " \r\n"), want });
}

fn expectPgColumns(c: *cl.Cluster, table: []const u8, want: []const u8) !void {
    const got = try c.psql(c.db_name, try std.fmt.allocPrint(c.gpa, "SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = '{s}'", .{table}));
    try cl.expect(std.mem.eql(u8, got, want), "Postgres columns of {s}: '{s}', want '{s}'", .{ table, got, want });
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
