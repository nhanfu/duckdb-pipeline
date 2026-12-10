const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "serial columns go through DuckDB, including DDL replication and duckdb_only writes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "serial_ddl");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'orders:appender,ledger:appender'");
    try c.start();
    const db = c.db_name;
    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY)");
    _ = try c.psql(db, "CREATE TABLE ledger(id serial PRIMARY KEY, note text, big_id bigserial NOT NULL)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE orders, ledger");
    _ = try c.psql(db, "INSERT INTO ledger(note) SELECT 'a' || g FROM generate_series(1, 5) g");

    const summary = "SELECT count(*) || '|' || sum(id) || '|' || sum(big_id) FROM ledger";
    var pg_v: []const u8 = "";
    var dk_v: []const u8 = "";
    for (0..60) |_| {
        pg_v = try c.psql(db, summary);
        dk_v = cl.Cluster.line(c.query(summary) catch "", 2);
        if (std.mem.eql(u8, pg_v, dk_v)) break;
        c.sleepSec(1);
    }
    try cl.expect(std.mem.eql(u8, pg_v, dk_v), "ledger with serial does not match after DDL replication: postgres={s} duckdb={s}", .{ pg_v, dk_v });

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    _ = try c.psql(db, "CREATE TABLE ledger2(id serial PRIMARY KEY, note text)");
    try c.waitEndpoint("SELECT count(*) FROM duckdb_sequences() WHERE sequence_name = 'ledger2_id_seq'", "1", 60);

    _ = try c.psql(db, "INSERT INTO ledger2(note) VALUES ('x'), ('y')");
    try c.waitEndpoint("SELECT string_agg(id::VARCHAR, ',' ORDER BY id) FROM ledger2", "1,2", 60);
    failed = false;
}
