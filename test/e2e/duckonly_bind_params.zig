const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "bind parameters on a DuckDB-only table are written to DuckDB with their values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckonly_bind_params");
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
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE orders(id bigint PRIMARY KEY, amount float8)");
    _ = try c.psql(db, "CREATE TABLE events(id bigint PRIMARY KEY, kind text, n int)");
    try c.waitEndpoint("SELECT count(*) FROM events", "0", 60);
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE orders, events", .{db}));
    c.sleepSec(8);

    const script = try c.writeWork("bind.sql",
        \\INSERT INTO events VALUES ($1, $2, $3) \bind 1 'a' 10 \g
        \\INSERT INTO events VALUES ($1, $2, $3) \bind 2 NULL 20 \g
        \\INSERT INTO events VALUES ($1, $2, $3) \bind 3 'it''s' 30 \g
        \\UPDATE events SET n = $2 WHERE id = $1 \bind 1 99 \g
        \\DELETE FROM events WHERE id = $1 \bind 2 \g
        \\
    );
    _ = try c.psqlFile(db, script);

    try c.waitEndpoint("SELECT count(*) FROM events", "2", 60);
    const dk = try c.scalar("SELECT string_agg(id || ':' || coalesce(kind, 'null') || ':' || n, ',' ORDER BY id) FROM events");
    try cl.expect(std.mem.eql(u8, dk, "1:a:99,3:it's:30"), "DuckDB rows are '{s}'", .{dk});
    const pg = try c.psql(db, "SELECT count(*) FROM events");
    try cl.expect(std.mem.eql(u8, pg, "0"), "Postgres got {s} rows of the DuckDB-only table", .{pg});
    failed = false;
}
