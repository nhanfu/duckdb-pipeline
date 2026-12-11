const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "INSERT, UPDATE and DELETE with RETURNING on a DuckDB-only table return the DuckDB rows to the client" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duckonly_returning");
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
    _ = try c.psql(db, "CREATE TABLE events(id bigserial PRIMARY KEY, kind text, amount numeric(10,2), seen timestamp, ok boolean)");
    try c.waitEndpoint("SELECT count(*) FROM events", "0", 60);
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE orders, events", .{db}));
    c.sleepSec(5);

    const first = dataRows(try c.psql(db, "INSERT INTO events (kind, amount, seen, ok) VALUES ('a', 1.25, timestamp '2026-12-08 01:02:03', true) RETURNING id"));
    try cl.expect(std.mem.eql(u8, first, "1"), "INSERT ... RETURNING id returned '{s}'", .{first});
    const raw = try c.psqlRaw(db, "INSERT INTO events (kind, amount, seen, ok) VALUES ('b', 2.5, NULL, false), ('it''s', NULL, timestamp '2026-12-09 00:00:00', NULL) RETURNING id, kind, amount, seen, ok");
    try cl.expect(std.mem.indexOf(u8, raw, "INSERT 0 2") != null, "INSERT ... RETURNING command tag missing: {s}", .{raw});
    const rows = dataRows(try c.psql(db, "INSERT INTO events (kind) VALUES ('c') RETURNING id, kind, amount IS NULL, ok IS NULL"));
    try cl.expect(std.mem.eql(u8, rows, "4|c|t|t"), "INSERT ... RETURNING columns returned '{s}'", .{rows});
    const star = dataRows(try c.psql(db, "INSERT INTO events VALUES (100, 'd', 9.99, timestamp '2026-12-10 10:00:00', true) RETURNING *"));
    try cl.expect(std.mem.eql(u8, star, "100|d|9.99|2026-12-10 10:00:00|t"), "INSERT ... RETURNING * returned '{s}'", .{star});

    const script = try c.writeWork("bind.sql",
        \\INSERT INTO events (kind, amount) VALUES ($1, $2) RETURNING id, kind \bind 'bound' 0.01 \g
        \\
    );
    const bound = dataRows(try c.psqlFile(db, script));
    try cl.expect(std.mem.eql(u8, bound, "5|bound"), "INSERT ... RETURNING with bind parameters returned '{s}'", .{bound});
    _ = try c.psql(db, "DELETE FROM events WHERE kind = 'bound'");

    const dk = try c.scalar("SELECT string_agg(id || ':' || kind, ',' ORDER BY id) FROM events");
    try cl.expect(std.mem.eql(u8, dk, "1:a,2:b,3:it's,4:c,100:d"), "DuckDB rows after INSERT ... RETURNING: '{s}'", .{dk});

    const upd = dataRows(try c.psql(db, "UPDATE events SET amount = amount * 2 WHERE id IN (1, 2) RETURNING id, amount"));
    try cl.expect(std.mem.eql(u8, upd, "1|2.50\n2|5.00") or std.mem.eql(u8, upd, "2|5.00\n1|2.50"), "UPDATE ... RETURNING returned '{s}'", .{upd});
    const del = dataRows(try c.psql(db, "DELETE FROM events WHERE id = 4 RETURNING kind"));
    try cl.expect(std.mem.eql(u8, del, "c"), "DELETE ... RETURNING returned '{s}'", .{del});
    const none = try c.psqlRaw(db, "DELETE FROM events WHERE id = 999 RETURNING id");
    try cl.expect(std.mem.indexOf(u8, none, "DELETE 0") != null, "DELETE ... RETURNING without rows: {s}", .{none});

    const txn = try c.psql(db, "BEGIN; INSERT INTO events (kind) VALUES ('rb') RETURNING id; ROLLBACK;");
    try cl.expect(std.mem.indexOf(u8, txn, "\n6\nINSERT 0 1\n") != null, "INSERT ... RETURNING inside a transaction returned '{s}'", .{txn});
    try cl.expect(std.mem.eql(u8, try c.scalar("SELECT count(*) FROM events WHERE kind = 'rb'"), "0"), "ROLLBACK did not undo INSERT ... RETURNING", .{});

    const sums = try c.scalar("SELECT count(*) || ':' || sum(amount) FROM events");
    try cl.expect(std.mem.eql(u8, sums, "4:17.49"), "DuckDB contents after RETURNING statements: '{s}'", .{sums});
    const pg = try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM events");
    try cl.expect(std.mem.eql(u8, cl.lastLine(pg), "0"), "Postgres got rows of the DuckDB-only table: {s}", .{pg});
    failed = false;
}

fn dataRows(text: []const u8) []const u8 {
    var end = text.len;
    while (true) {
        const nl = std.mem.lastIndexOfScalar(u8, text[0..end], '\n');
        const last = text[if (nl) |n| n + 1 else 0..end];
        if (!(std.mem.startsWith(u8, last, "INSERT ") or std.mem.startsWith(u8, last, "UPDATE ") or std.mem.startsWith(u8, last, "DELETE "))) break;
        end = nl orelse 0;
        if (end == 0) break;
    }
    return text[0..end];
}
