const std = @import("std");
const cl = @import("../framework/cluster.zig");

const nkeys: usize = 300;
const batch: usize = 3000;

fn expectEp(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    const got = try c.query(sql);
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(got, 2), want), "{s} returned '{s}', want '{s}'", .{ sql[0..@min(sql.len, 120)], got[0..@min(got.len, 400)], want });
}

fn idSum(lo: u64, hi: u64) u64 {
    return (lo + hi) * (hi - lo + 1) / 2;
}

fn expectTotals(c: *cl.Cluster, in_list: []const u8, rows: u64, what: []const u8) !void {
    const a = c.gpa;
    const want = try std.fmt.allocPrint(a, "{d}\t{d}\t{d}", .{ rows, idSum(1, rows), nkeys });
    const sql = try std.fmt.allocPrint(a, "SELECT count(*), sum(id), count(DISTINCT test_id) FROM readings WHERE test_id IN ({s})", .{in_list});
    const got = try c.query(sql);
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(got, 2), want), "{s}: totals over {d} keys were '{s}', want '{s}'", .{ what, nkeys, got[0..@min(got.len, 400)], want });
}

test "partition writes and reads that touch hundreds of keys in one statement work for INSERT, COPY, read_csv and transactions" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_many_keys");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender only=on
        \\partition db={s} name=many key=test_id file=many/test_{{key}}.duckdb max-open-files=4
        \\table db={s} name=readings write=partition:many>appender read=partition:many
        \\
    , .{ db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(id bigint PRIMARY KEY, test_id int4 NOT NULL, v float8)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    var in_list: std.ArrayList(u8) = .empty;
    for (0..nkeys) |k| {
        if (k > 0) try in_list.appendSlice(a, ", ");
        try in_list.print(a, "{d}", .{k});
    }

    const ins = try c.psqlOutcome(db, try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, g % {d}, g * 0.5 FROM generate_series(1, {d}) g", .{ nkeys, batch }));
    try cl.expect(ins.ok and std.mem.eql(u8, ins.out, try std.fmt.allocPrint(a, "INSERT 0 {d}", .{batch})), "INSERT over {d} keys failed: {s}{s}", .{ nkeys, ins.out, ins.err });
    try expectTotals(&c, in_list.items, batch, "after INSERT");

    const csv = try c.path("many.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT g AS id, g % {d} AS test_id, g * 0.5 AS v FROM generate_series({d}, {d}) g) TO '{s}' (FORMAT csv)", .{ nkeys, batch + 1, 2 * batch, csv }));
    const tag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (id, test_id, v) FROM '{s}' (FORMAT csv)", .{csv}));
    try cl.expect(std.mem.eql(u8, tag, try std.fmt.allocPrint(a, "COPY {d}", .{batch})), "COPY over {d} keys gave '{s}'", .{ nkeys, tag });
    try expectTotals(&c, in_list.items, 2 * batch, "after COPY");

    const commit = try c.psqlOutcome(db, try std.fmt.allocPrint(a, "BEGIN; INSERT INTO readings SELECT g, g % {d}, g * 0.5 FROM generate_series({d}, {d}) g; COMMIT;", .{ nkeys, 2 * batch + 1, 3 * batch }));
    try cl.expect(commit.ok, "INSERT over {d} keys inside BEGIN/COMMIT failed: {s}", .{ nkeys, commit.err });
    try expectTotals(&c, in_list.items, 3 * batch, "after BEGIN/COMMIT");

    const rollback = try c.psqlOutcome(db, try std.fmt.allocPrint(a, "BEGIN; INSERT INTO readings SELECT g, g % {d}, g * 0.5 FROM generate_series({d}, {d}) g; ROLLBACK;", .{ nkeys, 3 * batch + 1, 4 * batch }));
    try cl.expect(rollback.ok, "INSERT over {d} keys inside BEGIN/ROLLBACK failed: {s}", .{ nkeys, rollback.err });
    try expectTotals(&c, in_list.items, 3 * batch, "after BEGIN/ROLLBACK");

    const dup_sql = try std.fmt.allocPrint(a, "INSERT INTO readings SELECT g, g % {d}, 0 FROM generate_series({d}, {d}) g UNION ALL SELECT {d}, {d}, 0", .{ nkeys, 3 * batch + 1, 4 * batch, nkeys + nkeys - 1, nkeys - 1 });
    try cl.expect(c.psqlFails(db, dup_sql), "INSERT over {d} keys with a duplicate id in the last key did not fail", .{nkeys});
    try expectTotals(&c, in_list.items, 3 * batch, "after the failed INSERT");

    const csv2 = try c.path("many2.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT g AS id, g % {d} AS test_id, g * 0.5 AS v FROM generate_series({d}, {d}) g) TO '{s}' (FORMAT csv)", .{ nkeys, 3 * batch + 1, 4 * batch, csv2 }));
    const rc = try c.query(try std.fmt.allocPrint(a, "INSERT INTO readings SELECT * FROM read_csv('{s}', header = false, columns = {{'id': 'BIGINT', 'test_id': 'INTEGER', 'v': 'DOUBLE'}})", .{csv2}));
    try cl.expect(std.mem.eql(u8, cl.lastLine(rc), try std.fmt.allocPrint(a, "C INSERT 0 {d}", .{batch})), "INSERT from read_csv over {d} keys gave '{s}'", .{ nkeys, rc });
    try expectTotals(&c, in_list.items, 4 * batch, "after INSERT from read_csv");

    try expectEp(&c, "SELECT count(*), sum(id) FROM readings WHERE test_id = 7", try std.fmt.allocPrint(a, "{d}\t{d}", .{ 4 * batch / nkeys, blk: {
        var s: u64 = 0;
        var g: u64 = 7;
        while (g <= 4 * batch) : (g += nkeys) s += g;
        break :blk s;
    } }));

    const files = try c.listDir(try c.path("many"));
    var n: usize = 0;
    for (files) |f| {
        if (std.mem.endsWith(u8, f, ".duckdb")) n += 1;
    }
    try cl.expect(n == nkeys, "expected {d} partition files, found {d}", .{ nkeys, n });

    failed = false;
}
