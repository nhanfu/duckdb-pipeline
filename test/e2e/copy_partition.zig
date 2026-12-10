const std = @import("std");
const cl = @import("../framework/cluster.zig");

const p1: u16 = 9611;

fn pipeRow(a: std.mem.Allocator, s: []const u8) ![]const u8 {
    return std.mem.replaceOwned(u8, a, s, "\t", "|");
}

test "COPY into a partition table routes each test_id to its file, rejects COPY in a transaction, and reads match Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_partition");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    c.ep_port = p1;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=readings:appender only=on listen=127.0.0.1:{d}\npartition db={s} name=tests1 key=test_id file=tests/test_{{key}}.duckdb max-open-files=2 writer=appender\ntable db={s} name=readings write=partition:tests1>appender read=partition:tests1\n", .{ db, p1, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v float8, note text)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 1, 0.5, 'ins'), (2, 1, 1.5, 'ins')");
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id IN (1, 2)", "2");

    const bin = try c.path("src.bin");
    const csv = try c.path("src.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT CASE WHEN g <= 30 THEN 1 ELSE 2 END::int4 AS test_id, (100 + g)::int4 AS seq, (g * 0.5)::float8 AS v, CASE WHEN g = 1 THEN NULL WHEN g = 2 THEN 'o''brien' ELSE 'b' || g END AS note FROM generate_series(1, 50) g) TO '{s}' (FORMAT binary)", .{bin}));
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT CASE WHEN g <= 10 THEN 2 ELSE 3 END::int4 AS test_id, (200 + g)::int4 AS seq, (g * 0.25)::float8 AS v, CASE WHEN g = 1 THEN NULL WHEN g = 2 THEN 'a,b \"c\"' ELSE 'c' || g END AS note FROM generate_series(1, 40) g) TO '{s}' (FORMAT csv, HEADER true)", .{csv}));

    const tag_bin = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT binary)", .{bin}));
    try cl.expect(std.mem.eql(u8, tag_bin, "COPY 50"), "binary COPY tag was '{s}'", .{tag_bin});
    const tag_csv = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT csv, HEADER true)", .{csv}));
    try cl.expect(std.mem.eql(u8, tag_csv, "COPY 40"), "CSV COPY tag was '{s}'", .{tag_csv});

    const script = try c.writeWork("tx_copy.sql", try std.fmt.allocPrint(a, "BEGIN;\n\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT binary)\nCOMMIT;\n", .{bin}));
    const tx = try c.psqlFileOutcome(db, script);
    try cl.expect(!tx.ok, "COPY inside BEGIN into a partition table was not rejected", .{});
    try cl.expect(std.mem.indexOf(u8, tx.err, "partition: ") != null and std.mem.indexOf(u8, tx.err, "BEGIN") != null, "COPY inside BEGIN rejected for the wrong reason: {s}", .{tx.err});

    try expectScalar(&c, "SELECT count(*), sum(seq) FROM readings WHERE test_id = 1", "31\t3466");
    try expectScalar(&c, "SELECT count(*), sum(seq) FROM readings WHERE test_id = 2", "31\t4866");
    try expectScalar(&c, "SELECT count(*), sum(seq) FROM readings WHERE test_id = 3", "30\t6765");
    try expectScalar(&c, "SELECT note FROM readings WHERE test_id = 1 AND seq = 102 LIMIT 1", "o'brien");
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id = 1 AND note IS NULL", "1");
    try expectScalar(&c, "SELECT count(*) FROM readings WHERE test_id = 2 AND note IS NULL", "1");
    try expectScalar(&c, "SELECT note FROM readings WHERE test_id = 2 AND seq = 202", "a,b \"c\"");

    const big = try c.path("big.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT 10 + g % 3 AS test_id, g AS seq, g * 0.5 AS v, 'n' || g AS note FROM generate_series(1, 10000) g) TO '{s}' (FORMAT csv)", .{big}));
    const tag_big = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT csv)", .{big}));
    try cl.expect(std.mem.eql(u8, tag_big, "COPY 10000"), "10000-row CSV COPY tag was '{s}'", .{tag_big});
    const agg = try c.query("SELECT test_id, count(*), sum(seq), sum(v) FROM readings WHERE test_id IN (10, 11, 12) GROUP BY 1 ORDER BY 1");
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(agg, 2), "10\t3333\t16668333\t8334166.5"), "10000-row COPY: test 10 gave '{s}'", .{cl.Cluster.line(agg, 2)});
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(agg, 3), "11\t3334\t16671667\t8335833.5"), "10000-row COPY: test 11 gave '{s}'", .{cl.Cluster.line(agg, 3)});
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(agg, 4), "12\t3333\t16665000\t8332500.0"), "10000-row COPY: test 12 gave '{s}'", .{cl.Cluster.line(agg, 4)});

    const pg_raw = try c.psql(db, "SET duck.route_reads = on; SELECT test_id, count(*), sum(seq), CAST(round(sum(v) * 100) AS bigint) FROM readings WHERE test_id IN (1, 2, 3) GROUP BY 1 ORDER BY 1");
    const pg_rows = std.mem.trimStart(u8, pg_raw, "SET\n");
    const ep = try c.query("SELECT test_id, count(*), sum(seq), CAST(round(sum(v) * 100) AS bigint) FROM readings WHERE test_id IN (1, 2, 3) GROUP BY 1 ORDER BY 1");
    const want_rows = try std.fmt.allocPrint(a, "{s}\n{s}\n{s}", .{
        try pipeRow(a, cl.Cluster.line(ep, 2)),
        try pipeRow(a, cl.Cluster.line(ep, 3)),
        try pipeRow(a, cl.Cluster.line(ep, 4)),
    });
    try cl.expect(std.mem.eql(u8, pg_rows, want_rows), "Postgres and endpoint differ: PG [{s}] endpoint [{s}]", .{ pg_rows, want_rows });

    c.stop();
    const f1 = try c.duckdbCli(try c.path("tests/test_1.duckdb"), "SELECT count(*) FROM readings");
    const f2 = try c.duckdbCli(try c.path("tests/test_2.duckdb"), "SELECT count(*) FROM readings");
    const f3 = try c.duckdbCli(try c.path("tests/test_3.duckdb"), "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, f1, "31"), "file test 1 has {s} rows, want 31", .{f1});
    try cl.expect(std.mem.eql(u8, f2, "31"), "file test 2 has {s} rows, want 31", .{f2});
    try cl.expect(std.mem.eql(u8, f3, "30"), "file test 3 has {s} rows, want 30", .{f3});
    const other = try c.duckdbCli(try c.path("tests/test_2.duckdb"), "SELECT count(*) FROM readings WHERE test_id <> 2");
    try cl.expect(std.mem.eql(u8, other, "0"), "file test 2 holds rows of other tests: {s}", .{other});
    const main = try c.duckdbCli(try c.path(try std.fmt.allocPrint(a, "{s}.duckdb", .{db})), "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, main, "0"), "main DuckDB holds partition rows: {s}", .{main});
    failed = false;
}

fn expectScalar(c: *cl.Cluster, sql: []const u8, want: []const u8) !void {
    const got = try c.query(sql);
    const data = cl.Cluster.line(got, 2);
    try cl.expect(std.mem.eql(u8, data, want), "'{s}' gave '{s}', want '{s}'", .{ sql, data, want });
}
