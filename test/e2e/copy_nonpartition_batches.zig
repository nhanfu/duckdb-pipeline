const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "COPY into a non-partition DuckDB table streams in batches and is all-or-nothing" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_nonpartition_batches");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    try c.init_db("duck.tables = 'np_t:appender'");
    try c.start();
    _ = try c.psql(db, "CREATE TABLE np_t(id bigint, qty int4, note text)");
    _ = try c.psql(db, "CREATE PUBLICATION duck_ext_pub FOR TABLE np_t");
    try c.waitEndpoint("SELECT count(*) FROM np_t", "0", 60);

    const bin = try c.path("batch_binary.bin");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a,
        "\\copy (SELECT g::bigint AS id, (g % 100)::int4 AS qty, CASE WHEN g % 7 = 0 THEN NULL ELSE 'n' || g END AS note FROM generate_series(1, 25000) g) TO '{s}' (FORMAT binary)", .{bin}));

    const csv_more = try c.path("batch_csv.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a,
        "\\copy (SELECT g + 25000 AS id, (g % 100)::text AS qty, CASE WHEN g % 7 = 0 THEN NULL ELSE 'n' || (g + 25000) END AS note FROM generate_series(1, 25000) g) TO '{s}' (FORMAT csv)", .{csv_more}));

    const bad = try c.path("bad_row.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a,
        "\\copy (SELECT g + 50000 AS id, CASE WHEN g = 15000 THEN 'abc' ELSE (g % 100)::text END AS qty, 'x' AS note FROM generate_series(1, 20000) g) TO '{s}' (FORMAT csv)", .{bad}));

    const good_txn = try c.path("txn_rows.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a,
        "\\copy (SELECT g + 100000 AS id, (g % 100)::text AS qty, 't' AS note FROM generate_series(1, 3000) g) TO '{s}' (FORMAT csv)", .{good_txn}));

    _ = try c.psql("postgres", "ALTER SYSTEM SET duck.duckdb_only = on");
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    c.sleepSec(2);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SHOW duck.duckdb_only"), "on"), "duck.duckdb_only did not turn on", .{});

    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy np_t (id, qty, note) FROM '{s}' (FORMAT binary)", .{bin}));
    try expectState(&c, "25000", "312512500", "3571", "binary COPY of 25000 rows");

    _ = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy np_t (id, qty, note) FROM '{s}' (FORMAT csv)", .{csv_more}));
    try expectState(&c, "50000", "1250025000", "7142", "CSV COPY of 25000 more rows");

    const bad_out = try c.psqlOutcome(db, try std.fmt.allocPrint(a, "\\copy np_t (id, qty, note) FROM '{s}' (FORMAT csv)", .{bad}));
    try cl.expect(!bad_out.ok, "CSV COPY with a bad row at line 15000 succeeded", .{});
    try cl.expect(std.mem.indexOf(u8, bad_out.err, "rejected by DuckDB") != null, "bad row gave no DuckDB error: {s}", .{bad_out.err});
    try expectState(&c, "50000", "1250025000", "7142", "CSV COPY that fails after 14 batches");

    const rollback_script = try c.writeWork("txn_rollback.sql", try std.fmt.allocPrint(a, "BEGIN;\n\\copy np_t (id, qty, note) FROM '{s}' (FORMAT csv)\nROLLBACK;\n", .{good_txn}));
    const rb = try c.psqlFileOutcome(db, rollback_script);
    try cl.expect(rb.ok, "COPY inside a rolled-back transaction failed: {s}", .{rb.err});
    try expectState(&c, "50000", "1250025000", "7142", "COPY rolled back by the client");

    const commit_script = try c.writeWork("txn_commit.sql", try std.fmt.allocPrint(a, "BEGIN;\n\\copy np_t (id, qty, note) FROM '{s}' (FORMAT csv)\nCOMMIT;\n", .{good_txn}));
    const cm = try c.psqlFileOutcome(db, commit_script);
    try cl.expect(cm.ok, "COPY inside a committed transaction failed: {s}", .{cm.err});
    try expectState(&c, "53000", "1554526500", "7142", "COPY committed by the client");

    const data = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, bin, a, .limited(1 << 30));
    const cut = try c.writeWork("truncated.bin", data[0 .. data.len - 5]);
    const tr = try c.psqlOutcome(db, try std.fmt.allocPrint(a, "\\copy np_t (id, qty, note) FROM '{s}' (FORMAT binary)", .{cut}));
    try cl.expect(!tr.ok, "truncated binary COPY succeeded", .{});
    try expectState(&c, "53000", "1554526500", "7142", "truncated binary COPY");

    const left = try c.countPgdata("duck_copy_*");
    try cl.expect(left == 0, "{d} temporary COPY files left", .{left});
    const pg = cl.lastLine(try c.psql(db, "SET duck.route_reads = off; SELECT count(*) FROM np_t"));
    try cl.expect(std.mem.eql(u8, pg, "0"), "Postgres received rows although duckdb_only is on: {s}", .{pg});
    failed = false;
}

fn expectState(c: *cl.Cluster, n: []const u8, sum_id: []const u8, nulls: []const u8, label: []const u8) !void {
    const got_n = try c.scalar("SELECT count(*) FROM np_t");
    try cl.expect(std.mem.eql(u8, got_n, n), "{s}: count {s}, want {s}", .{ label, got_n, n });
    const got_sum = try c.scalar("SELECT sum(id) FROM np_t");
    try cl.expect(std.mem.eql(u8, got_sum, sum_id), "{s}: sum(id) {s}, want {s}", .{ label, got_sum, sum_id });
    const got_nulls = try c.scalar("SELECT count(*) FROM np_t WHERE note IS NULL");
    try cl.expect(std.mem.eql(u8, got_nulls, nulls), "{s}: NULL notes {s}, want {s}", .{ label, got_nulls, nulls });
}
