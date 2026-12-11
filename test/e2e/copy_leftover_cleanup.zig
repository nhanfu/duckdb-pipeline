const std = @import("std");
const cl = @import("../framework/cluster.zig");

const p1: u16 = 9661;
const lock_ex: c_int = 2;
const lock_nb: c_int = 4;

extern "c" fn flock(fd: c_int, operation: c_int) c_int;

test "the endpoint removes leftover COPY files at start, keeps files still in use, and a failed COPY leaves no parquet file" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_leftover_cleanup");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    c.ep_port = p1;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=readings:appender only=on listen=127.0.0.1:{d}\npartition db={s} name=tests1 key=test_id file=tests/test_{{key}}.duckdb max-open-files=2 writer=appender\ntable db={s} name=readings write=partition:tests1>appender read=partition:tests1\n", .{ db, p1, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));

    const stale_parquet = try c.writeWork("duck_copy_99999999_0.parquet", "PAR1 leftover");
    const stale_csv = try c.writeWork("duck_copy_99999999.csv", "1,2,3\n");
    const other = try c.writeWork("duck_copy_notes.txt", "not a COPY file");
    const busy = try c.writeWork("duck_copy_1_7.parquet", "PAR1 in use");
    const busy_z = try std.fmt.allocPrintSentinel(a, "{s}", .{busy}, 0);
    const fd = std.c.open(busy_z.ptr, .{ .ACCMODE = .RDONLY });
    try cl.expect(fd >= 0, "cannot open {s}", .{busy});
    try cl.expect(flock(fd, lock_ex | lock_nb) == 0, "cannot lock {s}", .{busy});

    try c.start();
    try c.waitEndpoint("SELECT 1", "1", 60);
    _ = std.c.close(fd);

    try cl.expect(!c.fileExists(stale_parquet), "leftover {s} was not removed at start", .{stale_parquet});
    try cl.expect(!c.fileExists(stale_csv), "leftover {s} was not removed at start", .{stale_csv});
    try cl.expect(c.fileExists(other), "{s} does not match duck_copy_*.parquet or .csv but was removed", .{other});
    try cl.expect(c.fileExists(busy), "{s} is locked by a live COPY but was removed", .{busy});
    try c.removeFile(busy);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v float8, note text)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    var bad: std.ArrayList(u8) = .empty;
    for (1..5001) |g| try bad.print(a, "{d},{d},{d}.5,n{d}\n", .{ 1 + g % 2, g, g, g });
    try bad.appendSlice(a, "1,oops,1.5,bad\n");
    const bad_csv = try c.writeWork("bad.csv", bad.items);
    const out = try c.psqlOutcome(db, try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT csv)", .{bad_csv}));
    try cl.expect(!out.ok, "COPY with a bad row into a partition table succeeded", .{});
    try cl.expect(std.mem.indexOf(u8, out.err, "Could not convert string \"oops\"") != null, "unexpected error text: {s}", .{out.err});
    const left_bad = try c.countWork("duck_copy_*.parquet");
    try cl.expect(left_bad == 0, "{d} temporary parquet files left after a failed COPY", .{left_bad});

    const trunc = try c.path("trunc.bin");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT 1::int4 AS test_id, g::int4 AS seq, g::float8 AS v, 'x' AS note FROM generate_series(1, 100) g) TO '{s}' (FORMAT binary)", .{trunc}));
    const full = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, trunc, a, .limited(1 << 20));
    const cut = try c.writeWork("cut.bin", full[0 .. full.len - 7]);
    const out_cut = try c.psqlOutcome(db, try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT binary)", .{cut}));
    try cl.expect(!out_cut.ok, "truncated binary COPY into a partition table succeeded", .{});
    try cl.expect(std.mem.indexOf(u8, out_cut.err, "truncated") != null, "unexpected error text for a truncated COPY: {s}", .{out_cut.err});
    const left_cut = try c.countWork("duck_copy_*.parquet");
    try cl.expect(left_cut == 0, "{d} temporary parquet files left after a truncated COPY", .{left_cut});

    for ([_][]const u8{ "tests/test_1.duckdb", "tests/test_2.duckdb" }) |f| {
        try cl.expect(!c.fileExists(try c.path(f)), "failed COPY statements created the partition file {s}", .{f});
    }
    failed = false;
}
