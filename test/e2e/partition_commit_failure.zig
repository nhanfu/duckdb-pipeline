const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "a partition file whose commit fails rolls back the files after it, so no later statement commits their rows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_commit_failure");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);
    const db = c.db_name;

    const include_out = try std.process.run(a, std.testing.io, .{ .argv = &.{ try cl.join(a, c.pg_bin, "pg_config"), "--includedir-server" } });
    const include = std.mem.trim(u8, include_out.stdout, " \r\n\t");
    const hook_dir = try c.path("hook");
    const build = try std.process.run(a, std.testing.io, .{
        .argv = &.{ "zig", "build", "ext", try std.fmt.allocPrint(a, "-Dpg_include={s}", .{include}), "-Dtest_hooks=true", "--prefix", hook_dir },
        .stdout_limit = .limited(1 << 20),
        .stderr_limit = .limited(1 << 20),
    });
    try cl.expect(build.term == .exited and build.term.exited == 0, "cannot build the test-hook extension: {s}", .{build.stderr});
    try c.removeFile(try c.path("extlib/duck.so"));
    try std.Io.Dir.cwd().symLink(std.testing.io, try std.fmt.allocPrint(a, "{s}/lib/libduck.so", .{hook_dir}), try c.path("extlib/duck.so"), .{});

    const marker = try c.path("fail_commit");
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender only=on
        \\partition db={s} name=parts key=test_id file=parts/p_{{key}}.duckdb max-open-files=8
        \\table db={s} name=readings write=partition:parts>appender read=partition:parts
        \\
    , .{ db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.startWithEnv(try std.fmt.allocPrint(a, "DUCK_TEST_FAIL_COMMIT={s}", .{marker}));
    try c.waitListening(c.ep, 100);

    _ = try c.psql(db, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    _ = try c.psql(db, "CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    _ = try c.psql(db, "CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (2)");
    _ = try c.psql(db, "CREATE TABLE readings_c PARTITION OF readings FOR VALUES IN (3)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});
    _ = try c.psql(db, try std.fmt.allocPrint(a, "ALTER DATABASE {s} SET duck.route_reads = on", .{db}));
    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0)");

    _ = try c.writeWork("fail_commit", "p_readings_b.duckdb");
    const ins = try c.psqlOutcome(db, "INSERT INTO readings VALUES (10, 1, 1), (11, 2, 1), (12, 3, 1)");
    try cl.expect(!ins.ok and std.mem.indexOf(u8, ins.err, "readings_b") != null, "an INSERT whose commit failed gave: {s}{s}", .{ ins.out, ins.err });
    _ = try c.writeWork("fail_commit", "p_readings_b.duckdb");
    const csv = try c.writeWork("rows.csv", "20,1,2\n21,2,2\n22,3,2\n");
    const copy = try c.psqlOutcome(db, try std.fmt.allocPrint(a, "\\copy readings (id, test_id, v) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    try cl.expect(!copy.ok and std.mem.indexOf(u8, copy.err, "readings_b") != null, "a COPY whose commit failed gave: {s}{s}", .{ copy.out, copy.err });
    try c.removeFile(marker);

    _ = try c.psql(db, "INSERT INTO readings VALUES (4, 3, 0), (5, 2, 0)");
    const got = try c.psql(db, "SELECT string_agg(test_id || ':' || id, ',' ORDER BY test_id, id) FROM readings");
    try cl.expect(std.mem.eql(u8, got, "1:1,1:10,1:20,2:2,2:5,3:3,3:4"), "rows after the failed commits: {s}", .{got});
    failed = false;
}
