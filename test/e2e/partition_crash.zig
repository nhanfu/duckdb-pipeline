const std = @import("std");
const cl = @import("../framework/cluster.zig");

const port: u16 = 9607;

test "kill -9 between the partition commit and the main-file commit leaves no duplicate rows after restart" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_crash");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    c.ep_port = port;

    // Build a copy of the extension with the crash hook and load it instead of the default one.
    const include_out = try std.process.run(a, std.testing.io, .{ .argv = &.{ try cl.join(a, c.pg_bin, "pg_config"), "--includedir-server" } });
    const include = std.mem.trim(u8, include_out.stdout, " \r\n\t");
    const hook_dir = try c.path("hook");
    const build = try std.process.run(a, std.testing.io, .{
        .argv = &.{ "zig", "build", "ext", try std.fmt.allocPrint(a, "-Dpg_include={s}", .{include}), "-Dtest_hooks=true", "--prefix", hook_dir },
        .stdout_limit = .limited(1 << 20),
        .stderr_limit = .limited(1 << 20),
    });
    try cl.expect(build.term == .exited and build.term.exited == 0, "cannot build the test-hook extension: {s}", .{build.stderr});
    const hook_lib = try std.fmt.allocPrint(a, "{s}/lib/libduck.so", .{hook_dir});
    try c.removeFile(try c.path("extlib/duck.so"));
    try std.Io.Dir.cwd().symLink(std.testing.io, hook_lib, try c.path("extlib/duck.so"), .{});

    const crash = try c.path("crash");

    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a, "db={s} tables=readings:appender listen=127.0.0.1:{d}\npartition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb\ntable db={s} name=readings write=partition:tests>appender read=partition:tests\n", .{ db, port, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.startWithEnv(try std.fmt.allocPrint(a, "DUCK_TEST_CRASH_AFTER_PARTS={s}", .{crash}));
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings", .{db}));
    for (0..60) |_| {
        const n = try c.psql(db, try std.fmt.allocPrint(a, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'duck_{s}'", .{db}));
        if (std.mem.eql(u8, n, "1")) break;
        c.sleepSec(1);
    }
    _ = try c.psql(db, "INSERT INTO readings SELECT t, s FROM generate_series(1, 3) t, generate_series(1, 10) s");
    try c.waitFlush();

    _ = try c.writeWork("crash", "");
    _ = try c.psql(db, "INSERT INTO readings SELECT t, s FROM generate_series(1, 3) t, generate_series(11, 20) s");
    var hook_ran = false;
    for (0..90) |_| {
        if (!c.fileExists(crash)) {
            hook_ran = true;
            break;
        }
        c.sleepSec(1);
    }
    try cl.expect(hook_ran, "crash hook did not run", .{});
    for (0..60) |_| {
        _ = c.psql(db, "SELECT 1") catch {
            c.sleepSec(1);
            continue;
        };
        break;
    }

    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, "duck: test hook stops the process after partition commit") != null, "log does not show the replicator stopping after partition commit", .{});
    try cl.expect(std.mem.indexOf(u8, log, "was terminated by signal 9") != null, "replicator was not killed with signal 9", .{});
    try c.waitFlush();

    _ = try c.psql(db, "INSERT INTO readings SELECT 2, s FROM generate_series(21, 25) s");
    try c.waitFlush();
    c.stop();

    try expectCount(&c, a, 1, "20");
    try expectCount(&c, a, 3, "20");
    try expectCount(&c, a, 2, "25");
    const dup = try c.duckdbCli(try c.path("tests/test_2.duckdb"), "SELECT count(*) - count(DISTINCT seq) FROM readings");
    try cl.expect(std.mem.eql(u8, dup, "0"), "test 2 has {s} duplicate rows after the crash", .{dup});
    failed = false;
}

fn expectCount(c: *cl.Cluster, a: std.mem.Allocator, t: usize, want: []const u8) !void {
    const file = try c.path(try std.fmt.allocPrint(a, "tests/test_{d}.duckdb", .{t}));
    const got = try c.duckdbCli(file, "SELECT count(*) FROM readings");
    try cl.expect(std.mem.eql(u8, got, want), "test {d} has {s} rows after the crash, want {s}", .{ t, got, want });
}
