const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

const rows = 1_000_000;
const pad = 200;
const max_growth_mb = 120;
const insert_rows = 2_000_000;
const insert_max_growth_mb = 300;

test "a partition read whose result is several times larger than duck.memory_limit streams to the client instead of failing" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_large_read", &.{"readings"});
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;
    try c.appendConf("duck.memory_limit = '64MB'\n");
    c.stop();
    try c.restart();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, pad text) PARTITION BY LIST (test_id)");
    _ = try c.psql(db, "CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    _ = try c.psql(db, "CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (2)");
    try env.ready("readings");
    const limit = cl.Cluster.line(try c.queryAt(try c.dbSock(db), "SELECT current_setting('memory_limit')"), 2);
    try cl.expect(std.mem.startsWith(u8, limit, "61.0 MiB") or std.mem.startsWith(u8, limit, "64.0 MiB"), "the DuckDB memory limit is {s}", .{limit});

    const csv = try c.path("rows.csv");
    {
        var f = try std.Io.Dir.cwd().createFile(c.io, csv, .{});
        defer f.close(c.io);
        var buf: [1 << 16]u8 = undefined;
        var w = f.writer(c.io, &buf);
        const text: [pad]u8 = @splat('x');
        for (0..rows) |i| try w.interface.print("{d},{d},{s}\n", .{ i, i % 2 + 1, &text });
        try w.interface.flush();
    }
    _ = try c.psql(db, try std.fmt.allocPrint(a, "\\copy readings (id, test_id, pad) FROM '{s}' WITH (FORMAT csv)", .{csv}));
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM readings"), std.fmt.comptimePrint("{d}", .{rows})), "the COPY did not load every row", .{});

    const pid = try workerPid(c, a);
    const status = try std.fmt.allocPrint(a, "/proc/{s}/status", .{pid});
    _ = try c.runOut(&.{ "sh", "-c", try std.fmt.allocPrint(a, "echo 5 > /proc/{s}/clear_refs", .{pid}) });
    const before = try peakKb(c, status);
    const out = try c.path("result.txt");
    const port = try std.fmt.allocPrint(a, "{d}", .{c.pg_port});
    const r = try std.process.run(a, c.io, .{
        .argv = &.{ "psql", "-h", c.sock, "-p", port, "-U", c.user, "-d", db, "-At", "-X", "-v", "ON_ERROR_STOP=1", "-o", out, "-c", "SELECT id, test_id, pad FROM readings" },
        .stdout_limit = .limited(1 << 20),
        .stderr_limit = .limited(1 << 20),
    });
    const ok = switch (r.term) {
        .exited => |code| code == 0,
        else => false,
    };
    try cl.expect(ok, "a read of {d} rows of {d} bytes failed: {s}", .{ rows, pad, r.stderr });
    const lines = try c.runOut(&.{ "wc", "-l", out });
    try cl.expect(std.mem.startsWith(u8, lines, std.fmt.comptimePrint("{d} ", .{rows})), "the read returned {s} lines", .{lines});
    const growth_mb = (try peakKb(c, status) - before) / 1024;
    try cl.expect(growth_mb < max_growth_mb, "the worker's peak memory grew by {d} MB while it sent a result of about {d} MB", .{ growth_mb, rows * pad / (1024 * 1024) });
    try c.removeFile(out);
    try c.removeFile(csv);
    env.failed = false;
}

fn peakKb(c: *cl.Cluster, status: []const u8) !u64 {
    const text = try c.runOut(&.{ "cat", status });
    const at = std.mem.indexOf(u8, text, "VmHWM:") orelse return error.NoPeak;
    var it = std.mem.tokenizeAny(u8, text[at + "VmHWM:".len ..], " \t\n");
    return std.fmt.parseInt(u64, it.next() orelse return error.NoPeak, 10);
}

test "an INSERT ... SELECT of a result several times larger than duck.memory_limit streams the rows into the partition files" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_large_insert", &.{"readings"});
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;
    try c.appendConf("duck.memory_limit = '64MB'\n");
    c.stop();
    try c.restart();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE readings(id bigint NOT NULL, test_id int4, pad text) PARTITION BY LIST (test_id)");
    _ = try c.psql(db, "CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    _ = try c.psql(db, "CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (2)");
    try env.ready("readings");

    const pid = try workerPid(c, a);
    const status = try std.fmt.allocPrint(a, "/proc/{s}/status", .{pid});
    _ = try c.runOut(&.{ "sh", "-c", try std.fmt.allocPrint(a, "echo 5 > /proc/{s}/clear_refs", .{pid}) });
    const before = try peakKb(c, status);
    const ins = try c.psqlOutcome(db, std.fmt.comptimePrint("INSERT INTO readings SELECT i, i % 2 + 1, repeat('x', {d}) FROM generate_series(1, {d}) AS g(i)", .{ pad, insert_rows }));
    try cl.expect(ins.ok, "a large INSERT ... SELECT failed: {s}", .{ins.err});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM readings"), std.fmt.comptimePrint("{d}", .{insert_rows})), "the INSERT ... SELECT did not write every row", .{});
    const growth_mb = (try peakKb(c, status) - before) / 1024;
    try cl.expect(growth_mb < insert_max_growth_mb, "the worker's peak memory grew by {d} MB while it wrote about {d} MB", .{ growth_mb, insert_rows * pad / (1024 * 1024) });
    env.failed = false;
}

fn workerPid(c: *cl.Cluster, a: std.mem.Allocator) ![]const u8 {
    const pm_text = try c.readFileAt(try std.fmt.allocPrint(a, "{s}/postmaster.pid", .{c.pgdata}));
    const postmaster = std.mem.trim(u8, pm_text[0 .. std.mem.indexOfScalar(u8, pm_text, '\n') orelse pm_text.len], " \r");
    const pid = std.mem.trim(u8, try c.runOut(&.{ "sh", "-c", try std.fmt.allocPrint(a, "pgrep -P {s} -f 'duck replicator' | head -1", .{postmaster}) }), " \r\n");
    try cl.expect(pid.len > 0, "cannot find the duck replicator worker", .{});
    return pid;
}
