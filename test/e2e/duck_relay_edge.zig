const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on";
const kv_checksum = "SELECT count(*) || ':' || md5(string_agg(k::text || v, ',' ORDER BY k)) FROM kv";

fn waitSameKv(want_c: *cl.Cluster, got_c: *cl.Cluster, timeout_s: usize) !void {
    var want: []const u8 = "";
    var got: []const u8 = "";
    for (0..timeout_s * 10) |_| {
        want = cl.Cluster.line(want_c.query(kv_checksum) catch "", 2);
        got = cl.Cluster.line(got_c.query(kv_checksum) catch "", 2);
        if (want.len > 0 and std.mem.eql(u8, want, got)) return;
        got_c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("kv differs: source {s}, reader {s}", .{ want, got });
}

fn waitLog(c: *cl.Cluster, needle: []const u8, timeout_s: usize) !void {
    for (0..timeout_s * 10) |_| {
        const log = try c.readLog();
        if (std.mem.indexOf(u8, log, needle) != null) return;
        c.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
    return cl.fail("no \"{s}\" in the log of {s} after {d}s", .{ needle, c.work, timeout_s });
}

fn relayConf(a: std.mem.Allocator, r: *cl.Cluster) ![]const u8 {
    return std.fmt.allocPrint(a, "duck.log_source_conninfo = 'host={s} port={d} user={s} dbname={s}'\n", .{ r.sock, r.pg_port, r.user, r.db_name });
}

fn noSnapshotCopy(c: *cl.Cluster) !void {
    const log = try c.readLog();
    if (std.mem.indexOf(u8, log, "copying a new snapshot") != null) {
        return cl.fail("{s} copied a new snapshot", .{c.work});
    }
}

fn noCrash(c: *cl.Cluster) !void {
    const log = try c.readLog();
    for ([_][]const u8{ "terminated by signal", "PANIC", "was terminated" }) |bad| {
        if (std.mem.indexOf(u8, log, bad) != null) return cl.fail("{s} crashed: found \"{s}\"", .{ c.work, bad });
    }
}

fn primaryWithKv(p: *cl.Cluster) !void {
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
}

test "relay edge: a reader waits for a relay that has not received its snapshot position" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_redge_wait_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_redge_wait_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_redge_wait_s");
    var failed = true;
    defer {
        s.deinit(failed);
        r.deinit(failed);
        p.deinit(failed);
    }
    try primaryWithKv(&p);
    try p.useHookExtension();
    _ = try p.query("INSERT INTO kv SELECT range, 'a' || range FROM range(0, 1000)");
    try r.startStandby(&p, "");
    try r.waitListening(try r.mainSock(), 600);
    try waitSameKv(&p, &r, 120);

    _ = try r.writeWork("replica.duckdb.pause", "");
    sleep(&p, 1000);
    _ = try p.query("INSERT INTO kv SELECT range, 'b' || range FROM range(1000, 2000)");

    // The reader copies from the primary and catches up with it, then moves to the relay that
    // has not received those records yet.
    try s.startStandbyOnPort(&p, p.pg_port + 2, "");
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&p, &s, 120);
    s.stop();
    try s.appendConf(try relayConf(a, &r));
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitLog(&s, "has not received position", 60);

    try r.removeFile(try r.path("replica.duckdb.pause"));
    try waitSameKv(&p, &s, 120);
    try noSnapshotCopy(&s);
    try noCrash(&r);

    s.stop();
    r.stop();
    failed = false;
}

test "relay edge: a relay restarted while a reader reads catches up without a snapshot" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_redge_restart_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_redge_restart_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_redge_restart_s");
    var failed = true;
    defer {
        s.deinit(failed);
        r.deinit(failed);
        p.deinit(failed);
    }
    try primaryWithKv(&p);
    _ = try p.query("INSERT INTO kv SELECT range, 'a' || range FROM range(0, 1000)");
    try r.startStandby(&p, "");
    try r.waitListening(try r.mainSock(), 600);
    try s.startStandbyOnPort(&p, p.pg_port + 2, try relayConf(a, &r));
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&p, &s, 120);

    r.stop();
    _ = try p.query("INSERT INTO kv SELECT range, 'b' || range FROM range(1000, 2000)");
    try r.restart();
    try r.waitListening(try r.mainSock(), 600);
    try waitSameKv(&p, &r, 120);
    _ = try p.query("INSERT INTO kv SELECT range, 'c' || range FROM range(2000, 3000)");
    try waitSameKv(&p, &s, 120);
    try noSnapshotCopy(&s);
    try noCrash(&r);
    try noCrash(&s);

    s.stop();
    r.stop();
    failed = false;
}

test "relay edge: a reader behind the relay's trimmed log copies a snapshot from the primary" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_redge_trim_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_redge_trim_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_redge_trim_s");
    var failed = true;
    defer {
        s.deinit(failed);
        r.deinit(failed);
        p.deinit(failed);
    }
    try primaryWithKv(&p);
    _ = try p.query("INSERT INTO kv SELECT range, 'a' || range FROM range(0, 1000)");
    try r.startStandbyOnPortEnv(&p, p.pg_port + 1, "", "DUCK_TEST_LOG_SEGMENT=65536");
    try r.waitListening(try r.mainSock(), 600);
    try s.startStandbyOnPort(&p, p.pg_port + 2, try relayConf(a, &r));
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&p, &s, 120);

    s.stop();
    // The log keeps statements, not rows: each statement carries its literals, so these big
    // statements make the log grow past the two 64 KB segments that the relay keeps.
    const pad = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
    var i: usize = 0;
    while (i < 20) : (i += 1) {
        var sql: std.ArrayList(u8) = .empty;
        try sql.appendSlice(a, "INSERT INTO kv VALUES ");
        for (0..300) |j| {
            const k = 10_000 + i * 300 + j;
            if (j > 0) try sql.appendSlice(a, ",");
            try sql.print(a, "({d}, '{s}')", .{ k, pad });
        }
        _ = try p.query(sql.items);
    }
    try waitSameKv(&p, &r, 180);

    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitLog(&s, "copying a new snapshot", 120);
    try waitSameKv(&p, &s, 180);
    try noCrash(&s);

    s.stop();
    r.stop();
    failed = false;
}

fn sleep(c: *cl.Cluster, ms: i64) void {
    c.io.sleep(.fromMilliseconds(ms), .awake) catch {};
}

test "relay edge: a reader logs its wait for a relay once, not on every retry" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_redge_spam_p");
    var r = try cl.Cluster.init(a, std.testing.io, "duck_redge_spam_r");
    var s = try cl.Cluster.init(a, std.testing.io, "duck_redge_spam_s");
    var failed = true;
    defer {
        s.deinit(failed);
        r.deinit(failed);
        p.deinit(failed);
    }
    try primaryWithKv(&p);
    try p.useHookExtension();
    _ = try p.query("INSERT INTO kv SELECT range, 'a' || range FROM range(0, 1000)");
    try r.startStandby(&p, "");
    try r.waitListening(try r.mainSock(), 600);
    try waitSameKv(&p, &r, 120);

    _ = try r.writeWork("replica.duckdb.pause", "");
    sleep(&p, 1000);
    _ = try p.query("INSERT INTO kv SELECT range, 'b' || range FROM range(1000, 2000)");

    // The reader copies from the primary and catches up with it, then moves to the relay that
    // has not received those records yet.
    try s.startStandbyOnPort(&p, p.pg_port + 2, "");
    try s.waitListening(try s.mainSock(), 600);
    try waitSameKv(&p, &s, 120);
    s.stop();
    try s.appendConf(try relayConf(a, &r));
    try s.restart();
    try s.waitListening(try s.mainSock(), 600);
    try waitLog(&s, "has not received position", 60);
    sleep(&p, 3000);
    const log = try s.readLog();
    const n = std.mem.count(u8, log, "has not received position");
    try cl.expect(n <= 2, "the reader printed its wait {d} times in 3 s; it should print it once", .{n});

    try r.removeFile(try r.path("replica.duckdb.pause"));
    try waitSameKv(&p, &s, 120);
    try noSnapshotCopy(&s);

    s.stop();
    r.stop();
    failed = false;
}
