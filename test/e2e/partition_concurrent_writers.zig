const std = @import("std");
const cl = @import("../framework/cluster.zig");

const clients = 8;
const per_client = 25;

test "8 concurrent sessions writing and reading a partition table that is only=on on its table line never crash the server and keep every row" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_concurrent_writers");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender only=off
        \\partition db={s} name=parts key=test_id file=parts/p_{{key}}.duckdb max-open-files=3
        \\table db={s} name=readings write=partition:parts>appender read=partition:parts only=on
        \\
    , .{ db, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'\nmax_connections = 100", .{ conf, c.work }));
    try c.start();
    try c.waitListening(c.ep, 100);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int8 NOT NULL, v float8)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings WITH (publish = 'insert')", .{db}));
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});
    _ = try c.psql(db, try std.fmt.allocPrint(a, "ALTER DATABASE {s} SET duck.route_reads = on", .{db}));

    const script = try c.writeWork("bench.sql",
        \\\set k random(1, 6)
        \\\set s random(1, 1000000000)
        \\INSERT INTO readings VALUES (:k, :s, 1);
        \\SELECT count(*) FROM readings WHERE test_id = :k;
        \\INSERT INTO readings VALUES (:k % 6 + 1, :s, 2), (:k, :s, 3);
        \\SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3, 4, 5, 6);
        \\
    );
    const port = try std.fmt.allocPrint(a, "{d}", .{c.pg_port});
    const r = try std.process.run(a, c.io, .{
        .argv = &.{ "timeout", "600", try cl.join(a, c.pg_bin, "pgbench"), "-h", c.sock, "-p", port, "-U", c.user, "-n", "-c", std.fmt.comptimePrint("{d}", .{clients}), "-j", std.fmt.comptimePrint("{d}", .{clients}), "-t", std.fmt.comptimePrint("{d}", .{per_client}), "-f", script, db },
        .stdout_limit = .limited(1 << 20),
        .stderr_limit = .limited(1 << 20),
    });
    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, "terminated by signal") == null, "the server crashed under concurrent partition writes:\n{s}", .{lastLines(log, 12)});
    const bench_ok = switch (r.term) {
        .exited => |code| code == 0,
        else => false,
    };
    try cl.expect(bench_ok, "pgbench failed:\n{s}\n{s}", .{ r.stdout, lastLines(r.stderr, 12) });
    const want = try std.fmt.allocPrint(a, "{d}", .{clients * per_client * 3});
    const got = try c.psql(db, "SELECT count(*) FROM readings WHERE test_id IN (1, 2, 3, 4, 5, 6)");
    try cl.expect(std.mem.eql(u8, got, want), "{s} rows after the load, want {s}", .{ got, want });
    failed = false;
}

fn lastLines(text: []const u8, n: usize) []const u8 {
    var count: usize = 0;
    var i: usize = text.len;
    while (i > 0) : (i -= 1) {
        if (text[i - 1] == '\n') {
            count += 1;
            if (count > n) return text[i..];
        }
    }
    return text;
}
