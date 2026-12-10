const std = @import("std");
const cl = @import("../framework/cluster.zig");

const port: u16 = 9641;
const sessions = 64;
const pgbench_tx = 20;
const copy_rows = 50;
const inserts_per_session = 3;

const Writer = struct {
    c: cl.Cluster,
    idx: usize,
    csv: []const u8,
    err: ?[]const u8 = null,

    fn main(self: *Writer) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        self.c.gpa = arena.allocator();
        self.run() catch |e| {
            self.err = std.heap.page_allocator.dupe(u8, @errorName(e)) catch "error";
        };
    }

    fn run(self: *Writer) !void {
        const a = self.c.gpa;
        var script: std.ArrayList(u8) = .empty;
        for (0..inserts_per_session) |i| {
            try script.print(a, "INSERT INTO load_t VALUES ({d}, {d}, 'insert');\n", .{ 1_000_000 + self.idx * 100 + i, self.idx });
        }
        try script.print(a, "\\copy load_t (id, client, note) FROM '{s}' (FORMAT csv)\n", .{self.csv});
        try script.print(a, "BEGIN;\nINSERT INTO load_t VALUES ({d}, {d}, 'txn');\nCOPY load_t (id, client, note) FROM STDIN (FORMAT csv);\n{d},{d},txn-copy\n\\.\nCOMMIT;\n", .{ 2_000_000 + self.idx * 2, self.idx, 2_000_000 + self.idx * 2 + 1, self.idx });
        const file = try self.c.writeWork(try std.fmt.allocPrint(a, "writer_{d}.sql", .{self.idx}), script.items);
        const r = try self.c.psqlFileOutcome(self.c.db_name, file);
        if (!r.ok) self.err = try std.heap.page_allocator.dupe(u8, r.err);
    }
};

extern "c" fn mkfifo(path: [*:0]const u8, mode: c_uint) c_int;

const Blocker = struct {
    c: cl.Cluster,
    fifo: []const u8,
    out: []const u8 = "",

    fn main(self: *Blocker) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        self.c.gpa = arena.allocator();
        const sql = std.fmt.allocPrint(self.c.gpa, "SELECT count(*) FROM read_csv('{s}', columns = {{'a': 'INTEGER'}}, header = false, auto_detect = false)", .{self.fifo}) catch return;
        self.out = self.c.query(sql) catch |e| @errorName(e);
    }
};

fn release(fifo: []const u8) !void {
    const z = try std.heap.page_allocator.dupeSentinel(u8, fifo, 0);
    const fd = std.c.open(z, .{ .ACCMODE = .WRONLY });
    if (fd < 0) return error.OpenFifo;
    _ = std.c.write(fd, "7\n", 2);
    _ = std.c.close(fd);
}

test "64 concurrent Postgres sessions writing INSERT and COPY into a duckdb_only database succeed while another endpoint session runs a long query" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "endpoint_concurrent_sessions");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    c.ep_port = port;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=load_t:appender only=on listen=127.0.0.1:{d}
        \\
    , .{ db, port }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'\nmax_connections = 300", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    _ = try c.psql(db, "CREATE TABLE load_t(id bigint, client int4, note text)");
    try c.waitEndpoint("SELECT count(*) FROM load_t", "0", 60);

    var csv: std.ArrayList(u8) = .empty;
    for (0..copy_rows) |i| try csv.print(a, "{d},0,copy\n", .{3_000_000 + i});

    const bench = try c.writeWork("bench.sql",
        \\\set id random(1, 900000)
        \\BEGIN;
        \\INSERT INTO load_t VALUES (:id, :client_id, 'bench');
        \\SELECT count(*) FROM load_t WHERE client = :client_id;
        \\COMMIT;
        \\
    );

    const fifo = try c.path("slow.csv");
    try cl.expect(mkfifo(try a.dupeSentinel(u8, fifo, 0), 0o600) == 0, "cannot create the FIFO", .{});
    var blocker: Blocker = .{ .c = c, .fifo = fifo };
    const blocker_thread = try std.Thread.spawn(.{}, Blocker.main, .{&blocker});
    c.sleepSec(1);

    var writers: [sessions]Writer = undefined;
    var threads: [sessions]std.Thread = undefined;
    for (0..sessions) |i| {
        const f = try c.writeWork(try std.fmt.allocPrint(a, "copy_{d}.csv", .{i}), csv.items);
        writers[i] = .{ .c = c, .idx = i, .csv = f };
    }
    const bench_thread = try std.Thread.spawn(.{}, runBench, .{ &c, bench });
    for (0..sessions) |i| threads[i] = try std.Thread.spawn(.{}, Writer.main, .{&writers[i]});
    for (threads) |t| t.join();
    bench_thread.join();
    try release(fifo);
    blocker_thread.join();
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(blocker.out, 2), "1"), "the long query returned '{s}'", .{blocker.out});

    for (writers) |w| {
        if (w.err) |e| return cl.fail("writer {d} failed: {s}", .{ w.idx, e });
    }
    if (bench_result) |e| return cl.fail("pgbench failed: {s}", .{e});

    const want_copy = sessions * copy_rows;
    const want_insert = sessions * inserts_per_session;
    const want_bench = sessions * pgbench_tx;
    try c.waitEndpoint("SELECT count(*) FROM load_t WHERE note = 'copy'", try std.fmt.allocPrint(a, "{d}", .{want_copy}), 30);
    try c.waitEndpoint("SELECT count(*) FROM load_t WHERE note = 'insert'", try std.fmt.allocPrint(a, "{d}", .{want_insert}), 30);
    try c.waitEndpoint("SELECT count(*) FROM load_t WHERE note IN ('txn', 'txn-copy')", try std.fmt.allocPrint(a, "{d}", .{sessions * 2}), 30);
    try c.waitEndpoint("SELECT count(*) FROM load_t WHERE note = 'bench'", try std.fmt.allocPrint(a, "{d}", .{want_bench}), 30);

    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, "cannot connect to the SQL endpoint") == null, "Postgres log reports endpoint connection failures", .{});

    const hs = try c.query("SELECT 1");
    try cl.expect(std.mem.startsWith(u8, cl.Cluster.line(hs, 2), "1"), "a fresh session after the load returned '{s}'", .{hs});
    failed = false;
}

var bench_result: ?[]const u8 = null;

fn runBench(c: *cl.Cluster, script: []const u8) void {
    const pg_port = std.fmt.allocPrint(std.heap.page_allocator, "{d}", .{c.pg_port}) catch return;
    const tx = std.fmt.allocPrint(std.heap.page_allocator, "{d}", .{pgbench_tx}) catch return;
    const clients = std.fmt.allocPrint(std.heap.page_allocator, "{d}", .{sessions}) catch return;
    const bin = cl.join(std.heap.page_allocator, c.pg_bin, "pgbench") catch return;
    const r = std.process.run(std.heap.page_allocator, c.io, .{
        .argv = &.{ bin, "-h", c.sock, "-p", pg_port, "-U", c.user, "-n", "-c", clients, "-j", "8", "-t", tx, "-f", script, c.db_name },
        .stdout_limit = .limited(1 << 20),
        .stderr_limit = .limited(1 << 20),
    }) catch |e| {
        bench_result = @errorName(e);
        return;
    };
    const ok = switch (r.term) {
        .exited => |code| code == 0,
        else => false,
    };
    if (!ok) bench_result = std.fmt.allocPrint(std.heap.page_allocator, "{s}\n{s}", .{ r.stdout, r.stderr }) catch "pgbench failed";
}
