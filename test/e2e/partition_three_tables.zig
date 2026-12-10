const std = @import("std");
const cl = @import("../framework/cluster.zig");

const tables = [_][]const u8{ "alpha_t", "beta_t", "gamma_t" };
const key_col = "shard_id";
const part_name = "shards";
const file_stem = "shard";
const keys = [_]i32{ 7, 42, 300 };
const per_key = 10;
const late_rows = 5;

fn wantRows(idx: usize) usize {
    const extra: usize = if (idx == 0) late_rows else 0;
    return per_key + extra;
}

test "three tables bound to one partition write into one DuckDB file per shard_id" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_three_tables");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const port: u16 = 9631;
    c.ep_port = port;

    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=alpha_t:appender,beta_t:appender,gamma_t:appender listen=127.0.0.1:{d}
        \\partition db={s} name={s} key={s} file={s}/{s}_{{key}}.duckdb
        \\table db={s} name=alpha_t write=partition:{s}>appender read=partition:{s}
        \\table db={s} name=beta_t write=partition:{s}>appender read=partition:{s}
        \\table db={s} name=gamma_t write=partition:{s}>appender read=partition:{s}
        \\
    , .{ db, port, db, part_name, key_col, part_name, file_stem, db, part_name, part_name, db, part_name, part_name, db, part_name, part_name }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    for (tables) |t| {
        _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE TABLE {s}(id bigint PRIMARY KEY, {s} int4 NOT NULL, v int4 NOT NULL)", .{ t, key_col }));
    }
    _ = try c.psql(db, "CREATE PUBLICATION duck_duck_test_pub FOR TABLE alpha_t, beta_t, gamma_t WITH (publish = 'insert')");
    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    for (tables, 0..) |t, ti| {
        for (keys) |k| {
            _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO {s} SELECT {d} * 1000000 + {d} * 1000 + g, {d}, g FROM generate_series(1, {d}) g", .{ t, ti + 1, k, k, per_key }));
        }
    }
    for (tables) |t| {
        _ = try c.psql(db, try std.fmt.allocPrint(a, "ALTER TABLE {s} ADD COLUMN note text", .{t}));
        _ = try c.psql(db, try std.fmt.allocPrint(a, "INSERT INTO {s} SELECT 9000000 + g, {d}, g, 'late' FROM generate_series(1, {d}) g", .{ t, keys[0], late_rows }));
    }
    try c.waitFlush();

    for (tables) |t| {
        for (keys, 0..) |k, idx| {
            const want = wantRows(idx);
            const ep = try c.scalar(try std.fmt.allocPrint(a, "SELECT count(*) FROM {s} WHERE {s} = {d}", .{ t, key_col, k }));
            try cl.expect(std.mem.eql(u8, ep, try std.fmt.allocPrint(a, "{d}", .{want})), "endpoint counts {s} rows of {s} {d} in {s}, want {d}", .{ ep, key_col, k, t, want });
            const pg = cl.lastLine(try c.psql(db, try std.fmt.allocPrint(a, "SET duck.route_reads = on; SELECT count(*) FROM {s} WHERE {s} = {d}", .{ t, key_col, k })));
            try cl.expect(std.mem.eql(u8, pg, ep), "Postgres routed read {s} differs from endpoint {s} for {s} {d}", .{ pg, ep, t, k });
        }
    }

    c.stop();
    for (keys, 0..) |k, idx| {
        const file = try c.path(try std.fmt.allocPrint(a, "{s}/{s}_{d}.duckdb", .{ part_name, file_stem, k }));
        try cl.expect(c.fileExists(file), "missing file for {s} {d}", .{ key_col, k });
        const names = try c.duckdbCli(file, "SELECT count(*) FROM information_schema.tables WHERE table_name IN ('alpha_t', 'beta_t', 'gamma_t')");
        try cl.expect(std.mem.eql(u8, names, "3"), "file of {s} {d} holds {s} of the three tables, want 3", .{ key_col, k, names });
        for (tables) |t| {
            const rows = try c.duckdbCli(file, try std.fmt.allocPrint(a, "SELECT count(*) FROM {s}", .{t}));
            try cl.expect(std.mem.eql(u8, rows, try std.fmt.allocPrint(a, "{d}", .{wantRows(idx)})), "file of {s} {d}: {s} has {s} rows, want {d}", .{ key_col, k, t, rows, wantRows(idx) });
            const foreign = try c.duckdbCli(file, try std.fmt.allocPrint(a, "SELECT count(*) FROM {s} WHERE {s} <> {d}", .{ t, key_col, k }));
            try cl.expect(std.mem.eql(u8, foreign, "0"), "file of {s} {d}: {s} holds rows of other keys", .{ key_col, k, t });
            const note = try c.duckdbCli(file, try std.fmt.allocPrint(a, "SELECT count(*) FROM information_schema.columns WHERE table_name = '{s}' AND column_name = 'note'", .{t}));
            try cl.expect(std.mem.eql(u8, note, "1"), "file of {s} {d}: column note missing from {s}", .{ key_col, k, t });
        }
    }
    const main = try c.path(try std.fmt.allocPrint(a, "{s}.duckdb", .{db}));
    for (tables) |t| {
        const rows = try c.duckdbCli(main, try std.fmt.allocPrint(a, "SELECT count(*) FROM {s}", .{t}));
        try cl.expect(std.mem.eql(u8, rows, "0"), "main DuckDB holds {s} partition rows in {s}", .{ rows, t });
    }
    failed = false;
}
