const std = @import("std");
const cl = @import("../framework/cluster.zig");

const db_legacy = "duck_legacy";
const part_marker = "ENCMARKPART_7f3q";
const copy_marker = "ENCMARKCOPY_7f3q";
const main_marker = "ENCMARKMAIN_7f3q";
const temp_marker = "ENCMARKTEMP_7f3q";

test "DuckDB files and COPY temp files are encrypted with a per-database key, and plaintext files from before stay readable" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "copy_encryption_at_rest");
    var failed = true;
    defer c.deinit(failed);

    const db = c.db_name;
    const sock_new = try c.dbSock(db);
    const sock_legacy = try c.dbSock(db_legacy);
    c.ep = sock_new;
    const conf = try c.writeWork("databases.conf", try std.fmt.allocPrint(a,
        \\db={s} tables=readings:appender,notes:appender only=on
        \\db={s} tables=kv:appender only=off
        \\partition db={s} name=tests key=test_id file=tests/test_{{key}}.duckdb max-open-files=2 writer=appender
        \\table db={s} name=readings write=partition:tests>appender read=partition:tests
        \\
    , .{ db, db_legacy, db, db }));
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'\nmax_worker_processes = 16", .{ conf, c.work }));

    const legacy_main = try c.path(db_legacy ++ ".duckdb");
    _ = try c.duckdbCli(legacy_main, "CREATE TABLE legacy_t(x VARCHAR); INSERT INTO legacy_t VALUES ('LEGACYMAIN')");
    try cl.expect(try c.fileContains(legacy_main, "LEGACYMAIN"), "control: the plaintext legacy file does not show its marker in raw bytes", .{});

    try c.start();
    _ = try c.psql("postgres", "CREATE DATABASE " ++ db_legacy);
    try c.waitListening(sock_new, 100);

    _ = try c.psql(db, "CREATE TABLE readings(test_id int4 NOT NULL, seq int4 NOT NULL, v float8, note text)");
    _ = try c.psql(db, "CREATE TABLE notes(id int4 PRIMARY KEY, s text)");
    _ = try c.psql(db, try std.fmt.allocPrint(a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE readings, notes", .{db}));
    _ = try c.psql(db_legacy, "CREATE TABLE kv(id int4 PRIMARY KEY, v text)");
    _ = try c.psql(db_legacy, "CREATE PUBLICATION duck_" ++ db_legacy ++ "_pub FOR TABLE kv");
    _ = try c.psql(db_legacy, "INSERT INTO kv VALUES (1, 'LEGACYROW1')");

    var lsn: []const u8 = "";
    for (0..60) |_| {
        lsn = c.scalar("SELECT lsn FROM _meta") catch "";
        if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
        c.sleepSec(1);
    }
    try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});

    const key_new = try c.psql(db, "SELECT k FROM duck.encryption_key");
    try cl.expect(key_new.len == 64, "duck.encryption_key of {s} does not hold one 64-character key", .{db});
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM duck.encryption_key"), "1"), "duck.encryption_key of {s} has more than one row", .{db});

    _ = try c.psql(db, "INSERT INTO readings VALUES (1, 1, 0.5, '" ++ part_marker ++ "'), (2, 1, 1.5, 'plain')");
    _ = try c.psql(db, "INSERT INTO notes VALUES (1, '" ++ main_marker ++ "')");
    const csv = try c.path("src.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT CASE WHEN g <= 20 THEN 1 ELSE 3 END::int4 AS test_id, (100 + g)::int4 AS seq, g * 0.5 AS v, '" ++ copy_marker ++ "' || g AS note FROM generate_series(1, 40) g) TO '{s}' (FORMAT csv)", .{csv}));
    const tag = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM '{s}' (FORMAT csv)", .{csv}));
    try cl.expect(std.mem.eql(u8, tag, "COPY 40"), "CSV COPY tag was '{s}'", .{tag});
    var leftovers: usize = 1;
    for (0..20) |_| {
        leftovers = try c.countWork("duck_copy_*");
        if (leftovers == 0) break;
        c.sleepSec(1);
    }
    try cl.expect(leftovers == 0, "temporary COPY files were left behind: {d}", .{leftovers});

    const snap = try c.path("copy_snap");
    const head_csv = try c.path("head.csv");
    const tail_csv = try c.path("tail.csv");
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT 5::int4, g::int4, g * 0.5, '" ++ temp_marker ++ "' || g FROM generate_series(1, 120000) g) TO '{s}' (FORMAT csv)", .{head_csv}));
    _ = try c.psqlRaw("postgres", try std.fmt.allocPrint(a, "\\copy (SELECT 5::int4, g::int4, g * 0.5, '" ++ temp_marker ++ "' || g FROM generate_series(120001, 120010) g) TO '{s}' (FORMAT csv)", .{tail_csv}));
    const prog = try std.fmt.allocPrint(a, "mkdir -p {s}; cat {s}; sleep 4; cp {s}/duck_copy_*.parquet {s}/ 2>/dev/null; cat {s}", .{ snap, head_csv, c.work, snap, tail_csv });
    const tag_tmp = try c.psqlRaw(db, try std.fmt.allocPrint(a, "\\copy readings (test_id, seq, v, note) FROM PROGRAM '{s}' (FORMAT csv)", .{prog}));
    try cl.expect(std.mem.eql(u8, tag_tmp, "COPY 120010"), "COPY FROM PROGRAM tag was '{s}'", .{tag_tmp});
    const snaps = try c.listDir(snap);
    try cl.expect(snaps.len > 0, "no temporary COPY parquet file was seen while the COPY was running", .{});
    for (snaps) |f| {
        const raw = try c.readFileAt(f);
        try cl.expect(raw.len >= 4, "the temporary COPY file {s} was empty while the COPY was running", .{f});
        try cl.expect(std.mem.eql(u8, raw[0..4], "PARE"), "the temporary COPY file {s} does not start with the encrypted Parquet magic", .{f});
        try cl.expect(std.mem.indexOf(u8, raw, temp_marker) == null, "the temporary COPY file {s} shows marker {s} in plaintext", .{ f, temp_marker });
    }
    try expectScalar(&c, sock_new, "SELECT count(*) FROM readings WHERE test_id = 5", "120010");

    try expectScalar(&c, sock_new, "SELECT count(*), sum(seq) FROM readings WHERE test_id = 1", "21\t2211");
    try expectScalar(&c, sock_new, "SELECT count(*) FROM readings WHERE test_id = 3 AND note LIKE '" ++ copy_marker ++ "%'", "20");
    try expectScalar(&c, sock_new, "SELECT note FROM readings WHERE test_id = 1 AND seq = 1", part_marker);
    try expectScalar(&c, sock_new, "SELECT s FROM notes WHERE id = 1", main_marker);
    const routed = cl.lastLine(try c.psql(db, "SET duck.route_reads = on; SELECT note FROM readings WHERE test_id = 1 AND seq = 1"));
    try cl.expect(std.mem.eql(u8, routed, part_marker), "read through Postgres gave '{s}'", .{routed});

    const txt = try c.writeWork("plain.txt", "READTEXTOK");
    try expectScalar(&c, sock_new, try std.fmt.allocPrint(a, "SELECT content FROM read_text('{s}')", .{txt}), "READTEXTOK");

    try waitSock(&c, sock_legacy, "SELECT v FROM kv WHERE id = 1", "LEGACYROW1");
    try expectScalar(&c, sock_legacy, "SELECT x FROM legacy_t", "LEGACYMAIN");
    const key_legacy = try c.psql(db_legacy, "SELECT k FROM duck.encryption_key");
    try cl.expect(key_legacy.len == 64 and !std.mem.eql(u8, key_legacy, key_new), "each database must have its own key", .{});

    _ = try c.psql("postgres", "CREATE ROLE enc_reader LOGIN");
    const priv = try c.psql(db, "SELECT has_table_privilege('enc_reader', 'duck.encryption_key', 'SELECT')");
    try cl.expect(std.mem.eql(u8, priv, "f"), "a plain role may read duck.encryption_key", .{});
    const public = try c.psql(db, "SELECT count(*) FROM information_schema.role_table_grants WHERE table_schema = 'duck' AND table_name = 'encryption_key' AND grantee = 'PUBLIC'");
    try cl.expect(std.mem.eql(u8, public, "0"), "PUBLIC holds grants on duck.encryption_key", .{});
    const denied = try c.psqlOutcome(db, "SET ROLE enc_reader; SELECT k FROM duck.encryption_key");
    try cl.expect(!denied.ok and std.mem.indexOf(u8, denied.err, "permission denied") != null, "a plain role read duck.encryption_key: {s}", .{denied.err});

    c.stop();

    const main_new = try c.path(try std.fmt.allocPrint(a, "{s}.duckdb", .{db}));
    const part1 = try c.path("tests/test_1.duckdb");
    const part3 = try c.path("tests/test_3.duckdb");
    for ([_][]const u8{ main_new, part1, part3 }) |f| {
        for ([_][]const u8{ part_marker, copy_marker, main_marker }) |m| {
            try cl.expect(!try c.fileContains(f, m), "file {s} shows marker {s} in plaintext", .{ f, m });
        }
        const wal = try std.fmt.allocPrint(a, "{s}.wal", .{f});
        if (c.fileExists(wal)) for ([_][]const u8{ part_marker, copy_marker, main_marker }) |m| {
            try cl.expect(!try c.fileContains(wal, m), "WAL {s} shows marker {s} in plaintext", .{ wal, m });
        };
        const nokey = try c.duckdbCliOutcome(f, "SELECT 1");
        try cl.expect(!nokey.ok and std.mem.indexOf(u8, nokey.err, "encrypted") != null, "file {s} opened without a key: {s}", .{ f, nokey.err });
        const attach = try c.duckdbCliOutcome(":memory:", try std.fmt.allocPrint(a, "ATTACH '{s}' AS f", .{f}));
        try cl.expect(!attach.ok, "ATTACH of {s} without a key succeeded", .{f});
    }
    const wrong = c.duckdbCliKey(part1, key_legacy, "SELECT 1") catch "failed";
    try cl.expect(std.mem.eql(u8, wrong, "failed"), "the key of another database opened {s}", .{part1});
    const with_key = try c.duckdbCliKey(part1, key_new, "SELECT count(*) FROM readings WHERE note = '" ++ part_marker ++ "'");
    try cl.expect(std.mem.eql(u8, with_key, "1"), "the stored key does not read the partition file: {s}", .{with_key});

    const legacy_rows = try c.duckdbCliOutcome(legacy_main, "SELECT string_agg(v, ',' ORDER BY id) FROM kv");
    try cl.expect(legacy_rows.ok and std.mem.eql(u8, legacy_rows.out, "LEGACYROW1"), "legacy main file is not plaintext with the replicated row: {s} {s}", .{ legacy_rows.out, legacy_rows.err });

    const legacy_part = try c.path("tests/test_7.duckdb");
    _ = try c.duckdbCli(legacy_part, try std.fmt.allocPrint(a, "CREATE TABLE _meta(lsn BIGINT); INSERT INTO _meta VALUES ({s}); CREATE TABLE _partition(name VARCHAR, key VARCHAR); INSERT INTO _partition VALUES ('tests', '7'); CREATE TABLE readings(test_id INTEGER NOT NULL, seq INTEGER NOT NULL, v DOUBLE, note VARCHAR); INSERT INTO readings VALUES (7, 1, 0.5, 'LEGACYPART')", .{lsn}));

    try c.restart();
    try c.waitEndpoint("SELECT note FROM readings WHERE test_id = 7 AND seq = 1", "LEGACYPART", 60);
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT k FROM duck.encryption_key"), key_new), "the key changed across a restart", .{});
    try expectScalar(&c, sock_new, "SELECT s FROM notes WHERE id = 1", main_marker);
    _ = try c.psql(db, "INSERT INTO readings VALUES (7, 2, 1.0, 'LEGACYPART2')");
    try expectScalar(&c, sock_new, "SELECT string_agg(note, ',' ORDER BY seq) FROM readings WHERE test_id = 7", "LEGACYPART,LEGACYPART2");
    _ = try c.psql(db_legacy, "INSERT INTO kv VALUES (2, 'LEGACYROW2')");
    try waitSock(&c, sock_legacy, "SELECT count(*) FROM kv", "2");
    try expectScalar(&c, sock_new, "SELECT count(*) FROM readings WHERE test_id = 1", "21");
    c.stop();

    const part7 = try c.duckdbCliOutcome(legacy_part, "SELECT string_agg(note, '|' ORDER BY seq) FROM readings");
    try cl.expect(part7.ok and std.mem.eql(u8, part7.out, "LEGACYPART|LEGACYPART2"), "legacy partition file is not plaintext after a write: {s} {s}", .{ part7.out, part7.err });
    const legacy_after = try c.duckdbCliOutcome(legacy_main, "SELECT string_agg(v, '|' ORDER BY id) FROM kv");
    try cl.expect(legacy_after.ok and std.mem.eql(u8, legacy_after.out, "LEGACYROW1|LEGACYROW2"), "legacy main file is not plaintext after replication: {s} {s}", .{ legacy_after.out, legacy_after.err });
    const log = try c.readLog();
    try cl.expect(std.mem.indexOf(u8, log, key_new) == null and std.mem.indexOf(u8, log, key_legacy) == null, "the Postgres log contains an encryption key", .{});
    failed = false;
}

fn expectScalar(c: *cl.Cluster, port: []const u8, sql: []const u8, want: []const u8) !void {
    const got = try c.queryAt(port, sql);
    const data = cl.Cluster.line(got, 2);
    try cl.expect(std.mem.eql(u8, data, want), "'{s}' gave '{s}', want '{s}'", .{ sql, got, want });
}

fn waitSock(c: *cl.Cluster, port: []const u8, sql: []const u8, want: []const u8) !void {
    var last: []const u8 = "";
    for (0..60) |_| {
        last = c.queryAt(port, sql) catch "";
        if (std.mem.eql(u8, cl.Cluster.line(last, 2), want)) return;
        c.sleepSec(1);
    }
    return cl.fail("socket {s}: '{s}' gave '{s}', want '{s}'", .{ port, sql, last, want });
}
