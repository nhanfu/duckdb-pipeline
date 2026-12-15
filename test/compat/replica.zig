//! Replicas of compat databases (P9 of the plan). With `duckpg.log = on` the worker of each
//! managed database writes every committed transaction to a duck log, as the rows it changed
//! (keyed by primary key, or by the whole old row when the table has none), never as the SQL
//! the backend ran. A hot standby (`pg_basebackup -R` with `duckpg.primary_conninfo`) copies
//! a snapshot of the DuckDB file and then applies the log, so its rows match the primary's.
//!
//! Commits wait for `duckpg.sync_replicas` replicas to have them on disk, so a commit that
//! answered survives a crash of the primary and a promotion of the standby. Like Postgres with
//! synchronous_standby_names, a commit keeps waiting while the standby is down or cut off, until
//! the standby has it or `duckpg.sync_replicas` is lowered with a reload. Writes from many
//! sessions run side by side and only their commits take turns.
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");

const db = "odoo_like";

fn primaryConf(a: std.mem.Allocator) ![]const u8 {
    // No standby yet: commits wait for none until startPair raises duckpg.sync_replicas.
    return std.mem.concat(a, u8, &.{ try h.compatConf(a, db), "\nduckpg.log = on\nduckpg.sync_replicas = 0\n" });
}

fn standbyConf(a: std.mem.Allocator, p: *cl.Cluster) ![]const u8 {
    return std.fmt.allocPrint(a, "duckpg.primary_conninfo = 'host={s} port={d} user={s}'\n", .{ p.sock, p.pg_port, p.user });
}

fn startPair(a: std.mem.Allocator, p: *cl.Cluster, s: *cl.Cluster) !void {
    try p.linkCompat();
    try p.init_db(try primaryConf(a));
    try p.start();
    _ = try p.psql("postgres", "CREATE DATABASE " ++ db ++ " TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'");
    _ = try p.psql(db, "CREATE TABLE seed(a int PRIMARY KEY); INSERT INTO seed VALUES (1)");
    try s.linkCompat();
    try s.startStandby(p, try standbyConf(a, p));
    try waitSame(p, s, "SELECT a FROM seed ORDER BY a", 60);
    try setSyncReplicas(p, 1);
}

/// Sets duckpg.sync_replicas with ALTER SYSTEM and a reload, and waits until the worker uses it.
fn setSyncReplicas(c: *cl.Cluster, n: u32) !void {
    _ = try c.psql("postgres", try std.fmt.allocPrint(c.gpa, "ALTER SYSTEM SET duckpg.sync_replicas = {d}", .{n}));
    _ = try c.psql("postgres", "SELECT pg_reload_conf()");
    const want = try std.fmt.allocPrint(c.gpa, "\"sync_replicas\":{d},", .{n});
    var status: []const u8 = "";
    for (0..40) |_| {
        status = try c.psql("postgres", "SELECT duckpg.replication_status('" ++ db ++ "')");
        if (std.mem.indexOf(u8, status, want) != null) return;
        c.io.sleep(.fromMilliseconds(250), .awake) catch {};
    }
    return cl.fail("duckpg.sync_replicas = {d} did not reach the worker after a reload: {s}", .{ n, status });
}

/// Runs `sql` on the primary in the background; the file `out` gets psql's output, then
/// "rc=<exit code>" once psql has its answer.
fn background(a: std.mem.Allocator, p: *cl.Cluster, sql: []const u8, out: []const u8) !void {
    const script = try std.fmt.allocPrint(a,
        \\#!/bin/bash
        \\( '{s}/psql' -X -At -v ON_ERROR_STOP=1 -h '{s}' -p {d} -U '{s}' -d {s} -c "{s}" > '{s}' 2>&1; echo "rc=$?" >> '{s}' ) </dev/null >/dev/null 2>&1 &
        \\
    , .{ p.pg_bin, p.sock, p.pg_port, p.user, db, sql, out, out });
    _ = try p.runOut(&.{ "bash", try p.writeWork("background.sh", script) });
}

/// Waits until the file `f` contains `needle`.
fn waitFile(p: *cl.Cluster, f: []const u8, needle: []const u8, timeout_s: usize) !void {
    for (0..timeout_s * 4) |_| {
        if (p.fileExists(f) and try p.fileContains(f, needle)) return;
        p.io.sleep(.fromMilliseconds(250), .awake) catch {};
    }
    const got = if (p.fileExists(f)) try p.readFileAt(f) else "(no file)";
    return cl.fail("{s} still lacks {s}: {s}", .{ f, needle, got });
}

/// Waits until `sql` prints the same thing on the standby as on the primary.
fn waitSame(p: *cl.Cluster, s: *cl.Cluster, sql: []const u8, timeout_s: usize) !void {
    // psqlOutcome prints headers and a row count, so both sides go through it.
    const w = try p.psqlOutcome(db, sql);
    if (!w.ok) return cl.fail("the primary refused {s}: {s}", .{ sql, w.err });
    const want = w.out;
    var got: []const u8 = "";
    for (0..timeout_s * 4) |_| {
        const o = try s.psqlOutcome(db, sql);
        got = if (o.ok) o.out else o.err;
        if (o.ok and std.mem.eql(u8, o.out, want)) return;
        s.io.sleep(.fromMilliseconds(250), .awake) catch {};
    }
    return cl.fail("the standby does not match the primary for {s}\n--- primary\n{s}\n--- standby\n{s}", .{ sql, want, got });
}

/// One row per table: its name, its row count and an md5 of its rows in order.
fn checksumSql(a: std.mem.Allocator, tables: []const []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (tables, 0..) |t, i| {
        if (i > 0) try out.appendSlice(a, " UNION ALL ");
        try out.print(a, "SELECT '{s}', count(*), md5(coalesce(string_agg(x::text, '|' ORDER BY x::text), '')) FROM {s} x", .{ t, t });
    }
    return out.items;
}

const writes_sql =
    \\SET TimeZone = 'UTC';
    \\CREATE TABLE t(id int PRIMARY KEY, v text, n numeric, d date, ts timestamptz, j jsonb, arr int[]);
    \\CREATE TABLE nopk(a int, b text, m numeric);
    \\CREATE TABLE two(k1 int, k2 text, v int, PRIMARY KEY (k1, k2));
    \\CREATE TABLE parent(id int PRIMARY KEY);
    \\CREATE TABLE child(id int PRIMARY KEY, p int REFERENCES parent ON DELETE CASCADE ON UPDATE CASCADE);
    \\CREATE TABLE tr(a int);
    \\CREATE TABLE dropped(a int);
    \\INSERT INTO t SELECT g, 'v' || g, g * 1.5, DATE '2024-01-01' + g, TIMESTAMPTZ '2024-01-01 00:00+00' + g * INTERVAL '1 hour',
    \\  jsonb_build_object('g', g), ARRAY[g, NULL, g + 1] FROM generate_series(1, 300) g;
    \\UPDATE t SET v = v || 'x', n = n * 2 WHERE id % 3 = 0;
    \\UPDATE t SET id = id + 1000 WHERE id > 290;
    \\DELETE FROM t WHERE id % 7 = 0;
    \\INSERT INTO t(id, v) VALUES (5, 'dup') ON CONFLICT (id) DO UPDATE SET v = 'conflict ' || excluded.v;
    \\INSERT INTO t(id, v) VALUES (7, 'new 7') ON CONFLICT (id) DO NOTHING;
    \\INSERT INTO t(id, v) VALUES (8, 'not new') ON CONFLICT (id) DO NOTHING;
    \\INSERT INTO nopk VALUES (1, 'a', 1.10), (1, 'a', 1.10), (2, 'b', NULL), (1, 'a', 1.1), (NULL, NULL, 3);
    \\UPDATE nopk SET b = 'c' WHERE a = 1 AND m = 1.10;
    \\UPDATE nopk SET m = 4 WHERE a IS NULL;
    \\DELETE FROM nopk WHERE a = 2;
    \\INSERT INTO two VALUES (1, 'a', 1), (1, 'b', 2), (2, 'a', 3);
    \\UPDATE two SET v = v * 10 WHERE k2 = 'a';
    \\UPDATE two SET k2 = 'z' WHERE k1 = 1 AND k2 = 'b';
    \\DELETE FROM two WHERE k1 = 2;
    \\COPY t(id, v, n) FROM STDIN (FORMAT csv);
    \\5000,copied,1.25
    \\5001,copied too,
    \\\.
    \\BEGIN;
    \\INSERT INTO t(id, v) VALUES (6000, 'kept');
    \\SAVEPOINT s;
    \\UPDATE t SET v = 'rolled back' WHERE id < 100;
    \\DELETE FROM t WHERE id < 50;
    \\ROLLBACK TO s;
    \\INSERT INTO t(id, v) VALUES (6001, 'kept too');
    \\COMMIT;
    \\BEGIN;
    \\INSERT INTO t(id, v) VALUES (6002, 'never');
    \\ROLLBACK;
    \\INSERT INTO parent SELECT generate_series(1, 10);
    \\INSERT INTO child SELECT g, g FROM generate_series(1, 10) g;
    \\DELETE FROM parent WHERE id <= 3;
    \\UPDATE parent SET id = 100 WHERE id = 10;
    \\INSERT INTO tr VALUES (1), (2);
    \\TRUNCATE tr;
    \\INSERT INTO tr VALUES (3);
    \\INSERT INTO dropped VALUES (1);
    \\DROP TABLE dropped;
    \\ALTER TABLE t ADD COLUMN extra int DEFAULT 42;
    \\ALTER TABLE nopk ADD COLUMN extra text DEFAULT 'e';
    \\ALTER TABLE t ALTER COLUMN n TYPE numeric(12,3);
    \\ALTER TABLE t DROP COLUMN arr;
    \\CREATE TABLE ctas AS SELECT id, v FROM t WHERE id < 50;
    \\
;

const all_tables = [_][]const u8{ "t", "nopk", "two", "parent", "child", "tr", "ctas" };

test "with duckpg.log on, a standby gets every kind of write and refuses writes of its own" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "compat_repl_p");
    var s = try cl.Cluster.init(a, std.testing.io, "compat_repl_s");
    var failed = true;
    defer p.deinit(failed);
    defer s.deinit(failed);
    try startPair(a, &p, &s);

    _ = try p.psqlFile(db, try p.writeWork("writes.sql", writes_sql));
    try waitSame(&p, &s, try checksumSql(a, &all_tables), 60);
    const dropped = try s.psqlOutcome(db, "SELECT count(*) FROM dropped");
    try cl.expect(!dropped.ok, "the standby still has the dropped table", .{});

    // A standby takes no writes: neither through Postgres nor on the worker's socket.
    try cl.expect(s.psqlFails(db, "INSERT INTO tr VALUES (9)"), "the standby took an INSERT", .{});
    const ssock = try h.dbSock(&s, db);
    try s.waitListening(ssock, 150);
    const sw = try s.queryAt(ssock, "CREATE TABLE zz(a INTEGER)");
    try cl.expect(std.mem.indexOf(u8, sw, "E ") != null, "the standby's worker took a write on its socket: {s}", .{sw});

    // With the log on, the primary's worker takes no write that bypasses the log either.
    const psock = try h.dbSock(&p, db);
    const pw = try p.queryAt(psock, "CREATE TABLE zz(a INTEGER)");
    try cl.expect(std.mem.indexOf(u8, pw, "E ") != null, "the primary's worker took a write on its socket outside the log: {s}", .{pw});

    // Reads on the standby work inside a transaction too.
    const rr = try s.psqlOutcome(db, "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t; SELECT count(*) FROM child; COMMIT;");
    try cl.expect(rr.ok, "a read transaction on the standby failed: {s}", .{rr.err});

    // More writes after the first batch still reach it.
    _ = try p.psql(db, "UPDATE t SET v = 'after' WHERE id = 1; INSERT INTO tr VALUES (4)");
    try waitSame(&p, &s, try checksumSql(a, &all_tables), 60);
    failed = false;
}

test "like Postgres, a commit waits for its standby while the standby is down, until the standby is back or duckpg.sync_replicas is lowered" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "compat_repl_wp");
    var s = try cl.Cluster.init(a, std.testing.io, "compat_repl_ws");
    var failed = true;
    defer p.deinit(failed);
    defer s.deinit(failed);
    try startPair(a, &p, &s);
    _ = try p.psql(db, "CREATE TABLE w(id int PRIMARY KEY)");

    // The only standby stops. Past the 5 s after which a silent standby used to stop
    // counting, the commit still waits: answering it could lose it if the primary died now.
    s.stop();
    const out1 = try p.path("w1.out");
    try background(a, &p, "INSERT INTO w VALUES (1)", out1);
    p.sleepSec(8);
    try cl.expect(!(p.fileExists(out1) and try p.fileContains(out1, "rc=")), "a commit answered while its only standby was down: {s}", .{try p.readFileAt(out1)});
    // Reads and writes of other sessions are not held by it.
    const r = try p.psql(db, "SELECT count(*) FROM seed");
    try cl.expect(std.mem.eql(u8, r, "1"), "a read on the primary gave {s}", .{r});

    // Once the standby is back and has the commit, it answers.
    try s.restart();
    try waitFile(&p, out1, "rc=0", 60);
    try waitSame(&p, &s, "SELECT id FROM w ORDER BY id", 60);

    // Down again: lowering duckpg.sync_replicas with a reload lets the waiting commit answer,
    // as emptying synchronous_standby_names does in Postgres, and later commits do not wait.
    s.stop();
    const out2 = try p.path("w2.out");
    try background(a, &p, "INSERT INTO w VALUES (2)", out2);
    p.sleepSec(3);
    try cl.expect(!(p.fileExists(out2) and try p.fileContains(out2, "rc=")), "a commit answered while its only standby was down: {s}", .{try p.readFileAt(out2)});
    try setSyncReplicas(&p, 0);
    try waitFile(&p, out2, "rc=0", 15);
    _ = try p.psql(db, "INSERT INTO w VALUES (3)");
    const got = try p.psql(db, "SELECT string_agg(id::text, ',' ORDER BY id) FROM w");
    try cl.expect(std.mem.eql(u8, got, "1,2,3"), "w holds {s}", .{got});
    failed = false;
}

const writer_script =
    \\#!/bin/bash
    \\set -u
    \\Q() { "$PSQL" -X -A -t -q -h "$SOCK" -p "$PORT" -U "$PGU" -d "$DB" "$@"; }
    \\Q -c "CREATE TABLE c(id int PRIMARY KEY, w int, n int); CREATE TABLE hot(id int PRIMARY KEY, n int); INSERT INTO hot SELECT generate_series(1, 5), 0"
    \\for w in 1 2 3 4 5 6; do
    \\  ( for i in $(seq 1 40); do
    \\      ok=0
    \\      for try in $(seq 1 100); do
    \\        if Q -c "BEGIN; INSERT INTO c VALUES ($w * 1000 + $i, $w, 0); UPDATE hot SET n = n + 1 WHERE id = $(( i % 5 + 1 )); UPDATE c SET n = n + 1 WHERE w = $w; COMMIT;" 2>/tmp/writer_err_$$_$w; then ok=1; break; fi
    \\        grep -q "could not serialize" /tmp/writer_err_$$_$w || break
    \\      done
    \\      [ $ok = 1 ] || { echo "writer $w failed at $i"; cat /tmp/writer_err_$$_$w; }
    \\    done ) &
    \\done
    \\wait
    \\Q -c "SELECT count(*), sum(n) FROM c"
    \\Q -c "SELECT sum(n) FROM hot"
    \\
;

test "many sessions write at once and the standby ends with the same rows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "compat_repl_cp");
    var s = try cl.Cluster.init(a, std.testing.io, "compat_repl_cs");
    var failed = true;
    defer p.deinit(failed);
    defer s.deinit(failed);
    try startPair(a, &p, &s);

    const vars = try std.fmt.allocPrint(a, "PSQL='{s}/psql'\nSOCK='{s}'\nPORT={d}\nPGU='{s}'\nDB='{s}'\n", .{ p.pg_bin, p.sock, p.pg_port, p.user, db });
    const file = try p.writeWork("writers.sh", try std.mem.concat(a, u8, &.{ writer_script[0..12], vars, writer_script[12..] }));
    // Two writers of one row of hot get 40001 as under REPEATABLE READ (plan 5.5); like Odoo,
    // each writer retries those.
    const out = try p.runOut(&.{ "bash", file });
    // Each writer's last UPDATE of c sees its 40 rows: 40 + 39 + ... + 1 = 820 per writer.
    try cl.expect(std.mem.eql(u8, std.mem.trim(u8, out, " \n"), "240|4920\n240"), "the writers left {s}", .{out});
    try waitSame(&p, &s, try checksumSql(a, &.{ "c", "hot" }), 60);
    failed = false;
}

test "a commit that answered survives a crash of the primary and a promotion of the standby" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "compat_repl_fp");
    var s = try cl.Cluster.init(a, std.testing.io, "compat_repl_fs");
    var failed = true;
    defer p.deinit(failed);
    defer s.deinit(failed);
    try startPair(a, &p, &s);

    // The standby is a live replica, so each commit waits for it to have the commit on disk.
    const status = try p.psql("postgres", "SELECT duckpg.replication_status('odoo_like')");
    try cl.expect(std.mem.indexOf(u8, status, "\"replicas\":[{") != null, "the primary sees no replica: {s}", .{status});
    _ = try p.psql(db, "CREATE TABLE f(id int PRIMARY KEY, v text)");
    var i: usize = 1;
    while (i <= 30) : (i += 1)
        _ = try p.psql(db, try std.fmt.allocPrint(a, "INSERT INTO f VALUES ({d}, 'row {d}')", .{ i, i }));
    p.stopImmediate();

    try s.promote();
    // As with synchronous_standby_names in Postgres, the promoted server would wait for a
    // standby of its own; with none, the operator lowers duckpg.sync_replicas.
    _ = try s.psql("postgres", "ALTER SYSTEM SET duckpg.sync_replicas = 0");
    _ = try s.psql("postgres", "SELECT pg_reload_conf()");
    // The worker starts again as a primary; the committed rows are all there and writes work.
    var ok = false;
    var last: []const u8 = "";
    for (0..120) |_| {
        const o = try s.psqlOutcome(db, "INSERT INTO f VALUES (31, 'after promote')");
        if (o.ok) {
            ok = true;
            break;
        }
        last = o.err;
        s.io.sleep(.fromMilliseconds(250), .awake) catch {};
    }
    try cl.expect(ok, "the promoted standby takes no writes: {s}", .{last});
    const got = try s.psql(db, "SELECT count(*), min(id), max(id) FROM f");
    try cl.expect(std.mem.eql(u8, got, "31|1|31"), "after the promotion f holds {s}", .{got});
    failed = false;
}

/// The backend pid of the session running `sql`, once it is there.
fn waitingPid(p: *cl.Cluster, sql: []const u8) ![]const u8 {
    const q = try std.fmt.allocPrint(p.gpa, "SELECT pid FROM pg_stat_activity WHERE query = '{s}'", .{sql});
    for (0..40) |_| {
        const pid = try p.psql("postgres", q);
        if (pid.len > 0) return pid;
        p.io.sleep(.fromMilliseconds(250), .awake) catch {};
    }
    return cl.fail("no session runs {s}", .{sql});
}

test "like Postgres, a commit waiting for standbys can be canceled or terminated, and stopping the server never reports a commit as failed" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "compat_repl_cancel");
    var failed = true;
    defer p.deinit(failed);
    try p.linkCompat();
    try p.init_db(try primaryConf(a));
    try p.start();
    _ = try p.psql("postgres", "CREATE DATABASE " ++ db ++ " TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'");
    _ = try p.psql(db, "CREATE TABLE w(id int PRIMARY KEY)");
    // No standby: every commit waits for one.
    try setSyncReplicas(&p, 1);

    // pg_cancel_backend ends the wait, not the commit: a warning, and the row stays.
    const out1 = try p.path("c1.out");
    try background(a, &p, "INSERT INTO w VALUES (1)", out1);
    const pid1 = try waitingPid(&p, "INSERT INTO w VALUES (1)");
    p.sleepSec(1);
    try cl.expect(!(p.fileExists(out1) and try p.fileContains(out1, "rc=")), "a commit answered with no standby: {s}", .{try p.readFileAt(out1)});
    _ = try p.psql("postgres", try std.fmt.allocPrint(a, "SELECT pg_cancel_backend({s})", .{pid1}));
    try waitFile(&p, out1, "rc=", 15);
    try cl.expect(try p.fileContains(out1, "rc=0") and try p.fileContains(out1, "canceling wait for synchronous replication due to user request"), "a canceled wait: {s}", .{try p.readFileAt(out1)});

    // pg_terminate_backend ends the session once the commit is made.
    const out2 = try p.path("c2.out");
    try background(a, &p, "INSERT INTO w VALUES (2)", out2);
    const pid2 = try waitingPid(&p, "INSERT INTO w VALUES (2)");
    p.sleepSec(1);
    _ = try p.psql("postgres", try std.fmt.allocPrint(a, "SELECT pg_terminate_backend({s})", .{pid2}));
    try waitFile(&p, out2, "rc=", 15);
    try cl.expect(!try p.fileContains(out2, "ERROR"), "a terminated wait reported an error: {s}", .{try p.readFileAt(out2)});

    // A fast shutdown while a commit waits: never an error for a commit DuckDB made.
    const out3 = try p.path("c3.out");
    try background(a, &p, "INSERT INTO w VALUES (3)", out3);
    _ = try waitingPid(&p, "INSERT INTO w VALUES (3)");
    p.sleepSec(1);
    p.stop();
    try waitFile(&p, out3, "rc=", 15);
    try cl.expect(!try p.fileContains(out3, "ERROR"), "a commit cut by a shutdown reported an error: {s}", .{try p.readFileAt(out3)});
    try p.restart();
    try setSyncReplicas(&p, 0);
    const got = try p.psql(db, "SELECT string_agg(id::text, ',' ORDER BY id) FROM w");
    try cl.expect(std.mem.eql(u8, got, "1,2,3"), "w holds {s}", .{got});
    failed = false;
}
