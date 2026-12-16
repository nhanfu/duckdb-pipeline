const std = @import("std");
const db = @import("db.zig");
const srv = @import("server.zig");
const ts = @import("test_support.zig");

test "CREATE DATABASE adds a database to pg_database, and DROP DATABASE removes it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-1";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    const created = try ts.runSimple(link, aa, "CREATE DATABASE app");
    try std.testing.expect(!ts.hasTag(created, 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT datname FROM pg_database WHERE datname = 'app'"), "app"));
    const dropped = try ts.runSimple(link, aa, "DROP DATABASE app");
    try std.testing.expect(!ts.hasTag(dropped, 'E'));
    try std.testing.expect(!ts.showed(try ts.runSimple(link, aa, "SELECT datname FROM pg_database WHERE datname = 'app'"), "app"));

}

test "a session reaches the database named in its startup message, and an unknown one is refused" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-routing";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 4) });
    defer thread.join();

    const admin = try ts.connectTo(io, port);
    defer ts.terminate(admin, aa);
    _ = try ts.login(admin, aa, "secret");
    _ = try ts.runSimple(admin, aa, "CREATE DATABASE shop TEMPLATE template0");

    const unknown = try ts.connectTo(io, port);
    defer ts.terminate(unknown, aa);
    const refused = try ts.loginDb(unknown, aa, "nowhere", "secret");
    try std.testing.expectEqual(@as(u8, 'E'), refused.tag);
    try std.testing.expect(std.mem.indexOf(u8, refused.body, "3D000") != null);

    const shop = try ts.connectTo(io, port);
    defer ts.terminate(shop, aa);
    _ = try ts.loginDb(shop, aa, "shop", "secret");
    _ = try ts.runSimple(shop, aa, "CREATE TABLE only_in_shop(x int)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(shop, aa, "INSERT INTO only_in_shop VALUES (7)"), 'E'));

    const other = try ts.connectTo(io, port);
    defer ts.terminate(other, aa);
    _ = try ts.loginDb(other, aa, "postgres", "secret");
    try std.testing.expect(ts.hasTag(try ts.runSimple(other, aa, "SELECT * FROM only_in_shop"), 'E'));
    try std.testing.expect(ts.hasTag(try ts.runSimple(admin, aa, "DROP DATABASE shop"), 'E'));

}

test "an UPDATE waits for the transaction that holds its row, then fails with 40001 under repeatable read" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-locks";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 3) });
    defer thread.join();

    const admin = try ts.connectTo(io, port);
    defer ts.terminate(admin, aa);
    _ = try ts.login(admin, aa, "secret");
    _ = try ts.runSimple(admin, aa, "CREATE TABLE acc(id int PRIMARY KEY, bal int)");
    _ = try ts.runSimple(admin, aa, "INSERT INTO acc VALUES (1, 100), (2, 100)");

    const holder = try ts.connectTo(io, port);
    defer ts.terminate(holder, aa);
    _ = try ts.login(holder, aa, "secret");
    _ = try ts.runSimple(holder, aa, "BEGIN");
    _ = try ts.runSimple(holder, aa, "UPDATE acc SET bal = 1 WHERE id = 1");

    var probe = ts.LockProbe{ .port = port };
    const waiter = try std.Thread.spawn(.{}, ts.rowUpdater, .{&probe});
    std.Io.sleep(io, .fromMilliseconds(400), .awake) catch {};
    _ = try ts.runSimple(holder, aa, "COMMIT");
    waiter.join();

    try std.testing.expect(probe.ok);
    try std.testing.expect(probe.waited_ms >= 250);

}

test "extended query: Parse, Bind, Describe, Execute and Sync run a statement with a parameter" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-extended";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    _ = try ts.runSimple(link, aa, "CREATE TABLE kv(k bigint, v varchar)");

    var body: std.ArrayList(u8) = .empty;
    try ts.cstr(aa, &body, "");
    try ts.cstr(aa, &body, "INSERT INTO kv VALUES ($1, $2)");
    try ts.be16(aa, &body, 2);
    try ts.be32(aa, &body, 20);
    try ts.be32(aa, &body, 25);
    try ts.sendMsg(link, aa, 'P', body.items);

    body.clearRetainingCapacity();
    try ts.cstr(aa, &body, "");
    try ts.cstr(aa, &body, "");
    try ts.be16(aa, &body, 0);
    try ts.be16(aa, &body, 2);
    try ts.be32(aa, &body, 1);
    try body.appendSlice(aa, "7");
    try ts.be32(aa, &body, 3);
    try body.appendSlice(aa, "one");
    try ts.be16(aa, &body, 0);
    try ts.sendMsg(link, aa, 'B', body.items);

    body.clearRetainingCapacity();
    try body.append(aa, 'P');
    try ts.cstr(aa, &body, "");
    try ts.sendMsg(link, aa, 'D', body.items);

    body.clearRetainingCapacity();
    try ts.cstr(aa, &body, "");
    try ts.be32(aa, &body, 0);
    try ts.sendMsg(link, aa, 'E', body.items);
    try ts.sendMsg(link, aa, 'S', "");

    const msgs = try ts.tagsUntilReady(link, aa);
    try std.testing.expectEqualStrings("12nCZ", try ts.tagSeq(msgs, aa));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT v FROM kv WHERE k = 7"), "one"));

}

test "extended query: after an error, the messages are skipped until Sync" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-extended-error";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");

    var body: std.ArrayList(u8) = .empty;
    try ts.cstr(aa, &body, "bad");
    try ts.cstr(aa, &body, "SELEKT 1");
    try ts.be16(aa, &body, 0);
    try ts.sendMsg(link, aa, 'P', body.items);
    body.clearRetainingCapacity();
    try ts.cstr(aa, &body, "");
    try ts.cstr(aa, &body, "bad");
    try ts.be16(aa, &body, 0);
    try ts.be16(aa, &body, 0);
    try ts.be16(aa, &body, 0);
    try ts.sendMsg(link, aa, 'B', body.items);
    try ts.sendMsg(link, aa, 'S', "");

    const msgs = try ts.tagsUntilReady(link, aa);
    try std.testing.expectEqualStrings("EZ", try ts.tagSeq(msgs, aa));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT 5"), "5"));

}

test "an UPDATE with $n parameters waits for the row another transaction holds" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-param-locks";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 3) });
    defer thread.join();

    const admin = try ts.connectTo(io, port);
    defer ts.terminate(admin, aa);
    _ = try ts.login(admin, aa, "secret");
    _ = try ts.runSimple(admin, aa, "CREATE TABLE acc(id int PRIMARY KEY, bal int)");
    _ = try ts.runSimple(admin, aa, "INSERT INTO acc VALUES (1, 100), (2, 100)");

    const holder = try ts.connectTo(io, port);
    defer ts.terminate(holder, aa);
    _ = try ts.login(holder, aa, "secret");
    _ = try ts.runSimple(holder, aa, "BEGIN");
    _ = try ts.runSimple(holder, aa, "UPDATE acc SET bal = 1 WHERE id = 1");

    var probe = ts.ParamProbe{ .port = port };
    const waiter = try std.Thread.spawn(.{}, ts.parameterUpdater, .{&probe});
    std.Io.sleep(io, .fromMilliseconds(400), .awake) catch {};
    _ = try ts.runSimple(holder, aa, "COMMIT");
    waiter.join();

    try std.testing.expect(probe.ok);
    try std.testing.expect(probe.waited_ms >= 250);

}

test "statements Odoo sends at install time are accepted: no-op transaction ends, DISCARD, GRANT, CREATE EXTENSION, COMMENT ON" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-odoo-stmts";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    _ = try ts.runSimple(link, aa, "CREATE TABLE commented(id int)");
    const stmts = [_][]const u8{
        "COMMIT",
        "ROLLBACK",
        "DISCARD ALL",
        "GRANT CREATE ON SCHEMA PUBLIC TO PUBLIC",
        "CREATE EXTENSION IF NOT EXISTS pg_trgm",
        "COMMENT ON TABLE commented IS 'a table'",
    };
    for (stmts) |sql| {
        const msgs = try ts.runSimple(link, aa, sql);
        if (ts.hasTag(msgs, 'E')) {
            std.debug.print("refused: {s}\n", .{sql});
            return error.TestUnexpectedResult;
        }
    }
}

test "SERIAL columns get a sequence default, and inserts without the column number the rows" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-serial";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE TABLE serial_t (id SERIAL PRIMARY KEY, name varchar)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO serial_t (name) VALUES ('a')"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO serial_t (name) VALUES ('b')"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT max(id) FROM serial_t"), "2"));
}

test "type names Postgres accepts are mapped, and an index without a name gets one" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-types";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE TABLE typed (id int8, doc jsonb, raw bytea, f float8)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO typed VALUES (1, '{\"a\": 5}', NULL, 2.5)"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT doc->>'a' FROM typed"), "5"));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE INDEX ON typed (id)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE UNIQUE INDEX ON typed (id, f)"), 'E'));
}

test "a value DuckDB cannot write as text is an error, and the server keeps serving" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-nulltext";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 2) });
    defer thread.join();

    const first = try ts.connectTo(io, port);
    defer ts.terminate(first, aa);
    _ = try ts.login(first, aa, "secret");
    const msgs = try ts.runSimple(first, aa, "SELECT ARRAY_AGG(x ORDER BY x) FROM (VALUES (1),(2)) t(x)");
    try std.testing.expect(ts.hasTag(msgs, 'Z'));

    const second = try ts.connectTo(io, port);
    defer ts.terminate(second, aa);
    _ = try ts.login(second, aa, "secret");
    try std.testing.expect(ts.showed(try ts.runSimple(second, aa, "SELECT 42"), "42"));

}

test "a transaction can name its isolation level, and SET TRANSACTION sets it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-2";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    const begin = try ts.runSimple(link, aa, "BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE");
    try std.testing.expect(!ts.hasTag(begin, 'E'));
    try std.testing.expect(ts.hasTag(begin, 'C'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SHOW transaction_isolation"), "repeatable read"));
    _ = try ts.runSimple(link, aa, "COMMIT");

    const set_ans = try ts.runSimple(link, aa, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
    try std.testing.expect(!ts.hasTag(set_ans, 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SHOW transaction_isolation"), "serializable"));

    const bad = try ts.runSimple(link, aa, "BEGIN ISOLATION LEVEL SNAPSHOT");
    try std.testing.expect(ts.hasTag(bad, 'E'));
    _ = try ts.runSimple(link, aa, "ROLLBACK");

}

test "COMMIT after a failed statement ends the block as a rollback, without an error" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-3";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    _ = try ts.runSimple(link, aa, "BEGIN");
    const failed_msgs = try ts.runSimple(link, aa, "SELECT * FROM no_such_table");
    try std.testing.expect(ts.hasTag(failed_msgs, 'E'));
    const commit_msgs = try ts.runSimple(link, aa, "COMMIT");
    try std.testing.expect(!ts.hasTag(commit_msgs, 'E'));
    var rolled_back = false;
    for (commit_msgs) |m| {
        if (m.tag == 'C' and std.mem.indexOf(u8, m.body, "ROLLBACK") != null) rolled_back = true;
    }
    try std.testing.expect(rolled_back);

}

test "the server refuses a wrong password, and serves DDL, writes and reads over TCP" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-4";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 2) });
    defer thread.join();

    const bad = try ts.connectTo(io, port);
    const refused = try ts.login(bad, aa, "wrong");
    try std.testing.expectEqual(@as(u8, 'E'), refused.tag);

    const good = try ts.connectTo(io, port);
    defer ts.terminate(good, aa);
    const ready = try ts.login(good, aa, "secret");
    try std.testing.expectEqual(@as(u8, 'Z'), ready.tag);

    _ = try ts.runSimple(good, aa, "CREATE TABLE t(x int, name varchar)");
    const ins = try ts.runSimple(good, aa, "INSERT INTO t VALUES (1, 'a'), (2, 'b')");
    try std.testing.expect(ts.hasTag(ins, 'C'));
    const sel = try ts.runSimple(good, aa, "SELECT sum(x) AS total FROM t");
    try std.testing.expect(ts.hasTag(sel, 'T'));
    try std.testing.expect(ts.hasTag(sel, 'D'));
    for (sel) |m| {
        if (m.tag == 'D') try std.testing.expect(std.mem.indexOf(u8, m.body, "3") != null);
    }
    const bad_sql = try ts.runSimple(good, aa, "SELECT * FROM no_such_table");
    try std.testing.expect(ts.hasTag(bad_sql, 'E'));
    const set_ans = try ts.runSimple(good, aa, "SET DATESTYLE TO 'ISO'");
    try std.testing.expect(ts.hasTag(set_ans, 'C'));
    try std.testing.expect(!ts.hasTag(set_ans, 'E'));
    const show_ans = try ts.runSimple(good, aa, "SHOW datestyle");
    var shown = false;
    for (show_ans) |m| {
        if (m.tag == 'D' and std.mem.indexOf(u8, m.body, "ISO") != null) shown = true;
    }
    try std.testing.expect(shown);

}

test "UNNEST of several arrays in FROM inserts one row per position, as in Postgres" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-unnest";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    _ = try ts.runSimple(link, aa, "CREATE TABLE un_t(id int, name varchar)");
    _ = try ts.runSimple(link, aa, "INSERT INTO un_t(id, name) SELECT * FROM UNNEST(ARRAY[1, 2], ARRAY['x', 'y'])");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM un_t"), "2"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT name FROM un_t WHERE id = 2"), "y"));

}

test "CREATE INDEX ... USING btree is accepted, and the index exists" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-btree";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    _ = try ts.runSimple(link, aa, "CREATE TABLE bt_t(id int, code varchar)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE INDEX bt_ix ON bt_t USING btree (code)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE UNIQUE INDEX bt_uq ON bt_t USING BTREE (id)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE INDEX \"bt_qq\" ON \"bt_t\" USING \"btree\" (\"code\")"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM duckdb_indexes() WHERE index_name IN ('bt_ix', 'bt_uq', 'bt_qq')"), "3"));

}

test "INSERT with RETURNING sends its row, so the client can fetch the new id" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-insert-returning";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    var shared = try db.Shared.init(io, dir, "secret");
    var server = try srv.listen(io, "127.0.0.1", 0);
    defer server.deinit(io);
    const port = server.socket.address.ip4.port;
    const thread = try std.Thread.spawn(.{}, srv.serveOn, .{ io, &server, &shared, @as(?usize, 1) });
    defer thread.join();

    const link = try ts.connectTo(io, port);
    defer ts.terminate(link, aa);
    _ = try ts.login(link, aa, "secret");
    _ = try ts.runSimple(link, aa, "CREATE TABLE rt_t(id int PRIMARY KEY)");
    const out = try ts.runSimple(link, aa, "INSERT INTO rt_t VALUES (42) RETURNING id");
    try std.testing.expect(ts.hasTag(out, 'T'));
    try std.testing.expect(ts.hasTag(out, 'D'));
    try std.testing.expect(ts.showed(out, "42"));

}
