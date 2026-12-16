const std = @import("std");
const db = @import("db.zig");
const srv = @import("server.zig");
const ts = @import("test_support.zig");

test "catalog queries that resolve current_schema::regnamespace find the table" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-catalog";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE cat_t(id int PRIMARY KEY, code varchar)");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT c.relname FROM pg_class c WHERE c.relname IN ('cat_t') AND c.relkind IN ('r', 'v', 'm') AND c.relnamespace = current_schema::regnamespace"), "cat_t"));

}

test "a write to a missing table inside a savepoint is SQLSTATE 42P01, and the connection keeps serving" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-missing-savepoint";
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
    _ = try ts.runSimple(link, aa, "SAVEPOINT s1");
    const bad = try ts.runSimple(link, aa, "INSERT INTO no_such_table VALUES (1)");
    try std.testing.expect(ts.hasTag(bad, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, bad[0].body, "C42P01\x00") != null or std.mem.indexOf(u8, bad[1].body, "C42P01\x00") != null);
    _ = try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s1");
    _ = try ts.runSimple(link, aa, "COMMIT");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT 7"), "7"));

}

test "ANY over a text array literal, including the empty one, compares against each element" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-any-literal";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE an_t(name varchar)");
    _ = try ts.runSimple(link, aa, "INSERT INTO an_t VALUES ('a'), ('b'), ('c')");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM an_t WHERE name = any('{}')"), "0"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM an_t WHERE name = any('{a,b}')"), "2"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM an_t WHERE name = ANY ('{\"c\"}')"), "1"));

}

test "LOCK TABLE and pg_advisory_lock succeed as no-ops" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-lock-noop";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE lk_t(id int)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "LOCK TABLE lk_t IN SHARE MODE"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT pg_advisory_lock(hashtext('registry_loading'))"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT pg_advisory_unlock(1)"), 'E'));

}

test "jsonb_typeof returns the PostgreSQL lowercase type name" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-jsonb-typeof";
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
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT jsonb_typeof('[1,2]'::jsonb)"), "array"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT jsonb_typeof('{\"a\":1}'::jsonb)"), "object"));

}

test "CREATE UNIQUE INDEX with NULLS NOT DISTINCT and a non-unique partial index are accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-index-syntax";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ix_t(id int, a int, b int, active boolean)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE UNIQUE INDEX ix_u ON ix_t (a, b) NULLS NOT DISTINCT"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE INDEX ix_p ON ix_t (a) WHERE active"), 'E'));

}

test "ROLLBACK TO keeps a column added to an inheritance parent before the savepoint in the child tables" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-inherit-rollback";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ih_p(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE ih_c(primary key(id)) INHERITS (ih_p)");
    _ = try ts.runSimple(link, aa, "ALTER TABLE ih_p ADD COLUMN extra varchar");
    _ = try ts.runSimple(link, aa, "SAVEPOINT ih1");
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "SELECT nosuch_fn(1)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT ih1"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'ih_c' AND column_name = 'extra'"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'ih_p' AND column_name = 'extra'"), "1"));
    _ = try ts.runSimple(link, aa, "COMMIT");

}

test "the information_schema character length lookup with a.* and t.* arguments is answered" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-char-length-star";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE st_t(name varchar)");
    const q = "SELECT a.attname AS column_name, information_schema._pg_char_max_length(information_schema._pg_truetypid(a.*, t.*), information_schema._pg_truetypmod(a.*, t.*)) AS character_maximum_length FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid JOIN pg_type t ON a.atttypid = t.oid WHERE c.relname = 'st_t' AND a.attnum > 0";
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, q), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, q), "name"));

}

test "jsonb_build_object builds a json object from a key and a value" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-jsonb-build-object";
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
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT jsonb_build_object('en_US', 'Hidden')"), "{\"en_US\":\"Hidden\"}"));
}

test "ALTER COLUMN on an inheritance parent applies to the parent and its children" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-alter-column-parent";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE acp(id int PRIMARY KEY, name varchar DEFAULT 'x')");
    _ = try ts.runSimple(link, aa, "CREATE TABLE acc(primary key(id)) INHERITS (acp)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE acp ALTER COLUMN name DROP DEFAULT, ALTER COLUMN name TYPE varchar"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO acc VALUES (1, NULL)"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM acp WHERE name IS NULL"), "1"));
}

test "pg_depend and pg_rewrite exist and are empty" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-pg-depend";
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
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM pg_depend"), "0"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM pg_rewrite"), "0"));
}

test "a foreign key added by ALTER TABLE is listed in pg_constraint with its column" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-fk-catalog";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE fkp(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE fkc(id int PRIMARY KEY, pid int)");
    _ = try ts.runSimple(link, aa, "ALTER TABLE fkc ADD CONSTRAINT fkc_pid_fkey FOREIGN KEY (pid) REFERENCES fkp(id) ON DELETE CASCADE");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT fk.conname FROM pg_constraint fk JOIN pg_class c1 ON fk.conrelid = c1.oid JOIN pg_class c2 ON fk.confrelid = c2.oid JOIN pg_attribute a1 ON a1.attrelid = c1.oid AND fk.conkey[1] = a1.attnum JOIN pg_attribute a2 ON a2.attrelid = c2.oid AND fk.confkey[1] = a2.attnum WHERE fk.contype = 'f' AND c1.relname = 'fkc' AND a1.attname = 'pid' AND c2.relname = 'fkp' AND a2.attname = 'id' AND fk.confdeltype = 'c'"), "fkc_pid_fkey"));
}

fn firstColumnOid(msgs: []const ts.Msg) ?u32 {
    for (msgs) |m| {
        if (m.tag != 'T') continue;
        var i: usize = 2;
        while (i < m.body.len and m.body[i] != 0) i += 1;
        i += 1;
        i += 6;
        if (i + 4 > m.body.len) return null;
        return std.mem.readInt(u32, m.body[i..][0..4], .big);
    }
    return null;
}

test "a jsonb column is described with the jsonb type OID, so the client decodes it as JSON" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-jsonb-oid";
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
    const out = try ts.runSimple(link, aa, "SELECT '{\"a\":1}'::jsonb AS j");
    try std.testing.expectEqual(@as(?u32, 3802), firstColumnOid(out));
}

test "a quoted jsonb type name in a cast is accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-quoted-jsonb";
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
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT '[1]'::\"jsonb\" -> 0"), 'E'));
}

test "jsonb_path_query_first and jsonb_path_query_array return the values of a jsonb object" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-jsonb-path";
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
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT jsonb_path_query_first('{\"en_US\":\"A\",\"fr\":\"B\"}'::jsonb, '$.*')"), "\"A\""));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT jsonb_path_query_array('{\"en_US\":\"A\",\"fr\":\"B\"}'::jsonb, '$.*')::text"), "[\"A\",\"B\"]"));
}

test "|| between two jsonb objects merges them instead of concatenating text" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-jsonb-concat";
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
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT jsonb_build_object('en_US', 'Cents') || ('{\"fr_FR\":\"Centimes\"}'::jsonb)::text"), "{\"en_US\":\"Cents\",\"fr_FR\":\"Centimes\"}"));
}

test "SELECT with a row locking clause is accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-for-update";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE fu_t(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "INSERT INTO fu_t VALUES (9)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT id FROM fu_t WHERE id IN (9) FOR NO KEY UPDATE SKIP LOCKED"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT id FROM fu_t WHERE id IN (9) FOR UPDATE"), "9"));
}

test "SELECT with an empty select list inside EXISTS is accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-empty-select-list";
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
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT EXISTS(SELECT FROM (SELECT 1 AS x) AS s WHERE x = 1)"), "t"));
}

test "ANY over an empty text array literal works against an integer column" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-any-empty-int";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE aei_t(gid int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO aei_t VALUES (3)");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM aei_t WHERE gid = ANY('{}')"), "0"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM aei_t WHERE gid = ANY('{3}')"), "1"));
}

test "UPDATE with a partial index definition string in a literal is passed through unchanged" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-update-literal-where";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE imc(id int PRIMARY KEY, type varchar, definition varchar, message varchar, write_date timestamp, write_uid int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO imc VALUES (54, 'i', 'x', 'y', now(), 1)");
    _ = try ts.runSimple(link, aa, "BEGIN");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "UPDATE imc SET write_date = now(), write_uid = 1, type = 'i', definition = 'INDEX (session_identifier, ip_address, user_agent, id) WHERE revoked IS NOT TRUE', message = '{\"en_US\": null}' WHERE id = 54"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT count(*) FROM imc"), 'E'));
    _ = try ts.runSimple(link, aa, "COMMIT");
}

test "|| between jsonb operands is merged when the SQL spans several lines" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-multiline-jsonb-concat";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE mlc(id int PRIMARY KEY, arch jsonb)");
    _ = try ts.runSimple(link, aa, "INSERT INTO mlc VALUES (1, '{\"en_US\": \"<old/>\"}')");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa,
        \\UPDATE mlc SET arch = CASE WHEN (x.v -> 0)::boolean THEN
        \\    COALESCE(mlc.arch, jsonb_build_object('en_US', x.v -> 1))
        \\    || (x.v -> 1) ELSE (x.v -> 1) END
        \\FROM (VALUES (1, '[true, {"fr_FR": "<d/>"}]')) AS x(id, v)
        \\WHERE mlc.id = x.id
    ), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT arch->>'fr_FR' FROM mlc WHERE id = 1"), "<d/>"));
}

test "a jsonb column reports udt_name jsonb in the pg_attribute and pg_type join that Odoo reads for its schema check" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-udt-name";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE udt_j(id int PRIMARY KEY, j jsonb, s varchar)");
    const r = try ts.runSimple(link, aa, "SELECT coalesce(bt.typname, t.typname) AS udt_name FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid JOIN pg_type t ON a.atttypid = t.oid LEFT JOIN (pg_type bt JOIN pg_namespace nbt ON bt.typnamespace = nbt.oid) ON t.typtype = 'd'::\"char\" AND t.typbasetype = bt.oid WHERE c.relname = 'udt_j' AND a.attname = 'j' AND a.attnum > 0");
    try std.testing.expect(ts.showed(r, "jsonb"));
}

test "an ARRAY_AGG result is sent as a Postgres array literal, not as a DuckDB list" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-array-agg";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE agg_t(id int PRIMARY KEY, calendar_id int, name varchar)");
    _ = try ts.runSimple(link, aa, "INSERT INTO agg_t VALUES (1, 1, 'a,b'), (2, 1, 'it''s'), (3, 2, NULL)");
    const r = try ts.runSimple(link, aa, "SELECT calendar_id, ARRAY_AGG(id ORDER BY id), ARRAY_AGG(name ORDER BY id) FROM agg_t GROUP BY calendar_id ORDER BY calendar_id");
    try std.testing.expect(!ts.hasTag(r, 'E'));
    try std.testing.expect(ts.showed(r, "{1,2}"));
    try std.testing.expect(ts.showed(r, "{\"a,b\",it's}"));
}

test "a unique index whose WHERE is IS NOT NULL on an indexed column keeps uniqueness for non-null values" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-partial-unique";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE pu_t(id int PRIMARY KEY, g int)");
    const created = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX pu_t_g ON pu_t (g) WHERE g IS NOT NULL");
    try std.testing.expect(!ts.hasTag(created, 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO pu_t VALUES (1, NULL), (2, NULL)");
    _ = try ts.runSimple(link, aa, "INSERT INTO pu_t VALUES (3, 7)");
    const dup = try ts.runSimple(link, aa, "INSERT INTO pu_t VALUES (4, 7)");
    try std.testing.expect(ts.hasTag(dup, 'E'));
}

test "pg_current_snapshot and pg_current_xact_id_if_assigned answer, as the mail module reads them" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-snapshot";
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
    const got = try ts.runSimple(link, aa, "SELECT pg_current_snapshot(), pg_current_xact_id_if_assigned()");
    try std.testing.expect(!ts.hasTag(got, 'E'));
}

test "num_nonnulls counts the arguments that are not NULL" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-nonnulls";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE nn_t(a int, b int, c int, CHECK (num_nonnulls(a, b, c) >= 1))");
    const ok = try ts.runSimple(link, aa, "INSERT INTO nn_t VALUES (1, NULL, NULL)");
    try std.testing.expect(!ts.hasTag(ok, 'E'));
    const bad = try ts.runSimple(link, aa, "INSERT INTO nn_t VALUES (NULL, NULL, NULL)");
    try std.testing.expect(ts.hasTag(bad, 'E'));
}

test "pg_notify is accepted as a no-op, since the bus delivers nothing to other sessions" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-notify";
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
    const got = try ts.runSimple(link, aa, "SELECT pg_notify('imbus', '[[\"odoo20\",\"res.users\",1]]')");
    try std.testing.expect(!ts.hasTag(got, 'E'));
}

test "a non-unique GIN index is accepted and skipped, since it only speeds up lookups" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-gin";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE gin_t(id int PRIMARY KEY, v varchar)");
    const got = try ts.runSimple(link, aa, "CREATE INDEX IF NOT EXISTS gin_t_v ON gin_t USING gin(regexp_split_to_array(v, 'x'))");
    try std.testing.expect(!ts.hasTag(got, 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO gin_t VALUES (1, 'axb')");
}

test "LIKE with a backslash in its pattern escapes like PostgreSQL, so an escaped underscore matches only a literal underscore" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-like-escape";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE lk_t(name varchar, state varchar, CHECK (state != 'manual' OR name LIKE 'x\\_%'))");
    const ok = try ts.runSimple(link, aa, "INSERT INTO lk_t VALUES ('x_a', 'manual')");
    try std.testing.expect(!ts.hasTag(ok, 'E'));
    const bad = try ts.runSimple(link, aa, "INSERT INTO lk_t VALUES ('xa', 'manual')");
    try std.testing.expect(ts.hasTag(bad, 'E'));
}

fn joinedIds(a: std.mem.Allocator, msgs: []const ts.Msg) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    for (msgs) |m| {
        if (m.tag != 'D') continue;
        const len = std.mem.readInt(u32, m.body[2..6], .big);
        if (out.items.len > 0) try out.append(a, ',');
        try out.appendSlice(a, m.body[6 .. 6 + len]);
    }
    return out.items;
}

test "an upsert with RETURNING sends its rows back in the order of the VALUES list" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-upsert-order";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ot_t(id SERIAL PRIMARY KEY, k varchar UNIQUE, v int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO ot_t(k, v) VALUES ('a', 1), ('c', 3), ('e', 5)");
    const ins = try ts.runSimple(link, aa, "INSERT INTO ot_t(k, v) VALUES ('b', 2), ('d', 4), ('f', 6), ('h', 8), ('j', 10), ('l', 12) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v RETURNING id");
    const want = try ts.runSimple(link, aa, "SELECT id FROM ot_t WHERE k IN ('b', 'd', 'f', 'h', 'j', 'l') ORDER BY k");
    try std.testing.expectEqualStrings(try joinedIds(aa, want), try joinedIds(aa, ins));
}

test "an upsert whose VALUES mix a boolean literal and text in one column keeps each value in its column" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-upsert-mixed";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE mx_t(id SERIAL PRIMARY KEY, k varchar UNIQUE, x varchar, flag boolean)");
    const ins = try ts.runSimple(link, aa, "INSERT INTO mx_t(k, x, flag) VALUES ('b', false, true), ('d', 'some text', false) ON CONFLICT (k) DO UPDATE SET x = EXCLUDED.x RETURNING id");
    try std.testing.expect(!ts.hasTag(ins, 'E'));
    const got = try ts.runSimple(link, aa, "SELECT x FROM mx_t WHERE k = 'd'");
    try std.testing.expect(ts.showed(got, "some text"));
}

test "an empty select list written with two spaces, as the ORM emits it, is accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-empty-select";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE es_t(id int, active boolean)");
    _ = try ts.runSimple(link, aa, "INSERT INTO es_t VALUES (1, true)");
    const got = try ts.runSimple(link, aa, "SELECT COUNT(*) FROM (SELECT  FROM es_t WHERE es_t.active IS TRUE LIMIT 1) t");
    try std.testing.expect(!ts.hasTag(got, 'E'));
}

test "a non-unique hash index is accepted and skipped, since it only speeds up lookups" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-hash-index";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE hi_t(id int PRIMARY KEY, v varchar)");
    const got = try ts.runSimple(link, aa, "CREATE INDEX IF NOT EXISTS hi_t_v ON hi_t USING hash (v)");
    try std.testing.expect(!ts.hasTag(got, 'E'));
}

test "a text concatenation in a statement that also builds jsonb stays a text concatenation" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-text-concat";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE tc_t(name jsonb)");
    _ = try ts.runSimple(link, aa, "INSERT INTO tc_t VALUES ('{\"en_US\": \"+Y\"}')");
    const got = try ts.runSimple(link, aa, "SELECT substring(name->>'en_US' FOR 1) || (name->>'en_US') AS t, jsonb_build_object('a', 1) AS j FROM tc_t");
    try std.testing.expect(!ts.hasTag(got, 'E'));
    try std.testing.expect(ts.showed(got, "++Y"));
}

test "an UPDATE ... FROM inside a transaction is not aborted by the row-lock probe" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-update-from-txn";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE uf_t(id int PRIMARY KEY, v varchar)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE uf_s(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "INSERT INTO uf_t VALUES (1, 'a')");
    _ = try ts.runSimple(link, aa, "INSERT INTO uf_s VALUES (1)");
    _ = try ts.runSimple(link, aa, "BEGIN");
    const upd = try ts.runSimple(link, aa, "UPDATE uf_t SET v = 'b' FROM uf_s WHERE uf_s.id = 1 AND uf_t.id = uf_s.id");
    try std.testing.expect(!ts.hasTag(upd, 'E'));
    const after = try ts.runSimple(link, aa, "SELECT v FROM uf_t");
    try std.testing.expect(ts.showed(after, "b"));
    _ = try ts.runSimple(link, aa, "COMMIT");
}

test "to_jsonb converts a value to jsonb, including NULL and a float" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-to-jsonb";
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
    const got = try ts.runSimple(link, aa, "SELECT to_jsonb(NULL::varchar), to_jsonb(0.0::float8), to_jsonb('x'::varchar)");
    try std.testing.expect(!ts.hasTag(got, 'E'));
    try std.testing.expect(ts.showed(got, "\"x\""));
}

test "jsonb_each and jsonb_object_agg work as their JSON counterparts" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-jsonb-each";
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
    const got = try ts.runSimple(link, aa, "SELECT (SELECT jsonb_object_agg(d.key, d.value) FROM jsonb_each('{\"1\": \"gamma\"}') d) AS o");
    try std.testing.expect(!ts.hasTag(got, 'E'));
    try std.testing.expect(ts.showed(got, "gamma"));
}

test "UNNEST of several arrays in FROM takes column names from its alias list" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-unnest-alias";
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
    const got = try ts.runSimple(link, aa, "SELECT u.k, u.v FROM UNNEST(ARRAY[1, 2], ARRAY['a', 'b']) AS u(k, v) WHERE u.k = 2");
    try std.testing.expect(!ts.hasTag(got, 'E'));
    try std.testing.expect(ts.showed(got, "b"));
}

test "an upsert with RETURNING reports the INSERT command tag" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-upsert-tag";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ut_t(k int PRIMARY KEY, v int)");
    const got = try ts.runSimple(link, aa, "INSERT INTO ut_t (k, v) VALUES (1, 10), (2, 20) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v RETURNING k");
    try std.testing.expect(!ts.hasTag(got, 'E'));
    var tagged = false;
    for (got) |m| {
        if (m.tag == 'C' and std.mem.startsWith(u8, m.body, "INSERT 0 2")) tagged = true;
    }
    try std.testing.expect(tagged);
}

test "information_schema.columns does not list the hidden partial-unique columns" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-infoschema-hidden";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ih_t(id int PRIMARY KEY, g int)");
    _ = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX ih_t_g ON ih_t (g) WHERE g IS NOT NULL");
    const got = try ts.runSimple(link, aa, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'ih_t' AND column_name LIKE '\\_\\_pu\\_%'");
    try std.testing.expect(ts.showed(got, "0"));
    const all = try ts.runSimple(link, aa, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'ih_t'");
    try std.testing.expect(ts.showed(all, "2"));
}

test "a UNIQUE index with NULLS NOT DISTINCT rejects a second NULL, and still accepts distinct values" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-nulls-not-distinct";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE nnd(id int PRIMARY KEY, code varchar)");
    const created = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX nnd_code ON nnd (code) NULLS NOT DISTINCT");
    try std.testing.expect(!ts.hasTag(created, 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO nnd VALUES (1, NULL)");
    const second_null = try ts.runSimple(link, aa, "INSERT INTO nnd VALUES (2, NULL)");
    try std.testing.expect(ts.hasTag(second_null, 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO nnd VALUES (3, 'a')");
    const dup = try ts.runSimple(link, aa, "INSERT INTO nnd VALUES (4, 'a')");
    try std.testing.expect(ts.hasTag(dup, 'E'));
    const got = try ts.runSimple(link, aa, "SELECT count(*) FROM nnd");
    try std.testing.expect(ts.showed(got, "2"));
}

test "a UNIQUE index with NULLS NOT DISTINCT on DESC columns is accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-nulls-not-distinct-desc";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE nnd2(id int PRIMARY KEY, a int, name varchar)");
    const created = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX nnd2_ix ON nnd2 (a, name DESC) NULLS NOT DISTINCT");
    try std.testing.expect(!ts.hasTag(created, 'E'));
}

test "shared and try advisory lock functions succeed as no-ops, as the registry load calls them" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-advisory-shared";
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
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT pg_advisory_lock_shared(1)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT pg_advisory_unlock_shared(1)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT pg_advisory_xact_lock_shared(1)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT pg_try_advisory_lock(1)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "SELECT pg_try_advisory_lock_shared(1)"), 'E'));
}
