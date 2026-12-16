const std = @import("std");
const db = @import("db.zig");
const srv = @import("server.zig");
const ts = @import("test_support.zig");
const fk = @import("fk.zig");

test "a rollback to a savepoint keeps the unique index of a table whose CHECK was added earlier in the same transaction" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-rollback-index";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ri_t(id SERIAL PRIMARY KEY, module varchar NOT NULL, name varchar NOT NULL)");
    _ = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX ri_t_u ON ri_t(module, name)");
    _ = try ts.runSimple(link, aa, "BEGIN");
    _ = try ts.runSimple(link, aa, "INSERT INTO ri_t(module, name) VALUES ('a', 'x')");
    _ = try ts.runSimple(link, aa, "ALTER TABLE ri_t ADD CONSTRAINT ri_t_nospace CHECK (name NOT LIKE '% %')");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s1");
    _ = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX ri_t_p ON ri_t(id) WHERE module = 'x'");
    _ = try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s1");
    const upsert = try ts.runSimple(link, aa, "INSERT INTO ri_t(module, name) VALUES ('a', 'x') ON CONFLICT (module, name) DO UPDATE SET name = EXCLUDED.name");
    try std.testing.expect(!ts.hasTag(upsert, 'E'));
    _ = try ts.runSimple(link, aa, "COMMIT");
}

test "dropping a foreign key by its default name stops checking it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-drop-fk";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE dfk_p(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE dfk_c(id int, pid int REFERENCES dfk_p(id))");
    const dropped = try ts.runSimple(link, aa, "ALTER TABLE dfk_c DROP CONSTRAINT dfk_c_pid_fkey");
    try std.testing.expect(!ts.hasTag(dropped, 'E'));
    const orphan = try ts.runSimple(link, aa, "INSERT INTO dfk_c VALUES (1, 99)");
    try std.testing.expect(!ts.hasTag(orphan, 'E'));
}

test "a unique index with a WHERE on another column enforces uniqueness only for the rows that match" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-partial-unique-pred";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE pp_t(id int PRIMARY KEY, res_model varchar, res_id int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO pp_t VALUES (1, 'x', 5), (2, 'y', 5)");
    const created = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX pp_t_u ON pp_t (res_id) WHERE res_model = 'x'");
    try std.testing.expect(!ts.hasTag(created, 'E'));
    const other = try ts.runSimple(link, aa, "INSERT INTO pp_t VALUES (3, 'y', 5)");
    try std.testing.expect(!ts.hasTag(other, 'E'));
    const dup = try ts.runSimple(link, aa, "INSERT INTO pp_t VALUES (4, 'x', 5)");
    try std.testing.expect(ts.hasTag(dup, 'E'));
}

test "a rollback to a savepoint restores a table rebuilt for a partial unique index" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-partial-rollback";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE pr_t(id int PRIMARY KEY, res_model varchar, res_id int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO pr_t VALUES (1, 'x', 5)");
    _ = try ts.runSimple(link, aa, "BEGIN");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s1");
    _ = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX pr_t_u ON pr_t (res_id) WHERE res_model = 'x'");
    const back = try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s1");
    try std.testing.expect(!ts.hasTag(back, 'E'));
    const read = try ts.runSimple(link, aa, "SELECT id FROM pr_t");
    try std.testing.expect(ts.showed(read, "1"));
    _ = try ts.runSimple(link, aa, "COMMIT");
}

test "two partial unique indexes on one table each enforce their own predicate" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-two-partial";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE tp_t(id int PRIMARY KEY, kind varchar, res_id int, chan varchar, member int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO tp_t VALUES (1, 'x', 5, 'chat', 7)");
    const first = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX tp_u1 ON tp_t (res_id) WHERE kind = 'x'");
    try std.testing.expect(!ts.hasTag(first, 'E'));
    const second = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX tp_u2 ON tp_t (member) WHERE chan = 'chat'");
    try std.testing.expect(!ts.hasTag(second, 'E'));
    const dup_second = try ts.runSimple(link, aa, "INSERT INTO tp_t VALUES (2, 'y', 6, 'chat', 7)");
    try std.testing.expect(ts.hasTag(dup_second, 'E'));
    const dup_first = try ts.runSimple(link, aa, "INSERT INTO tp_t VALUES (3, 'x', 5, 'other', 8)");
    try std.testing.expect(ts.hasTag(dup_first, 'E'));
}

test "a rollback to a savepoint on a table with a partial unique index restores its rows" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-partial-restore";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ps_t(id int PRIMARY KEY, res_model varchar, res_id int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO ps_t VALUES (1, 'x', 5)");
    _ = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX ps_u ON ps_t (res_id) WHERE res_model = 'x'");
    _ = try ts.runSimple(link, aa, "BEGIN");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s1");
    const ins = try ts.runSimple(link, aa, "INSERT INTO ps_t VALUES (2, 'y', 6)");
    try std.testing.expect(!ts.hasTag(ins, 'E'));
    const back = try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s1");
    try std.testing.expect(!ts.hasTag(back, 'E'));
    const count = try ts.runSimple(link, aa, "SELECT count(*) FROM ps_t");
    try std.testing.expect(ts.showed(count, "1"));
    _ = try ts.runSimple(link, aa, "COMMIT");
}

test "adding a CHECK to a table that has a partial unique index keeps its rows and the index" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-partial-alter";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE pa_t(id int PRIMARY KEY, res_model varchar, res_id int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO pa_t VALUES (1, 'x', 5)");
    _ = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX pa_u ON pa_t (res_id) WHERE res_model = 'x'");
    const alter = try ts.runSimple(link, aa, "ALTER TABLE pa_t ADD CONSTRAINT pa_chk CHECK (id > 0)");
    try std.testing.expect(!ts.hasTag(alter, 'E'));
    const count = try ts.runSimple(link, aa, "SELECT count(*) FROM pa_t");
    try std.testing.expect(ts.showed(count, "1"));
    const dup = try ts.runSimple(link, aa, "INSERT INTO pa_t VALUES (2, 'x', 5)");
    try std.testing.expect(ts.hasTag(dup, 'E'));
}

test "a unique index over two columns with a WHERE enforces uniqueness of the pair for matching rows" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-partial-multi";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE pm_t(id int PRIMARY KEY, active boolean, tmpl int, indices varchar)");
    _ = try ts.runSimple(link, aa, "INSERT INTO pm_t VALUES (1, true, 1, 'a')");
    const created = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX pm_u ON pm_t (tmpl, indices) WHERE active IS TRUE");
    try std.testing.expect(!ts.hasTag(created, 'E'));
    const inactive = try ts.runSimple(link, aa, "INSERT INTO pm_t VALUES (2, false, 1, 'a')");
    try std.testing.expect(!ts.hasTag(inactive, 'E'));
    const nulled = try ts.runSimple(link, aa, "INSERT INTO pm_t VALUES (3, true, NULL, 'a')");
    try std.testing.expect(!ts.hasTag(nulled, 'E'));
    const other = try ts.runSimple(link, aa, "INSERT INTO pm_t VALUES (4, true, 1, 'b')");
    try std.testing.expect(!ts.hasTag(other, 'E'));
    const dup = try ts.runSimple(link, aa, "INSERT INTO pm_t VALUES (5, true, 1, 'a')");
    try std.testing.expect(ts.hasTag(dup, 'E'));
}

test "a rollback to a savepoint keeps writes made before it to other tables" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-rollback-other";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ro_a(id int)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE ro_b(id int)");
    _ = try ts.runSimple(link, aa, "BEGIN");
    _ = try ts.runSimple(link, aa, "INSERT INTO ro_a VALUES (1)");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s1");
    _ = try ts.runSimple(link, aa, "INSERT INTO ro_b VALUES (2)");
    _ = try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s1");
    _ = try ts.runSimple(link, aa, "COMMIT");
    const a_rows = try ts.runSimple(link, aa, "SELECT count(*) FROM ro_a");
    try std.testing.expect(ts.showed(a_rows, "1"));
    const b_rows = try ts.runSimple(link, aa, "SELECT count(*) FROM ro_b");
    try std.testing.expect(ts.showed(b_rows, "0"));
}

test "the same CHECK constraint name may be used on two tables and each is enforced" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-check-dup";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE cd_a(id int, n int)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE cd_b(id int, n int)");
    const first = try ts.runSimple(link, aa, "ALTER TABLE cd_a ADD CONSTRAINT name_check CHECK (n > 0)");
    try std.testing.expect(!ts.hasTag(first, 'E'));
    const second = try ts.runSimple(link, aa, "ALTER TABLE cd_b ADD CONSTRAINT name_check CHECK (n > 0)");
    try std.testing.expect(!ts.hasTag(second, 'E'));
    const bad = try ts.runSimple(link, aa, "INSERT INTO cd_b VALUES (1, -1)");
    try std.testing.expect(ts.hasTag(bad, 'E'));
}

test "adding a CHECK with a name already used on the same table fails" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-check-same";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE cs_a(id int, n int)");
    _ = try ts.runSimple(link, aa, "ALTER TABLE cs_a ADD CONSTRAINT dup_check CHECK (n > 0)");
    const again = try ts.runSimple(link, aa, "ALTER TABLE cs_a ADD CONSTRAINT dup_check CHECK (n > 1)");
    try std.testing.expect(ts.hasTag(again, 'E'));
}

test "a named CHECK commented with its definition is found in pg_constraint and pg_description" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-comment-constraint";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE cc_t(id int, n int)");
    _ = try ts.runSimple(link, aa, "ALTER TABLE cc_t ADD CONSTRAINT cc_pos CHECK (n > 0)");
    const comment = try ts.runSimple(link, aa, "COMMENT ON CONSTRAINT cc_pos ON cc_t IS 'CHECK (n > 0)'");
    try std.testing.expect(!ts.hasTag(comment, 'E'));
    const found = try ts.runSimple(link, aa, "SELECT d.description FROM pg_constraint c JOIN pg_description d ON c.oid = d.objoid WHERE c.conname = 'cc_pos'");
    try std.testing.expect(ts.showed(found, "CHECK (n > 0)"));
}

test "catalog lookups over many named constraints do not overflow the oid" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-many-constraints";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE mc_t(id int, n int)");
    var i: usize = 0;
    while (i < 12) : (i += 1) {
        const add = try std.fmt.allocPrint(aa, "ALTER TABLE mc_t ADD CONSTRAINT mc_{d} CHECK (n > {d})", .{ i, i });
        _ = try ts.runSimple(link, aa, add);
        const com = try std.fmt.allocPrint(aa, "COMMENT ON CONSTRAINT mc_{d} ON mc_t IS 'CHECK (n > {d})'", .{ i, i });
        _ = try ts.runSimple(link, aa, com);
    }
    const count = try ts.runSimple(link, aa, "SELECT count(*) FROM pg_constraint c JOIN pg_description d ON c.oid = d.objoid WHERE c.conname LIKE 'mc\\_%' ESCAPE '\\'");
    try std.testing.expect(!ts.hasTag(count, 'E'));
    try std.testing.expect(ts.showed(count, "12"));
}

test "a named UNIQUE added to an inheritance parent is found by its name and comment, so it is not added twice" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-parent-unique";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE pu_p(id int, path varchar)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE pu_c(extra int) INHERITS (pu_p)");
    _ = try ts.runSimple(link, aa, "ALTER TABLE pu_p ADD CONSTRAINT pu_p_path_unique UNIQUE(path)");
    _ = try ts.runSimple(link, aa, "COMMENT ON CONSTRAINT pu_p_path_unique ON pu_p IS 'UNIQUE(path)'");
    const again = try ts.runSimple(link, aa, "ALTER TABLE pu_p ADD CONSTRAINT pu_p_path_unique UNIQUE(path)");
    try std.testing.expect(ts.hasTag(again, 'E'));
    const found = try ts.runSimple(link, aa, "SELECT d.description FROM pg_constraint c JOIN pg_description d ON c.oid = d.objoid WHERE c.conname = 'pu_p_path_unique'");
    try std.testing.expect(ts.showed(found, "UNIQUE(path)"));
}

test "a column declared TEXT in CREATE TABLE reports the text type in pg_attribute" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-text-type";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE tx_t(id int, body text, note varchar)");
    _ = try ts.runSimple(link, aa, "ALTER TABLE tx_t ADD COLUMN extra text");
    _ = try ts.runSimple(link, aa, "ALTER TABLE tx_t ALTER COLUMN note TYPE text");
    const q = "SELECT a.attname || '=' || t.typname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_type t ON t.oid = a.atttypid WHERE c.relname = 'tx_t' AND a.attname IN ('body', 'extra', 'note') ORDER BY a.attname";
    const got = try ts.runSimple(link, aa, q);
    try std.testing.expect(ts.showed(got, "body=text"));
}

test "DROP CONSTRAINT removes a named CHECK, keeps the rows, and stops enforcing it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-drop-check";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE dc_t(id int, n int)");
    _ = try ts.runSimple(link, aa, "ALTER TABLE dc_t ADD CONSTRAINT dc_pos CHECK (n > 0)");
    _ = try ts.runSimple(link, aa, "INSERT INTO dc_t VALUES (1, 5)");
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO dc_t VALUES (2, -1)"), 'E'));
    const dropped = try ts.runSimple(link, aa, "ALTER TABLE dc_t DROP CONSTRAINT dc_pos");
    try std.testing.expect(!ts.hasTag(dropped, 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO dc_t VALUES (2, -1)"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM dc_t WHERE id = 1"), "1"));
}

test "SELECT star over a table with a partial unique index returns only its own columns" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-star-hidden";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE sh_t(id int PRIMARY KEY, res_model varchar, res_id int)");
    _ = try ts.runSimple(link, aa, "CREATE UNIQUE INDEX sh_u ON sh_t (res_id) WHERE res_model = 'x'");
    _ = try ts.runSimple(link, aa, "INSERT INTO sh_t VALUES (1, 'x', 5)");
    const got = try ts.runSimple(link, aa, "SELECT * FROM sh_t");
    var fields: u16 = 0;
    for (got) |m| {
        if (m.tag == 'T') fields = std.mem.readInt(u16, m.body[0..2], .big);
    }
    try std.testing.expectEqual(@as(u16, 3), fields);
}

test "DROP CONSTRAINT removes a named UNIQUE, keeps the rows, and stops enforcing it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-drop-unique";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE du_t(id int PRIMARY KEY, code varchar, CONSTRAINT du_t_code_key UNIQUE (code))");
    _ = try ts.runSimple(link, aa, "INSERT INTO du_t VALUES (1, 'a')");
    const dropped = try ts.runSimple(link, aa, "ALTER TABLE du_t DROP CONSTRAINT du_t_code_key");
    try std.testing.expect(!ts.hasTag(dropped, 'E'));
    const dup = try ts.runSimple(link, aa, "INSERT INTO du_t VALUES (2, 'a')");
    try std.testing.expect(!ts.hasTag(dup, 'E'));
    const got = try ts.runSimple(link, aa, "SELECT count(*) FROM du_t");
    try std.testing.expect(ts.showed(got, "2"));
}
