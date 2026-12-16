const std = @import("std");
const db = @import("db.zig");
const srv = @import("server.zig");
const ts = @import("test_support.zig");
const fk = @import("fk.zig");

test "a savepoint undoes the writes after it, after a unique violation, and keeps the writes before it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-savepoint";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE sp(id int PRIMARY KEY, v varchar)");
    _ = try ts.runSimple(link, aa, "BEGIN");
    _ = try ts.runSimple(link, aa, "INSERT INTO sp VALUES (1, 'before')");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s");
    _ = try ts.runSimple(link, aa, "INSERT INTO sp VALUES (2, 'inside')");
    const dup = try ts.runSimple(link, aa, "INSERT INTO sp VALUES (1, 'dup')");
    try std.testing.expect(ts.hasTag(dup, 'E'));
    const back = try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s");
    try std.testing.expect(!ts.hasTag(back, 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO sp VALUES (3, 'after')");
    _ = try ts.runSimple(link, aa, "COMMIT");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM sp"), "2"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT string_agg(v, ',' ORDER BY id) FROM sp"), "before,after"));

}

test "nested savepoints: ROLLBACK TO the inner one keeps the outer writes, RELEASE keeps the writes, and a table created inside is dropped" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-nested-savepoint";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE nest(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "BEGIN");
    _ = try ts.runSimple(link, aa, "SAVEPOINT a");
    _ = try ts.runSimple(link, aa, "INSERT INTO nest VALUES (1)");
    _ = try ts.runSimple(link, aa, "SAVEPOINT b");
    _ = try ts.runSimple(link, aa, "INSERT INTO nest VALUES (2)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE temp_in_b(x int)");
    _ = try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT b");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'temp_in_b'"), "0"));
    _ = try ts.runSimple(link, aa, "RELEASE SAVEPOINT a");
    _ = try ts.runSimple(link, aa, "COMMIT");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT string_agg(id::varchar, ',') FROM nest"), "1"));
    try std.testing.expect(!ts.showed(try ts.runSimple(link, aa, "SELECT string_agg(id::varchar, ',') FROM nest"), "2"));

}

test "a unique violation is reported with SQLSTATE 23505" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-23505";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE uq(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "INSERT INTO uq VALUES (1)");
    const dup = try ts.runSimple(link, aa, "INSERT INTO uq VALUES (1)");
    var code_ok = false;
    for (dup) |m| {
        if (m.tag == 'E' and std.mem.indexOf(u8, m.body, "C23505\x00") != null) code_ok = true;
    }
    try std.testing.expect(code_ok);

}

test "ALTER TABLE ADD CONSTRAINT UNIQUE and CHECK apply to the rows written afterwards" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-alter-constraint";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE cn(id int PRIMARY KEY, code varchar)");
    _ = try ts.runSimple(link, aa, "INSERT INTO cn VALUES (1, 'a')");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE cn ADD CONSTRAINT cn_code_uq UNIQUE (code)"), 'E'));
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO cn VALUES (2, 'a')"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE cn ADD CONSTRAINT cn_pos CHECK (id > 0)"), 'E'));
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO cn VALUES (-5, 'z')"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO cn VALUES (3, 'c')"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM cn"), "2"));

}

test "an ALTER TABLE ADD CONSTRAINT inside a savepoint is undone by ROLLBACK TO" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-alter-savepoint";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE cs(id int PRIMARY KEY, code varchar)");
    _ = try ts.runSimple(link, aa, "INSERT INTO cs VALUES (1, 'a')");
    _ = try ts.runSimple(link, aa, "BEGIN");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE cs ADD CONSTRAINT cs_uq UNIQUE (code)"), 'E'));
    _ = try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO cs VALUES (2, 'a')"), 'E'));
    _ = try ts.runSimple(link, aa, "COMMIT");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM cs"), "2"));

}

test "a table created INHERITS another: the parent reads its own rows and the child's, and writes through it reach the child" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-inherits";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE inh_p(id int PRIMARY KEY, name varchar)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE TABLE inh_c(extra int, PRIMARY KEY (id)) INHERITS (inh_p)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO inh_c (id, name, extra) VALUES (1, 'a', 10)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO inh_p VALUES (2, 'b')"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM inh_p"), "2"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT string_agg(name, ',' ORDER BY id) FROM inh_p"), "a,b"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM inh_c"), "1"));
    try std.testing.expect(ts.commandTagIs(try ts.runSimple(link, aa, "UPDATE inh_p SET name = 'z' WHERE id = 1"), "UPDATE 1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT name FROM inh_c"), "z"));
    try std.testing.expect(ts.commandTagIs(try ts.runSimple(link, aa, "DELETE FROM inh_p WHERE id = 2"), "DELETE 1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM inh_p"), "1"));

}

test "a column added to an inheritance parent is added to its children, and the parent reads it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-inherit-column";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE col_p(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE col_c(extra int) INHERITS (col_p)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE col_p ADD COLUMN note varchar"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO col_p (id, note) VALUES (1, 'n1')"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO col_c (id, note, extra) VALUES (2, 'n2', 5)"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT string_agg(note, ',' ORDER BY id) FROM col_p"), "n1,n2"));

}

test "a simple query with several statements runs them in order, and stops at the first error" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-multi";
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
    const script = "CREATE TABLE ms1(id int PRIMARY KEY); INSERT INTO ms1 VALUES (1); CREATE TABLE ms2(x int) INHERITS (ms1); INSERT INTO ms1 VALUES (2); SELECT count(*) FROM ms1; SELECT * FROM no_such_table; INSERT INTO ms1 VALUES (3)";
    const msgs = try ts.runSimple(link, aa, script);
    try std.testing.expect(ts.hasTag(msgs, 'E'));
    try std.testing.expect(ts.commandTagIs(msgs, "CREATE TABLE"));
    try std.testing.expect(ts.commandTagIs(msgs, "INSERT 0 1"));
    try std.testing.expect(!ts.commandTagIs(msgs, "INSERT 0 3"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM ms1"), "2"));

}

test "comments before a statement are ignored, so SERIAL is still rewritten" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-comments";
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
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "-- Pure SQL\n/* block */ CREATE TABLE cm(id serial primary key, v varchar)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO cm (v) VALUES ('a')"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT max(id) FROM cm"), "1"));

}

test "ON DELETE CASCADE removes the referencing rows, SET NULL clears them, and the cascade goes on down the chain" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-actions";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE fk_p(id int PRIMARY KEY)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE TABLE fk_c(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES fk_p(id) ON DELETE CASCADE)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE TABLE fk_s(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES fk_p(id) ON DELETE SET NULL)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE TABLE fk_g(id int PRIMARY KEY, cid int, FOREIGN KEY (cid) REFERENCES fk_c(id) ON DELETE CASCADE)"), 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO fk_p VALUES (1), (2)");
    _ = try ts.runSimple(link, aa, "INSERT INTO fk_c VALUES (10, 1), (11, 2)");
    _ = try ts.runSimple(link, aa, "INSERT INTO fk_s VALUES (20, 1), (21, 2)");
    _ = try ts.runSimple(link, aa, "INSERT INTO fk_g VALUES (30, 10)");
    try std.testing.expect(ts.commandTagIs(try ts.runSimple(link, aa, "DELETE FROM fk_p WHERE id = 1"), "DELETE 1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM fk_c"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM fk_g"), "0"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM fk_s WHERE pid IS NULL"), "1"));

}

test "a column-level REFERENCES with ON DELETE CASCADE is registered too" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-column";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE cl_p(id int PRIMARY KEY)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE TABLE IF NOT EXISTS cl_c(id serial primary key, pid integer not null REFERENCES cl_p(id) ON DELETE CASCADE, name varchar)"), 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO cl_p VALUES (1), (2)");
    _ = try ts.runSimple(link, aa, "INSERT INTO cl_c (pid, name) VALUES (1, 'a'), (2, 'b')");
    try std.testing.expect(ts.commandTagIs(try ts.runSimple(link, aa, "DELETE FROM cl_p WHERE id = 1"), "DELETE 1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM cl_c"), "1"));

}

test "ALTER TABLE ADD UNIQUE and ADD FOREIGN KEY without a name, and a constraint on an inheritance parent" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-unnamed-alter";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE un_p(id int PRIMARY KEY, code varchar)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE un_c(id int PRIMARY KEY, pid int, code varchar)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE un_c ADD UNIQUE (code)"), 'E'));
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO un_c VALUES (1, 1, 'x'), (2, 1, 'x')"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE un_c ADD FOREIGN KEY (pid) REFERENCES un_p(id) ON DELETE CASCADE"), 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO un_p VALUES (7, 'p')");
    _ = try ts.runSimple(link, aa, "INSERT INTO un_c VALUES (3, 7, 'y')");
    try std.testing.expect(ts.commandTagIs(try ts.runSimple(link, aa, "DELETE FROM un_p WHERE id = 7"), "DELETE 1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM un_c WHERE pid = 7"), "0"));
    _ = try ts.runSimple(link, aa, "CREATE TABLE un_ip(id int, code varchar)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE un_ic(extra int) INHERITS (un_ip)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE un_ip ADD CONSTRAINT un_ip_code_uq UNIQUE (code)"), 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO un_ip VALUES (1, 'a')");
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO un_ip VALUES (2, 'a')"), 'E'));

}

test "ALTER TABLE ADD CONSTRAINT on a table that a foreign key references keeps the references and the rows" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-referenced-alter";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE rf_p(id int PRIMARY KEY, code varchar)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE rf_c(id int PRIMARY KEY, pid int REFERENCES rf_p(id))");
    _ = try ts.runSimple(link, aa, "INSERT INTO rf_p VALUES (1, 'a')");
    _ = try ts.runSimple(link, aa, "INSERT INTO rf_c VALUES (10, 1)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE rf_p ADD CONSTRAINT rf_p_code_uq UNIQUE (code)"), 'E'));
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO rf_p VALUES (2, 'a')"), 'E'));
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO rf_c VALUES (11, 99)"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM rf_c"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM rf_p"), "1"));

}

test "DELETE through an inheritance parent also cascades to a foreign key of the child" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-inherit-fk";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ifk_p(id int PRIMARY KEY, name varchar)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE ifk_c(extra int, PRIMARY KEY (id)) INHERITS (ifk_p)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE ifk_ref(id int PRIMARY KEY, pid int REFERENCES ifk_c(id) ON DELETE CASCADE)");
    _ = try ts.runSimple(link, aa, "INSERT INTO ifk_c (id, name, extra) VALUES (1, 'a', 1), (2, 'b', 2)");
    _ = try ts.runSimple(link, aa, "INSERT INTO ifk_ref VALUES (10, 1), (11, 2)");
    try std.testing.expect(ts.commandTagIs(try ts.runSimple(link, aa, "DELETE FROM ifk_p WHERE id = 1"), "DELETE 1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM ifk_ref"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM ifk_p"), "1"));

}

test "ON DELETE RESTRICT refuses the delete, and ON UPDATE clauses are accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-restrict";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE rs_p(id int PRIMARY KEY)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE TABLE rs_c(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES rs_p(id) ON DELETE RESTRICT ON UPDATE CASCADE)"), 'E'));
    _ = try ts.runSimple(link, aa, "INSERT INTO rs_p VALUES (1)");
    _ = try ts.runSimple(link, aa, "INSERT INTO rs_c VALUES (5, 1)");
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "DELETE FROM rs_p WHERE id = 1"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM rs_p"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM rs_c"), "1"));

}

test "an index survives the rebuild of its table by ALTER TABLE ADD CONSTRAINT, and literals keep -- and ; inside them" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-index-literal";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ix_t(id int PRIMARY KEY, code varchar)");
    _ = try ts.runSimple(link, aa, "CREATE INDEX ix_code ON ix_t(code)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE ix_t ADD CONSTRAINT ix_t_code_uq UNIQUE (code)"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM duckdb_indexes() WHERE index_name = 'ix_code'"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM duckdb_constraints() WHERE table_name = 'ix_t' AND constraint_type = 'UNIQUE'"), "1"));
    _ = try ts.runSimple(link, aa, "INSERT INTO ix_t VALUES (1, 'a -- b; c')");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT code FROM ix_t WHERE id = 1"), "a -- b; c"));

}

test "a savepoint that drops a table is not undone for the drop, and SAVEPOINT is refused in the extended protocol" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-savepoint-limits";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE dl_t(id int)");
    _ = try ts.runSimple(link, aa, "BEGIN");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s");
    _ = try ts.runSimple(link, aa, "DROP TABLE dl_t");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s"), 'E'));
    _ = try ts.runSimple(link, aa, "COMMIT");
    const ext = try ts.extendedExec(link, aa, "SAVEPOINT x", &.{});
    try std.testing.expect(ts.hasTag(ext, 'E'));

}

test "foreign keys are checked by the server: a cascade works inside BEGIN, and violations are SQLSTATE 23503" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-server";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE fs_p(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE fs_c(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES fs_p(id) ON DELETE CASCADE)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE fs_r(id int PRIMARY KEY, pid int, FOREIGN KEY (pid) REFERENCES fs_p(id) ON DELETE RESTRICT)");
    _ = try ts.runSimple(link, aa, "INSERT INTO fs_p VALUES (1), (2)");
    _ = try ts.runSimple(link, aa, "INSERT INTO fs_c VALUES (10, 1)");
    _ = try ts.runSimple(link, aa, "INSERT INTO fs_r VALUES (20, 2)");

    const missing = try ts.runSimple(link, aa, "INSERT INTO fs_c VALUES (11, 99)");
    try std.testing.expect(ts.hasTag(missing, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, missing[0].body, "C23503\x00") != null or std.mem.indexOf(u8, missing[1].body, "C23503\x00") != null);
    _ = try ts.runSimple(link, aa, "ROLLBACK");

    _ = try ts.runSimple(link, aa, "BEGIN");
    try std.testing.expect(ts.commandTagIs(try ts.runSimple(link, aa, "DELETE FROM fs_p WHERE id = 1"), "DELETE 1"));
    _ = try ts.runSimple(link, aa, "COMMIT");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM fs_c"), "0"));

    const restricted = try ts.runSimple(link, aa, "DELETE FROM fs_p WHERE id = 2");
    try std.testing.expect(ts.hasTag(restricted, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, restricted[0].body, "C23503\x00") != null or std.mem.indexOf(u8, restricted[1].body, "C23503\x00") != null);
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM fs_p"), "1"));

}

test "a column-level REFERENCES without a column list keeps the columns after it, and is enforced on the parent's key" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-nolist";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE nl_cat(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE nl_mod(id int NOT NULL, parent_id int REFERENCES nl_cat ON DELETE SET NULL, description varchar, active boolean DEFAULT (1 = 1), PRIMARY KEY (id))");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'nl_mod' AND column_name = 'description'"), "1"));
    _ = try ts.runSimple(link, aa, "INSERT INTO nl_cat VALUES (1)");
    _ = try ts.runSimple(link, aa, "INSERT INTO nl_mod (id, parent_id, description) VALUES (5, 1, 'd')");
    const missing = try ts.runSimple(link, aa, "INSERT INTO nl_mod (id, parent_id) VALUES (6, 42)");
    try std.testing.expect(ts.hasTag(missing, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, missing[0].body, "C23503\x00") != null or std.mem.indexOf(u8, missing[1].body, "C23503\x00") != null);
    _ = try ts.runSimple(link, aa, "DELETE FROM nl_cat WHERE id = 1");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT parent_id FROM nl_mod WHERE id = 5"), ""));

}

test "ALTER TABLE ADD FOREIGN KEY is refused while a row refers to a missing parent, as in Postgres" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-fk-validate";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE vf_p(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE vf_c(id int PRIMARY KEY, pid int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO vf_c VALUES (1, 99)");
    const add = try ts.runSimple(link, aa, "ALTER TABLE vf_c ADD CONSTRAINT vf_c_pid_fk FOREIGN KEY (pid) REFERENCES vf_p(id)");
    try std.testing.expect(ts.hasTag(add, 'E'));
    try std.testing.expect(std.mem.indexOf(u8, add[0].body, "C23503\x00") != null or std.mem.indexOf(u8, add[1].body, "C23503\x00") != null);
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM vf_c"), "1"));

}

test "jsonb casts in DML work, and ON CONFLICT merges the keys of a jsonb column as Postgres does" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const dir = "pgs-test-jsonb";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE jb(id int PRIMARY KEY, name jsonb)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO jb (id, name) VALUES (1, '{\"en_US\": \"Base\"}'::jsonb)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO jb (id, name) VALUES (1, '{\"fr_FR\": \"Co so\"}'::jsonb) ON CONFLICT (id) DO UPDATE SET name = COALESCE(\"jb\".\"name\", '{}'::jsonb) || EXCLUDED.\"name\""), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT json_extract_string(name, '$.en_US') || '|' || json_extract_string(name, '$.fr_FR') FROM jb WHERE id = 1"), "Base|Co so"));

}

test "ROLLBACK TO after an error keeps the table, its column and its index created before the savepoint" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-rollback-ddl";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE rk_t(id int PRIMARY KEY)");
    _ = try ts.runSimple(link, aa, "ALTER TABLE rk_t ADD COLUMN note varchar");
    _ = try ts.runSimple(link, aa, "CREATE INDEX rk_ix ON rk_t(note)");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s1");
    _ = try ts.runSimple(link, aa, "INSERT INTO rk_t VALUES (1, 'a')");
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "SELECT nosuch_fn(1)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s1"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM rk_t"), "0"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'rk_t' AND column_name = 'note'"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM duckdb_indexes() WHERE index_name = 'rk_ix'"), "1"));
    _ = try ts.runSimple(link, aa, "COMMIT");

}

test "ROLLBACK TO replays the sequence of a SERIAL column created before the savepoint" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-rollback-serial";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE rs_t(id SERIAL PRIMARY KEY, note varchar)");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s1");
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "SELECT nosuch_fn(1)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s1"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO rs_t(note) VALUES ('a')"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM rs_t"), "1"));
    _ = try ts.runSimple(link, aa, "COMMIT");

}

test "ROLLBACK TO replays the sequence of a SERIAL column in a table with a foreign key" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-rollback-serial-fk";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE rs_t(id SERIAL PRIMARY KEY, parent_id int REFERENCES rs_t(id))");
    _ = try ts.runSimple(link, aa, "SAVEPOINT s1");
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "SELECT nosuch_fn(1)"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ROLLBACK TO SAVEPOINT s1"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO rs_t(parent_id) VALUES (NULL)"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM rs_t"), "1"));
    _ = try ts.runSimple(link, aa, "COMMIT");

}

test "ALTER TABLE with several actions separated by commas runs each action" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-multi-alter";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ma_t(c varchar DEFAULT 'x', n int)");
    _ = try ts.runSimple(link, aa, "INSERT INTO ma_t VALUES ('5', 1)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE ma_t ALTER COLUMN c DROP DEFAULT, ALTER COLUMN c TYPE varchar USING c::varchar"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE ma_t ADD COLUMN x int, ALTER COLUMN n SET DEFAULT 7, ALTER COLUMN c SET NOT NULL"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM ma_t WHERE c = '5'"), "1"));

}

test "an unbounded numeric column keeps small fractions such as 0.0001" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-numeric-scale";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE nm_t(x numeric, y numeric(12,6))");
    _ = try ts.runSimple(link, aa, "INSERT INTO nm_t VALUES (0.0001, 0.0001)");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM nm_t WHERE x = 0.0001"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM nm_t WHERE y = 0.0001"), "1"));
}

test "ALTER COLUMN TYPE on a table with an index keeps the index" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-alter-type-index";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE ati_t(a int, n varchar)");
    _ = try ts.runSimple(link, aa, "CREATE INDEX ati_t_a ON ati_t(a)");
    _ = try ts.runSimple(link, aa, "INSERT INTO ati_t VALUES (1, 'x')");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE ati_t ALTER COLUMN n TYPE varchar"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM duckdb_indexes() WHERE table_name = 'ati_t'"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM ati_t WHERE a = 1"), "1"));
}

test "ALTER COLUMN TYPE inside a transaction on a table with an index succeeds" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-alter-type-txn-index";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE attx_t(id int PRIMARY KEY, n varchar DEFAULT 'x')");
    _ = try ts.runSimple(link, aa, "CREATE INDEX attx_t_n ON attx_t(n)");
    _ = try ts.runSimple(link, aa, "INSERT INTO attx_t(id, n) VALUES (1, 'a')");
    _ = try ts.runSimple(link, aa, "BEGIN");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE attx_t ALTER COLUMN n DROP DEFAULT, ALTER COLUMN n TYPE JSON USING CASE WHEN n IS NOT NULL THEN json_object('en_US', n::varchar) END"), 'E'));
    _ = try ts.runSimple(link, aa, "COMMIT");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM duckdb_indexes() WHERE table_name = 'attx_t'"), "1"));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM attx_t WHERE id = 1"), "1"));
}

test "ALTER COLUMN TYPE on an INHERITS child keeps the parent view working" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-alter-type-child";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE atc_p(id int PRIMARY KEY, n varchar DEFAULT 'x')");
    _ = try ts.runSimple(link, aa, "CREATE TABLE atc_c(primary key(id)) INHERITS (atc_p)");
    _ = try ts.runSimple(link, aa, "CREATE INDEX atc_c_n ON atc_c(n)");
    _ = try ts.runSimple(link, aa, "INSERT INTO atc_c(id, n) VALUES (1, 'a')");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE atc_c ALTER COLUMN n DROP DEFAULT, ALTER COLUMN n TYPE JSON USING json_object('en_US', n::varchar)"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM atc_p"), "1"));
}

test "SET NOT NULL on a table with an index keeps the index and enforces the constraint" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-set-not-null-index";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE snn_t(id int, n varchar)");
    _ = try ts.runSimple(link, aa, "CREATE INDEX snn_t_id ON snn_t(id)");
    _ = try ts.runSimple(link, aa, "INSERT INTO snn_t VALUES (1, 'a')");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE snn_t ALTER COLUMN n SET NOT NULL"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM duckdb_indexes() WHERE table_name = 'snn_t'"), "1"));
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO snn_t VALUES (2, NULL)"), 'E'));
}

test "SET NOT NULL on an INHERITS parent reaches an indexed child" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-parent-not-null-index";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE pnn_p(id int PRIMARY KEY, n varchar)");
    _ = try ts.runSimple(link, aa, "CREATE TABLE pnn_c(primary key(id)) INHERITS (pnn_p)");
    _ = try ts.runSimple(link, aa, "CREATE INDEX pnn_c_n ON pnn_c(n)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE pnn_p ALTER COLUMN n SET NOT NULL"), 'E'));
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO pnn_p(id, n) VALUES (9, NULL)"), 'E'));
}

test "ALTER COLUMN TYPE on a column with a CHECK constraint keeps the check" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-alter-type-check";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE atk_t(id int, n varchar CHECK (n <> ''))");
    _ = try ts.runSimple(link, aa, "INSERT INTO atk_t VALUES (1, 'a')");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "ALTER TABLE atk_t ALTER COLUMN n TYPE TEXT USING n::text"), 'E'));
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT count(*) FROM atk_t"), "1"));
    try std.testing.expect(ts.hasTag(try ts.runSimple(link, aa, "INSERT INTO atk_t VALUES (2, '')"), 'E'));
}

test "a multi-column non-unique partial index with WHERE revoked IS NOT TRUE is accepted" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-partial-composite-index";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE rdl(session_identifier varchar, ip_address varchar, user_agent varchar, id int, revoked boolean)");
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE INDEX rdl_composite ON rdl (session_identifier, ip_address, user_agent, id) WHERE revoked IS NOT TRUE"), 'E'));
    try std.testing.expect(!ts.hasTag(try ts.runSimple(link, aa, "CREATE INDEX rdl_revoked ON rdl (revoked) WHERE revoked IS NOT TRUE"), 'E'));
}

test "converting an indexed text column holding XML to a translated jsonb keeps the XML" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;

    const dir = "pgs-test-convert-xml-jsonb";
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
    _ = try ts.runSimple(link, aa, "CREATE TABLE cxj(id int PRIMARY KEY, name varchar, arch varchar)");
    _ = try ts.runSimple(link, aa, "CREATE INDEX cxj_name ON cxj(name)");
    _ = try ts.runSimple(link, aa, "INSERT INTO cxj VALUES (1, 'v', '<data><field name=\"x\">a &amp; b</field></data>')");
    _ = try ts.runSimple(link, aa, "ALTER TABLE cxj ALTER COLUMN arch DROP DEFAULT, ALTER COLUMN arch TYPE JSON USING CASE WHEN arch IS NOT NULL THEN jsonb_build_object('en_US', arch::varchar) END");
    try std.testing.expect(ts.showed(try ts.runSimple(link, aa, "SELECT arch->>'en_US' FROM cxj WHERE id = 1"), "<data><field name=\"x\">a &amp; b</field></data>"));
}

test "stripping a CREATE TABLE with no foreign key returns a copy the caller owns" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const sql = try aa.dupe(u8, "CREATE TABLE plain_t (id int PRIMARY KEY, name varchar)");
    const stripped = try fk.stripForeignKeys(aa, sql);
    try std.testing.expectEqualStrings(sql, stripped);
    try std.testing.expect(stripped.ptr != sql.ptr);
}
