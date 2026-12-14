//! Savepoints on compat tables (P7 of the plan): ROLLBACK TO SAVEPOINT takes back what the
//! rolled back part of the transaction did to the rows in DuckDB (INSERT, UPDATE, DELETE,
//! ON CONFLICT, COPY, TRUNCATE, ADD COLUMN), and so does an error caught by a PL/pgSQL
//! EXCEPTION block. An error inside DuckDB itself spoils the DuckDB transaction; a rollback
//! to a savepoint must bring it back too.
//!
//! The same script runs in a managed database and in a plain one; psql must print the same.
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");

const managed = "odoo_like";
const plain = "plain_pg";

const script =
    \\SET TimeZone = 'UTC';
    \\CREATE TABLE s(id int PRIMARY KEY, v text, n int CHECK (n >= 0), tags int[]);
    \\CREATE TABLE nopk(a int, b text);
    \\INSERT INTO s VALUES (1, 'one', 1, '{1}'), (2, 'two', 2, '{2}'), (3, 'three', 3, NULL);
    \\INSERT INTO nopk VALUES (1, 'x'), (2, 'y');
    \\
    \\\echo == rolled back: insert, update, delete
    \\BEGIN;
    \\INSERT INTO s VALUES (4, 'four', 4, NULL);
    \\SAVEPOINT a;
    \\INSERT INTO s VALUES (5, 'five', 5, NULL);
    \\UPDATE s SET v = 'ONE', tags = '{9,9}' WHERE id = 1;
    \\UPDATE s SET n = n + 10 WHERE id = 4;
    \\DELETE FROM s WHERE id = 2;
    \\DELETE FROM nopk WHERE a = 1;
    \\UPDATE nopk SET b = 'z';
    \\SELECT * FROM s ORDER BY id;
    \\ROLLBACK TO SAVEPOINT a;
    \\SELECT * FROM s ORDER BY id;
    \\SELECT * FROM nopk ORDER BY a;
    \\INSERT INTO s VALUES (6, 'six', 6, NULL);
    \\UPDATE s SET v = 'TWO' WHERE id = 2;
    \\COMMIT;
    \\SELECT * FROM s ORDER BY id;
    \\SELECT * FROM nopk ORDER BY a;
    \\
    \\\echo == nested savepoints, released and rolled back
    \\BEGIN;
    \\UPDATE s SET n = 100 WHERE id = 1;
    \\SAVEPOINT a;
    \\UPDATE s SET n = 200 WHERE id = 1;
    \\SAVEPOINT b;
    \\UPDATE s SET n = 300 WHERE id = 1;
    \\DELETE FROM s WHERE id = 1;
    \\RELEASE SAVEPOINT b;
    \\SELECT id, n FROM s ORDER BY id;
    \\SAVEPOINT c;
    \\INSERT INTO s VALUES (1, 'again', 1, NULL);
    \\ROLLBACK TO SAVEPOINT c;
    \\SELECT id, n FROM s ORDER BY id;
    \\ROLLBACK TO SAVEPOINT a;
    \\SELECT id, n FROM s ORDER BY id;
    \\SAVEPOINT d;
    \\UPDATE s SET n = 400 WHERE id = 1;
    \\RELEASE SAVEPOINT d;
    \\COMMIT;
    \\SELECT id, n FROM s ORDER BY id;
    \\
    \\\echo == an error in a savepoint, then going on
    \\BEGIN;
    \\SAVEPOINT a;
    \\INSERT INTO s VALUES (7, 'seven', 7, NULL);
    \\UPDATE s SET n = -1 WHERE id = 3;
    \\ROLLBACK TO SAVEPOINT a;
    \\SAVEPOINT b;
    \\INSERT INTO s VALUES (8, 'eight', 8, NULL), (9, 'nine', NULL, NULL);
    \\INSERT INTO s VALUES (10, NULL, -5, NULL);
    \\ROLLBACK TO SAVEPOINT b;
    \\INSERT INTO s VALUES (11, 'eleven', 11, NULL);
    \\COMMIT;
    \\SELECT id, v, n FROM s ORDER BY id;
    \\
    \\\echo == ON CONFLICT, COPY and TRUNCATE in a savepoint
    \\BEGIN;
    \\SAVEPOINT a;
    \\INSERT INTO s VALUES (1, 'conflict', 0, NULL) ON CONFLICT (id) DO UPDATE SET v = excluded.v;
    \\COPY nopk FROM STDIN (DELIMITER ',');
    \\3,copied
    \\4,copied
    \\\.
    \\SELECT * FROM nopk ORDER BY a;
    \\ROLLBACK TO a;
    \\SAVEPOINT b;
    \\TRUNCATE nopk;
    \\INSERT INTO nopk VALUES (9, 'after truncate');
    \\SELECT * FROM nopk ORDER BY a;
    \\ROLLBACK TO b;
    \\SELECT * FROM nopk ORDER BY a;
    \\SELECT id, v FROM s WHERE id = 1;
    \\COMMIT;
    \\SELECT * FROM nopk ORDER BY a;
    \\
    \\\echo == a new table and a new column in a savepoint
    \\BEGIN;
    \\SAVEPOINT a;
    \\CREATE TABLE gone(x int);
    \\INSERT INTO gone VALUES (1);
    \\ALTER TABLE s ADD COLUMN extra int DEFAULT 7;
    \\UPDATE s SET extra = 8 WHERE id = 1;
    \\SELECT id, extra FROM s ORDER BY id;
    \\ROLLBACK TO a;
    \\SELECT count(*) FROM pg_class WHERE relname = 'gone';
    \\SELECT * FROM s ORDER BY id;
    \\CREATE TABLE kept(x int);
    \\SAVEPOINT b;
    \\INSERT INTO kept VALUES (1), (2);
    \\ROLLBACK TO b;
    \\INSERT INTO kept VALUES (3);
    \\COMMIT;
    \\SELECT * FROM kept;
    \\
    \\\echo == PL/pgSQL EXCEPTION blocks
    \\DO $$
    \\BEGIN
    \\  INSERT INTO s VALUES (20, 'twenty', 20, NULL);
    \\  BEGIN
    \\    INSERT INTO s VALUES (21, 'twenty-one', 21, NULL);
    \\    UPDATE s SET v = 'changed' WHERE id = 20;
    \\    RAISE EXCEPTION 'boom';
    \\  EXCEPTION WHEN others THEN
    \\    RAISE NOTICE 'caught %', SQLERRM;
    \\  END;
    \\  INSERT INTO s VALUES (22, 'twenty-two', 22, NULL);
    \\END $$;
    \\SELECT id, v FROM s WHERE id >= 20 ORDER BY id;
    \\
    \\\echo == an error inside DuckDB, caught, then going on
    \\SET duckpg.query = on;
    \\BEGIN;
    \\INSERT INTO s VALUES (30, '30', 30, NULL);
    \\DO $$
    \\DECLARE t int;
    \\BEGIN
    \\  BEGIN
    \\    INSERT INTO s VALUES (31, 'x', 31, NULL);
    \\    SELECT sum(n / (n - 31)) INTO t FROM s WHERE id >= 30;
    \\  EXCEPTION WHEN others THEN
    \\    RAISE NOTICE 'caught';
    \\  END;
    \\END $$;
    \\SELECT id, v FROM s WHERE id >= 30 ORDER BY id;
    \\UPDATE s SET v = '300' WHERE id = 30;
    \\COMMIT;
    \\SELECT id, v FROM s WHERE id >= 30 ORDER BY id;
    \\RESET duckpg.query;
    \\
    \\\echo == many rows
    \\BEGIN;
    \\INSERT INTO nopk SELECT g, 'g' || g FROM generate_series(100, 2099) g;
    \\SAVEPOINT a;
    \\UPDATE nopk SET b = 'u' WHERE a % 2 = 0;
    \\DELETE FROM nopk WHERE a % 3 = 0;
    \\INSERT INTO nopk SELECT g, 'h' FROM generate_series(5000, 5999) g;
    \\ROLLBACK TO a;
    \\SELECT count(*), count(*) FILTER (WHERE b = 'u'), min(a), max(a) FROM nopk;
    \\COMMIT;
    \\SELECT count(*), sum(a) FROM nopk;
    \\
;

test "savepoints on compat tables: ROLLBACK TO and EXCEPTION blocks take back the rows in DuckDB" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_savepoint");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, managed));
    try c.start();
    for ([_][]const u8{ managed, plain }) |name|
        _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'", .{name}));

    const file = try c.writeWork("savepoint.sql", script);
    const want = try c.psqlScript(plain, file);
    const got = try c.psqlScript(managed, file);
    try cl.expect(std.mem.eql(u8, want.out, got.out), "output differs\n--- Postgres\n{s}\n--- compat\n{s}\n--- compat errors\n{s}", .{ want.out, got.out, got.err });
    try cl.expect(std.mem.eql(u8, want.err, got.err), "errors differ\n--- Postgres\n{s}\n--- compat\n{s}", .{ want.err, got.err });

    // The query that fails in the script runs in DuckDB (so DuckDB's transaction failed).
    const plan = try c.psql(managed, "SET duckpg.query = on; EXPLAIN SELECT sum(n / (n - 31)) FROM s WHERE id >= 30");
    try cl.expect(std.mem.indexOf(u8, plan, "DuckQuery") != null, "the failing query does not run in DuckDB:\n{s}", .{plan});

    const size = try c.psql(managed, "SELECT sum(pg_relation_size(oid)) FROM pg_class WHERE relname IN ('s', 'nopk', 'kept')");
    try cl.expect(std.mem.eql(u8, size, "0"), "compat tables have rows in Postgres: {s}", .{size});
    failed = false;
}
