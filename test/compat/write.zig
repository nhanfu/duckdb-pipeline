//! Writes to compat tables go to DuckDB (P5 of the plan): INSERT, UPDATE, DELETE, ON CONFLICT,
//! RETURNING, INSERT ... SELECT, writable WITH, COPY FROM, TRUNCATE and ADD COLUMN ... DEFAULT
//! on a table that has rows.
//!
//! The same script runs in a managed database and in a plain one (not managed: Postgres keeps
//! its rows itself), and psql must print the same things in both: rows, RETURNING, command
//! tags and error messages. The managed tables must keep no rows in Postgres.
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");

const managed = "odoo_like";
const plain = "plain_pg";

fn conf(a: std.mem.Allocator) ![]const u8 {
    return h.compatConf(a, managed);
}

fn createBoth(c: *cl.Cluster) !void {
    for ([_][]const u8{ managed, plain }) |name|
        _ = try c.psql("postgres", try std.fmt.allocPrint(c.gpa, "CREATE DATABASE {s} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'", .{name}));
}

/// Runs `script` in both databases and expects the same output and errors.
fn sameInBoth(c: *cl.Cluster, name: []const u8, script: []const u8) !void {
    const file = try c.writeWork(name, script);
    const want = try c.psqlScript(plain, file);
    const got = try c.psqlScript(managed, file);
    try cl.expect(std.mem.eql(u8, want.out, got.out), "{s}: output differs\n--- Postgres\n{s}\n--- compat\n{s}\n--- compat errors\n{s}", .{ name, want.out, got.out, got.err });
    try cl.expect(std.mem.eql(u8, want.err, got.err), "{s}: errors differ\n--- Postgres\n{s}\n--- compat\n{s}", .{ name, want.err, got.err });
}

const setup_sql =
    \\SET TimeZone = 'UTC';
    \\CREATE TABLE w(id serial PRIMARY KEY, name varchar NOT NULL, qty int DEFAULT 1, price numeric(12,2),
    \\  amount numeric, ratio float8, active bool DEFAULT true, created timestamp DEFAULT '2024-01-01 08:00',
    \\  day date, note text, code char(3), tags text[], ids int[], data jsonb, b bytea, iv interval, u uuid,
    \\  tz timestamptz, t time, f4 real,
    \\  total numeric(14,2) GENERATED ALWAYS AS (qty * price) STORED,
    \\  CONSTRAINT qty_floor CHECK (qty > -100));
    \\CREATE UNIQUE INDEX w_name_code ON w(name, code);
    \\CREATE TABLE src(id int, v text);
    \\CREATE TABLE tags(id int PRIMARY KEY, name text, active bool);
    \\CREATE UNIQUE INDEX tags_lower ON tags(lower(name)) WHERE active;
    \\
;

const insert_sql = setup_sql ++
    \\INSERT INTO w(name, qty, price, amount, ratio, day, note, code, tags, ids, data, b, iv, u, tz, t, f4) VALUES
    \\  ('alpha', 3, 10.5, 1.5, 0.1, '2024-01-05', NULL, 'ab', '{"a b","x,y",NULL}', '{1,NULL,3}',
    \\   '{"b": 1, "a": [true]}', '\x00ff', '1 year 2 mons 3 days 04:05:06.5', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
    \\   '2024-03-01 10:00:00+07', '04:05:06', 1.5),
    \\  ('Việt Nam', -7, 0, -3.25, -1e10, '1999-12-31', 'x', 'cd', '{}', '{4}', '[1, "two", null]', '', '-1 days', NULL,
    \\   NULL, '23:59:59.999999', -0.25)
    \\  RETURNING id, name, qty, price, total, active, created;
    \\INSERT INTO w(name) VALUES ('beta') RETURNING *;
    \\INSERT INTO w(name, qty) VALUES (NULL, 1);
    \\INSERT INTO w(name, qty) VALUES ('low', -500);
    \\INSERT INTO w(name, total) VALUES ('gen', 5);
    \\SELECT * FROM w ORDER BY id;
    \\BEGIN;
    \\INSERT INTO w(name) VALUES ('rolled back');
    \\SELECT count(*) FROM w;
    \\ROLLBACK;
    \\SELECT count(*) FROM w;
    \\SET duckpg.query = on;
    \\SELECT id, name, qty, total, tags, data FROM w ORDER BY id;
    \\
;

const update_sql = insert_sql ++
    \\RESET duckpg.query;
    \\UPDATE w SET qty = qty + 1, note = 'u' WHERE id <= 2 RETURNING id, qty, total, note;
    \\UPDATE w SET price = 4.25 WHERE name = 'beta';
    \\UPDATE w SET qty = DEFAULT WHERE id = 1 RETURNING qty, total;
    \\INSERT INTO src VALUES (1, 'one'), (1, 'one'), (3, 'three');
    \\UPDATE w SET note = src.v FROM src WHERE src.id = w.id;
    \\UPDATE w SET name = NULL WHERE id = 1;
    \\UPDATE w SET qty = -200 WHERE id = 1;
    \\UPDATE w SET total = 1;
    \\UPDATE w SET tags = tags || 'new'::text, data = data || '{"c": 3}', ids = ids[1:1] WHERE id = 1;
    \\UPDATE w SET qty = (SELECT max(qty) FROM w) + qty WHERE id = 3 RETURNING qty;
    \\UPDATE w SET qty = qty WHERE false;
    \\SELECT id, name, qty, price, total, note, tags, ids, data FROM w ORDER BY id;
    \\DELETE FROM w WHERE id = 2 RETURNING id, name, total;
    \\DELETE FROM w USING src WHERE src.id = w.id AND src.v = 'none';
    \\WITH x AS (INSERT INTO w(name, code, qty, price) SELECT name || '2', code, qty * 2, price FROM w ORDER BY id RETURNING name, total)
    \\  SELECT * FROM x ORDER BY 1;
    \\WITH u AS (UPDATE w SET qty = qty + 1 WHERE qty IS NOT NULL RETURNING id) SELECT count(*) FROM u;
    \\WITH d AS (DELETE FROM src WHERE id = 3 RETURNING *) INSERT INTO src SELECT id + 10, v FROM d;
    \\SELECT * FROM src ORDER BY 1, 2;
    \\SELECT id, name, qty FROM w WHERE id = 1 FOR UPDATE;
    \\BEGIN;
    \\UPDATE w SET qty = 0;
    \\DELETE FROM w WHERE id = 1;
    \\ROLLBACK;
    \\SELECT id, name, qty, total FROM w ORDER BY id;
    \\
;

const conflict_sql = update_sql ++
    \\INSERT INTO w(name, code, qty) VALUES ('alpha', 'ab', 50) ON CONFLICT DO NOTHING RETURNING id;
    \\INSERT INTO w(name, code, qty) VALUES ('alpha', 'ab', 50), ('gamma', 'zz', 5)
    \\  ON CONFLICT (name, code) DO UPDATE SET qty = EXCLUDED.qty + w.qty WHERE w.qty < 100 RETURNING name, qty;
    \\INSERT INTO w(name, code, qty) VALUES ('alpha', 'ab', 1)
    \\  ON CONFLICT (name, code) DO UPDATE SET qty = 7 WHERE w.qty > 1000 RETURNING name, qty;
    \\INSERT INTO w(name, code, qty) VALUES ('d', 'x', 1), ('d', 'x', 2) ON CONFLICT (name, code) DO UPDATE SET qty = EXCLUDED.qty;
    \\INSERT INTO w(name, code) VALUES ('e', 'x'), ('e', 'x') ON CONFLICT DO NOTHING RETURNING name;
    \\INSERT INTO w(id, name) VALUES (1, 'dup') ON CONFLICT (id) DO UPDATE SET note = 'upd' RETURNING id, name, note;
    \\INSERT INTO w(name, code) VALUES ('n', NULL), ('n', NULL) ON CONFLICT (name, code) DO NOTHING;
    \\INSERT INTO w(id, name) VALUES (1, 'dup') ON CONFLICT ON CONSTRAINT w_pkey DO NOTHING;
    \\INSERT INTO tags VALUES (1, 'A', true), (2, 'a', false);
    \\INSERT INTO tags VALUES (3, 'a', true) ON CONFLICT (lower(name)) WHERE active DO UPDATE SET name = EXCLUDED.name RETURNING *;
    \\INSERT INTO tags VALUES (4, 'b', false) ON CONFLICT (lower(name)) WHERE active DO NOTHING RETURNING *;
    \\SELECT * FROM tags ORDER BY id;
    \\SELECT id, name, code, qty, note FROM w ORDER BY id;
    \\PREPARE ins(text, int) AS INSERT INTO w(name, qty) VALUES ($1, $2) RETURNING qty;
    \\EXECUTE ins('p1', 7);
    \\EXECUTE ins('p2', 8);
    \\PREPARE upd(int) AS UPDATE w SET qty = qty + $1 WHERE name LIKE 'p%';
    \\EXECUTE upd(1);
    \\EXECUTE upd(1);
    \\EXECUTE upd(1);
    \\EXECUTE upd(1);
    \\EXECUTE upd(1);
    \\EXECUTE upd(1);
    \\EXECUTE upd(1);
    \\SELECT name, qty FROM w WHERE name LIKE 'p%' ORDER BY 1;
    \\
;

/// Tables that become partitions or inheritance parents (their rows move to Postgres) and
/// back, DDL followed by writes in one DO block, and CREATE TABLE AS EXECUTE.
const ddl_sql =
    \\CREATE TABLE q(id int, v text) PARTITION BY RANGE (id);
    \\CREATE TABLE q1(id int PRIMARY KEY, v text); INSERT INTO q1 VALUES (1,'a'),(2,'b'),(150,'z');
    \\ALTER TABLE q ATTACH PARTITION q1 FOR VALUES FROM (0) TO (100);
    \\DELETE FROM q1 WHERE id = 150;
    \\ALTER TABLE q ATTACH PARTITION q1 FOR VALUES FROM (0) TO (100);
    \\SET enable_seqscan = off;
    \\SELECT * FROM q WHERE id = 2;
    \\RESET enable_seqscan;
    \\CREATE TABLE q2(id int, v text); INSERT INTO q2 VALUES (101, 'c');
    \\BEGIN; SAVEPOINT s; ALTER TABLE q ATTACH PARTITION q2 FOR VALUES FROM (100) TO (200); ROLLBACK TO s; SELECT * FROM q2; COMMIT;
    \\SELECT * FROM q2;
    \\ALTER TABLE q ATTACH PARTITION q2 FOR VALUES FROM (100) TO (200);
    \\INSERT INTO q VALUES (3, 'd'), (102, 'e');
    \\ALTER TABLE q DETACH PARTITION q2;
    \\SELECT * FROM q2 ORDER BY id;
    \\INSERT INTO q2 VALUES (500, 'f'); UPDATE q2 SET v = 'E' WHERE id = 102;
    \\SELECT * FROM q2 ORDER BY id;
    \\SELECT * FROM q ORDER BY id;
    \\BEGIN; ALTER TABLE q DETACH PARTITION q1; SELECT count(*) FROM q1; ROLLBACK;
    \\SELECT * FROM q ORDER BY id;
    \\CREATE TABLE pb(id int, v int); INSERT INTO pb VALUES (1, 10), (2, 20);
    \\CREATE TABLE cb(extra text) INHERITS (pb); INSERT INTO cb VALUES (3, 30, 'x');
    \\SELECT * FROM pb ORDER BY id;
    \\SELECT * FROM ONLY pb ORDER BY id;
    \\SELECT * FROM pb ORDER BY id;
    \\SELECT * FROM cb ORDER BY id;
    \\CREATE TABLE cb2(id int, v int); INSERT INTO cb2 VALUES (9, 90);
    \\CREATE TABLE x9(id int, v int); INSERT INTO x9 VALUES (7, 70);
    \\ALTER TABLE cb2 INHERIT x9;
    \\SELECT * FROM x9 ORDER BY id;
    \\ALTER TABLE cb2 NO INHERIT x9;
    \\SELECT * FROM x9 ORDER BY id;
    \\INSERT INTO x9 VALUES (8, 80);
    \\SELECT * FROM x9 ORDER BY id;
    \\DO $$BEGIN ALTER TABLE x9 ADD COLUMN w int DEFAULT 5; INSERT INTO x9 VALUES (11, 1, 6); END$$;
    \\SELECT * FROM x9 ORDER BY id;
    \\DO $$BEGIN CREATE TABLE ctx(a int); INSERT INTO ctx VALUES (1); BEGIN ALTER TABLE ctx ALTER a TYPE numeric(5,2); UPDATE ctx SET a = 1.25; RAISE EXCEPTION 'x'; EXCEPTION WHEN others THEN END; INSERT INTO ctx VALUES (2.6); END$$;
    \\SELECT * FROM ctx ORDER BY 1;
    \\PREPARE qq(int) AS SELECT $1 AS a, 'k'::text AS b; CREATE TABLE ctx2 AS EXECUTE qq(5); SELECT * FROM ctx2; DROP TABLE ctx2; DEALLOCATE qq;
    \\
;

const cte_sql =
    \\CREATE TABLE t14(id int PRIMARY KEY, v int);
    \\INSERT INTO t14 VALUES (1, 10), (2, 20), (3, 30);
    \\WITH d AS (DELETE FROM t14 WHERE id = 1 RETURNING 1) SELECT (SELECT count(*) FROM d), (SELECT count(*) FROM t14);
    \\WITH u AS (UPDATE t14 SET v = v + 1 WHERE id = 2 RETURNING v) SELECT (SELECT v FROM u), (SELECT v FROM t14 WHERE id = 2);
    \\WITH i AS (INSERT INTO t14 VALUES (4, 40) RETURNING id) SELECT (SELECT id FROM i), (SELECT count(*) FROM t14);
    \\WITH d AS (DELETE FROM t14 WHERE id = 3 RETURNING id) SELECT t.id, t.v FROM t14 t ORDER BY t.id;
    \\WITH d AS (DELETE FROM t14 WHERE id = 4 RETURNING id) UPDATE t14 SET v = (SELECT count(*) FROM t14) WHERE id NOT IN (SELECT id FROM d) RETURNING id, v;
    \\SELECT * FROM t14 ORDER BY id;
    \\
;

const copy_sql = conflict_sql ++
    "COPY src(id, v) FROM STDIN;\n" ++
    "100\thundred\n" ++
    "101\t\\N\n" ++
    "\\.\n" ++
    "COPY src FROM STDIN (FORMAT csv);\n" ++
    "102,\"a,b\"\n" ++
    "\\.\n" ++
    "COPY w(name, qty, price) FROM STDIN (FORMAT csv);\n" ++
    "copied,2,3.5\n" ++
    "\\.\n" ++
    "COPY w(name, qty) FROM STDIN (FORMAT csv);\n" ++
    ",2\n" ++
    "\\.\n" ++
    \\SELECT * FROM src ORDER BY 1, 2;
    \\SELECT id, name, qty, price, total, active FROM w WHERE name = 'copied';
    \\ALTER TABLE w ADD COLUMN lvl int DEFAULT 5;
    \\ALTER TABLE w ADD COLUMN stamp text NOT NULL DEFAULT 'x';
    \\ALTER TABLE w ADD COLUMN plain_col int;
    \\SELECT id, lvl, stamp, plain_col FROM w ORDER BY id;
    \\INSERT INTO w(name) VALUES ('after add') RETURNING lvl, stamp;
    \\TRUNCATE src;
    \\SELECT count(*) FROM src;
    \\INSERT INTO src VALUES (1, 'back');
    \\SELECT * FROM src;
    \\
;

test "writes to compat tables go to DuckDB and behave as in Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_write");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try conf(a));
    try c.start();
    try createBoth(&c);

    try sameInBoth(&c, "write.sql", copy_sql);
    try sameInBoth(&c, "cte.sql", cte_sql);
    try sameInBoth(&c, "ddl.sql", ddl_sql);

    // The rows live in DuckDB, not in Postgres.
    const size = try c.psql(managed, "SELECT sum(pg_relation_size(oid)) FROM pg_class WHERE relname IN ('w', 'src', 'tags')");
    try cl.expect(std.mem.eql(u8, size, "0"), "the managed tables keep rows in Postgres ({s} bytes)", .{size});
    const oid = try c.psql(managed, "SELECT 'w'::regclass::oid");
    const want = try c.psql(plain, "SELECT count(*) FROM w");
    const got = try h.duckValue(&c, managed, try std.fmt.allocPrint(a, "SELECT count(*) FROM r{s}", .{oid}));
    try cl.expect(std.mem.eql(u8, want, got), "DuckDB holds {s} rows of w, Postgres {s}", .{ got, want });

    // A trigger of the user's own is not run on compat tables yet, so a write that would fire
    // one fails instead of skipping it.
    _ = try c.psql(managed, "CREATE FUNCTION noop() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'");
    _ = try c.psql(managed, "CREATE TRIGGER t BEFORE INSERT ON src FOR EACH ROW EXECUTE FUNCTION noop()");
    const r = try c.psqlOutcome(managed, "INSERT INTO src VALUES (2, 'x')");
    try cl.expect(!r.ok and std.mem.indexOf(u8, r.err, "trigger") != null, "a write with a user trigger: {s}{s}", .{ r.out, r.err });

    failed = false;
}
