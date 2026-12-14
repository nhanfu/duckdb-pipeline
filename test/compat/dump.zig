//! Moving rows in and out of compat tables (P10 of the plan): COPY TO, COPY FROM a file, a
//! program or with WHERE, CREATE TABLE ... AS, temporary tables next to compat tables,
//! TRUNCATE, and a whole database through pg_dump and pg_restore, as Odoo's database manager
//! backs up, restores and duplicates it.
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");

const managed = "odoo_like";
const plain = "plain_pg";

/// Runs `script` in both databases and expects the same output and errors.
fn sameInBoth(c: *cl.Cluster, name: []const u8, script: []const u8) !void {
    const file = try c.writeWork(name, script);
    const want = try c.psqlScript(plain, file);
    const got = try c.psqlScript(managed, file);
    try cl.expect(std.mem.eql(u8, want.out, got.out), "{s}: output differs\n--- Postgres\n{s}\n--- compat\n{s}\n--- compat errors\n{s}", .{ name, want.out, got.out, got.err });
    try cl.expect(std.mem.eql(u8, want.err, got.err), "{s}: errors differ\n--- Postgres\n{s}\n--- compat\n{s}", .{ name, want.err, got.err });
}

const copy_sql =
    \\SET TimeZone = 'UTC';
    \\CREATE TABLE p(id serial PRIMARY KEY, name text NOT NULL, qty int, price numeric(12,2), day date,
    \\  tags text[], data jsonb, b bytea, ts timestamptz,
    \\  total numeric GENERATED ALWAYS AS (qty * price) STORED);
    \\INSERT INTO p(name, qty, price, day, tags, data, b, ts) VALUES
    \\  ('a', 1, 2.5, '2024-01-01', '{x,"y z"}', '{"k": 1}', '\x00ff', '2024-03-01 10:00+07'),
    \\  ('b,c', NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    \\  (E'tab\there "q"', 3, 4, '2024-02-03', '{}', '[]', '', '1999-12-31 23:59:59.5+00');
    \\COPY p TO STDOUT;
    \\COPY p TO STDOUT (FORMAT csv, HEADER);
    \\COPY p(name, id) TO STDOUT (FORMAT csv);
    \\COPY p(total) TO STDOUT;
    \\COPY p(nope) TO STDOUT;
    \\COPY public.p TO STDOUT (FORMAT csv, FORCE_QUOTE *, DELIMITER ';', NULL 'NULL');
    \\COPY (SELECT id, name, total FROM p WHERE qty > 0 ORDER BY id) TO STDOUT;
    \\BEGIN;
    \\INSERT INTO p(name) VALUES ('in txn');
    \\COPY p(id, name) TO STDOUT;
    \\ROLLBACK;
    \\COPY p TO '{work}/p.txt';
    \\CREATE TABLE p_copy(id int, name text, qty int, price numeric(12,2), day date, tags text[], data jsonb,
    \\  b bytea, ts timestamptz);
    \\COPY p_copy FROM '{work}/p.txt';
    \\COPY p_copy FROM PROGRAM 'cat {work}/p.txt' WHERE id > 1;
    \\\copy p TO '{work}/p.bin' (FORMAT binary)
    \\\copy p_copy FROM '{work}/p.bin' (FORMAT binary)
    \\SELECT * FROM p_copy ORDER BY id, name;
    \\
++ "COPY p_copy(id, name) FROM STDIN WHERE id % 2 = 0;\n" ++
    "10\tten\n" ++
    "11\televen\n" ++
    "12\ttwelve\n" ++
    "\\.\n" ++
    "COPY p_copy(id, name) FROM STDIN WHERE (SELECT 1) = 1;\n" ++
    "\\.\n" ++
    \\SELECT id, name FROM p_copy WHERE id >= 10 ORDER BY id;
    \\CREATE TABLE q AS SELECT id, name, total FROM p WHERE id < 3;
    \\SELECT * FROM q ORDER BY id;
    \\SELECT id, name INTO q2 FROM p WHERE qty IS NOT NULL;
    \\SELECT * FROM q2 ORDER BY id;
    \\CREATE TABLE q3 AS SELECT * FROM p WITH NO DATA;
    \\SELECT count(*) FROM q3;
    \\CREATE TABLE q4(n) AS VALUES (1), (2);
    \\INSERT INTO q4 VALUES (3);
    \\SELECT * FROM q4 ORDER BY 1;
    \\EXPLAIN (COSTS OFF) CREATE TABLE q5 AS SELECT 1 AS one;
    \\
;

const temp_sql = copy_sql ++
    \\CREATE TEMP TABLE tmp(id int, v text);
    \\INSERT INTO tmp VALUES (1, 'one'), (3, 'three');
    \\SELECT p.id, p.name, tmp.v FROM p JOIN tmp ON tmp.id = p.id ORDER BY 1;
    \\UPDATE p SET name = tmp.v FROM tmp WHERE tmp.id = p.id RETURNING p.id, p.name;
    \\INSERT INTO p(name, qty) SELECT v || '!', id FROM tmp ORDER BY id RETURNING id, name, qty;
    \\DELETE FROM p USING tmp WHERE p.name = tmp.v || '!' AND p.qty = 3 RETURNING p.id;
    \\BEGIN;
    \\CREATE TEMP TABLE tmp2 ON COMMIT DROP AS SELECT id, name FROM p;
    \\SELECT count(*) FROM tmp2;
    \\COMMIT;
    \\SELECT count(*) FROM tmp2;
    \\CREATE TEMP TABLE tmp3(id int) ON COMMIT DELETE ROWS;
    \\BEGIN;
    \\INSERT INTO tmp3 SELECT id FROM p;
    \\SELECT count(*) FROM tmp3;
    \\COMMIT;
    \\SELECT count(*) FROM tmp3;
    \\CREATE TEMP TABLE p(id int, note text);
    \\INSERT INTO p VALUES (7, 'temp p');
    \\SELECT * FROM p;
    \\SELECT id, name FROM public.p ORDER BY id;
    \\DROP TABLE p;
    \\SELECT id, name FROM p ORDER BY id;
    \\
;

const truncate_sql = temp_sql ++
    \\CREATE TABLE seqt(id serial PRIMARY KEY, v text);
    \\INSERT INTO seqt(v) VALUES ('a'), ('b');
    \\TRUNCATE seqt RESTART IDENTITY;
    \\INSERT INTO seqt(v) VALUES ('c') RETURNING id;
    \\BEGIN;
    \\TRUNCATE seqt;
    \\SELECT count(*) FROM seqt;
    \\INSERT INTO seqt(v) VALUES ('in txn');
    \\ROLLBACK;
    \\SELECT * FROM seqt;
    \\BEGIN;
    \\SAVEPOINT s;
    \\TRUNCATE seqt;
    \\ROLLBACK TO s;
    \\SELECT * FROM seqt;
    \\TRUNCATE seqt;
    \\INSERT INTO seqt(v) VALUES ('after truncate');
    \\COMMIT;
    \\SELECT v FROM seqt;
    \\CREATE TABLE child(id int REFERENCES seqt(id));
    \\INSERT INTO child SELECT id FROM seqt;
    \\TRUNCATE seqt;
    \\TRUNCATE seqt, child RESTART IDENTITY;
    \\INSERT INTO seqt(v) VALUES ('x') RETURNING id;
    \\INSERT INTO child VALUES (1);
    \\TRUNCATE seqt CASCADE;
    \\SELECT count(*) FROM child;
    \\SELECT count(*) FROM seqt;
    \\CREATE TABLE amt(id int PRIMARY KEY, v numeric, CONSTRAINT v_uniq UNIQUE (v));
    \\INSERT INTO amt VALUES (1, 1.50), (2, -0.0), (4, 100), (7, 0.000001);
    \\INSERT INTO amt VALUES (5, 1.5);
    \\INSERT INTO amt VALUES (6, 0);
    \\INSERT INTO amt VALUES (8, 1.500) ON CONFLICT (v) DO UPDATE SET v = excluded.v RETURNING *;
    \\SELECT * FROM amt ORDER BY id;
    \\SELECT id FROM amt WHERE v = 1.5;
    \\SELECT sum(v), max(v), min(v) FROM amt;
    \\SELECT v + 1, v * 2, round(v, 1) FROM amt WHERE id IN (1, 4) ORDER BY id;
    \\UPDATE amt SET v = 2.000 WHERE id = 1 RETURNING v;
    \\SET duckpg.query = on;
    \\SELECT id, v, v + 0.10 FROM amt WHERE v > 0.5 ORDER BY v;
    \\SELECT sum(v) FROM amt;
    \\RESET duckpg.query;
    \\
;

test "COPY, CREATE TABLE AS, temporary tables and TRUNCATE behave as in Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_copy");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, managed));
    try c.start();
    for ([_][]const u8{ managed, plain }) |name|
        _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'", .{name}));

    const script = try std.mem.replaceOwned(u8, a, truncate_sql, "{work}", c.work);
    try sameInBoth(&c, "copy.sql", script);

    // CREATE TABLE ... AS writes its rows to DuckDB too.
    const size = try c.psql(managed, "SELECT sum(pg_relation_size(oid)) FROM pg_class WHERE relname IN ('p', 'p_copy', 'q', 'q2', 'q4', 'seqt')");
    try cl.expect(std.mem.eql(u8, size, "0"), "the managed tables keep rows in Postgres ({s} bytes)", .{size});
    failed = false;
}

/// Every table of the database, each with its row count and a checksum of its rows, and the
/// value of each sequence.
const checksum_sql =
    \\DO $$
    \\DECLARE t record; n bigint; m text;
    \\BEGIN
    \\  FOR t IN SELECT c.oid::regclass AS rel FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
    \\           WHERE c.relkind = 'r' AND s.nspname = 'public' ORDER BY c.relname LOOP
    \\    EXECUTE format('SELECT count(*), md5(coalesce(string_agg(x::text, E''\n'' ORDER BY x::text), '''')) FROM %s x', t.rel) INTO n, m;
    \\    RAISE NOTICE '% % %', t.rel, n, m;
    \\  END LOOP;
    \\  FOR t IN SELECT c.oid::regclass AS rel FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
    \\           WHERE c.relkind = 'S' AND s.nspname = 'public' ORDER BY c.relname LOOP
    \\    EXECUTE format('SELECT last_value::text || '' '' || is_called FROM %s', t.rel) INTO m;
    \\    RAISE NOTICE '% %', t.rel, m;
    \\  END LOOP;
    \\END $$;
    \\
;

const fill_sql =
    \\SET TimeZone = 'UTC';
    \\CREATE TABLE res_partner(id serial PRIMARY KEY, name varchar NOT NULL, email varchar, active bool DEFAULT true,
    \\  parent_id int REFERENCES res_partner(id) ON DELETE SET NULL, credit numeric, data jsonb, tags int[],
    \\  create_date timestamp, CONSTRAINT name_len CHECK (length(name) > 0));
    \\CREATE UNIQUE INDEX res_partner_email ON res_partner(lower(email)) WHERE active;
    \\CREATE INDEX res_partner_name ON res_partner(name);
    \\CREATE TABLE sale_order(id serial PRIMARY KEY, partner_id int NOT NULL REFERENCES res_partner(id),
    \\  name varchar UNIQUE, amount numeric(14,2), state varchar DEFAULT 'draft', note text);
    \\CREATE TABLE ir_attachment(id serial PRIMARY KEY, res_model varchar, datas bytea, mimetype varchar);
    \\CREATE TABLE empty_t(id int PRIMARY KEY, v text);
    \\INSERT INTO res_partner(name, email, parent_id, credit, data, tags, create_date)
    \\  SELECT 'P' || i, CASE WHEN i % 7 = 0 THEN NULL ELSE 'p' || i || '@x.vn' END,
    \\         CASE WHEN i > 10 THEN i % 10 + 1 END, i * 1.25, jsonb_build_object('i', i, 'v', 'Việt ' || i),
    \\         ARRAY[i, i + 1], '2024-01-01'::timestamp + i * interval '1 hour'
    \\  FROM generate_series(1, 400) i;
    \\INSERT INTO sale_order(partner_id, name, amount, note)
    \\  SELECT i % 400 + 1, 'SO' || lpad(i::text, 5, '0'), i * 3.5, CASE WHEN i % 3 = 0 THEN E'line\tone\nline two' END
    \\  FROM generate_series(1, 900) i;
    \\UPDATE sale_order SET state = 'sale' WHERE id % 4 = 0;
    \\DELETE FROM sale_order WHERE id % 50 = 0;
    \\INSERT INTO ir_attachment(res_model, datas, mimetype)
    \\  SELECT 'sale.order', convert_to(repeat('ab\', i), 'UTF8'), 'text/plain' FROM generate_series(1, 30) i;
    \\
;

fn run(c: *cl.Cluster, argv: []const []const u8) !void {
    const r = try c.runOutcome(argv);
    try cl.expect(r.ok, "{s}: {s}\n{s}", .{ argv[0], r.out, r.err });
}

fn checksums(c: *cl.Cluster, db: []const u8, file: []const u8) ![]const u8 {
    const r = try c.psqlScript(db, file);
    try cl.expect(r.ok, "checksums of {s}: {s}", .{ db, r.err });
    return r.err;
}

test "pg_dump and pg_restore keep every row of a managed database" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_dump");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, "*"));
    try c.start();
    const port = try std.fmt.allocPrint(a, "{d}", .{c.pg_port});
    const conn = [_][]const u8{ "-h", c.sock, "-p", port, "-U", c.user };

    _ = try c.psql("postgres", "CREATE DATABASE src TEMPLATE template0 ENCODING 'unicode' LC_COLLATE 'C'");
    _ = try c.psqlFile("src", try c.writeWork("fill.sql", fill_sql));
    const sums_file = try c.writeWork("sums.sql", checksum_sql);
    const want = try checksums(&c, "src", sums_file);
    try cl.expect(std.mem.indexOf(u8, want, "sale_order 882 ") != null, "unexpected source checksums:\n{s}", .{want});

    // Custom format, restored by one job and by two, as Odoo's restore and the CLI do.
    const dump_c = try c.path("src.dump");
    try run(&c, &(.{ c.bin("pg_dump"), "-Fc", "--no-owner", "-f", dump_c } ++ conn ++ .{ "-d", "src" }));
    // Plain SQL, as Odoo's backup writes into its zip and restores with psql.
    const dump_p = try c.path("src.sql");
    try run(&c, &(.{ c.bin("pg_dump"), "--no-owner", "-f", dump_p } ++ conn ++ .{ "-d", "src" }));
    // INSERT statements, which read the rows through a cursor.
    const dump_i = try c.path("src-inserts.sql");
    try run(&c, &(.{ c.bin("pg_dump"), "--no-owner", "--inserts", "-f", dump_i } ++ conn ++ .{ "-d", "src" }));

    const targets = [_][]const u8{ "r_one", "r_two", "r_plain", "r_inserts" };
    for (targets) |db|
        _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s} TEMPLATE template0 ENCODING 'unicode' LC_COLLATE 'C'", .{db}));
    try run(&c, &(.{ c.bin("pg_restore"), "--no-owner", "--exit-on-error", "-d", "r_one" } ++ conn ++ .{dump_c}));
    try run(&c, &(.{ c.bin("pg_restore"), "--no-owner", "--exit-on-error", "-j", "2", "-d", "r_two" } ++ conn ++ .{dump_c}));
    for ([_][2][]const u8{ .{ "r_plain", dump_p }, .{ "r_inserts", dump_i } }) |t|
        try run(&c, &(.{ "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-f", t[1] } ++ conn ++ .{ "-d", t[0] }));

    for (targets) |db| {
        const got = try checksums(&c, db, sums_file);
        try cl.expect(std.mem.eql(u8, want, got), "{s} differs from the source\n--- source\n{s}\n--- {s}\n{s}", .{ db, want, db, got });
        const size = try c.psql(db, "SELECT coalesce(sum(pg_relation_size(c.oid)), 0) FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace WHERE c.relkind = 'r' AND s.nspname = 'public'");
        try cl.expect(std.mem.eql(u8, size, "0"), "{s} keeps rows in Postgres ({s} bytes)", .{ db, size });
        // The restored constraints hold.
        const dup = try c.psqlOutcome(db, "INSERT INTO sale_order(partner_id, name) VALUES (1, 'SO00001')");
        try cl.expect(!dup.ok and std.mem.indexOf(u8, dup.err, "duplicate key") != null, "{s}: duplicate order name: {s}", .{ db, dup.err });
        const fk = try c.psqlOutcome(db, "INSERT INTO sale_order(partner_id, name) VALUES (9999, 'new')");
        try cl.expect(!fk.ok and std.mem.indexOf(u8, fk.err, "foreign key") != null, "{s}: missing partner: {s}", .{ db, fk.err });
        _ = try c.psql(db, "INSERT INTO sale_order(partner_id, name) VALUES (1, 'next')");
    }

    // A copy made with TEMPLATE (Odoo's duplicate) then dumped again gives the same rows.
    _ = try c.psql("postgres", "CREATE DATABASE dup TEMPLATE src");
    const dup = try checksums(&c, "dup", sums_file);
    try cl.expect(std.mem.eql(u8, want, dup), "the duplicate differs\n{s}", .{dup});
    failed = false;
}
