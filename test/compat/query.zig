//! Reads of compat tables run in DuckDB (gaps 6.1, 6.2, 6.3, 6.11 of the plan): the query is
//! translated from the Postgres query tree, runs as a "DuckQuery" custom scan, and returns
//! the same rows, in the same text, as Postgres 16 does.
//!
//! The tests use a database made the way Odoo makes one: LC_COLLATE 'C', and a UTF-8 LC_CTYPE.
//!
//! Writes go to DuckDB, and so does every read of a compat table. Each query is compared with
//! duckpg.query off (Postgres plans it and reads the rows through "DuckScan") and on (DuckDB
//! answers the whole query).
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");

const db = "odoo_like";

fn tableOid(c: *cl.Cluster, name: []const u8) ![]const u8 {
    return c.psql(db, try std.fmt.allocPrint(c.gpa, "SELECT '{s}'::regclass::oid", .{name}));
}

/// Inserts `rows` (a VALUES list in column order) into table `name`.
fn insertBoth(c: *cl.Cluster, name: []const u8, rows: []const u8) !void {
    _ = try c.psql(db, try std.fmt.allocPrint(c.gpa, "INSERT INTO {s} VALUES {s}", .{ name, rows }));
}

fn withQuery(c: *cl.Cluster, on: bool, sql: []const u8) ![]const u8 {
    return c.psql(db, try std.fmt.allocPrint(c.gpa, "SET duckpg.query = {s}; {s}", .{ if (on) "on" else "off", sql }));
}

fn plan(c: *cl.Cluster, sql: []const u8) ![]const u8 {
    return withQuery(c, true, try std.fmt.allocPrint(c.gpa, "EXPLAIN (COSTS OFF) {s}", .{sql}));
}

/// `sql` runs in DuckDB and gives what Postgres gives.
fn same(c: *cl.Cluster, sql: []const u8) !void {
    const p = try plan(c, sql);
    try cl.expect(std.mem.indexOf(u8, p, "DuckQuery") != null, "not run in DuckDB: {s}\n{s}", .{ sql, p });
    const want = try withQuery(c, false, sql);
    const got = try withQuery(c, true, sql);
    try cl.expect(std.mem.eql(u8, want, got), "{s}\n--- Postgres\n{s}\n--- DuckDB\n{s}", .{ sql, want, got });
}

/// `sql` stays with Postgres (something in it has no DuckDB translation) and still works.
fn fallsBack(c: *cl.Cluster, sql: []const u8) !void {
    const p = try plan(c, sql);
    try cl.expect(std.mem.indexOf(u8, p, "DuckQuery") == null, "should stay in Postgres: {s}\n{s}", .{ sql, p });
    const want = try withQuery(c, false, sql);
    const got = try withQuery(c, true, sql);
    try cl.expect(std.mem.eql(u8, want, got), "{s}\n--- off\n{s}\n--- on\n{s}", .{ sql, want, got });
}

fn setup(c: *cl.Cluster) !void {
    _ = try c.psql("postgres", "CREATE DATABASE odoo_like TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'");
    _ = try c.psql(db,
        \\CREATE TABLE partner(id int PRIMARY KEY, name varchar NOT NULL, qty int, price numeric(12,2),
        \\  amount numeric, ratio float8, active bool, created timestamp, day date, note text, company_id int,
        \\  code char(3), big bigint, small smallint, real4 real)
    );
    _ = try c.psql(db, "CREATE TABLE company(id int PRIMARY KEY, name text)");
    try insertBoth(c, "partner",
        \\(1, 'alpha', 3, 10.50, 1.5, 0.1, true, '2024-01-05 10:00:00', '2024-01-05', NULL, 1, 'ab ', 9000000000, 7, 1.5),
        \\(2, 'Beta', -7, 0.00, 100, 2.5, false, '2024-02-29 23:59:59.5', '2024-02-29', 'x', 1, 'cd ', -1, -2, 0.25),
        \\(3, 'O''Brien', NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'y', 2, NULL, NULL, NULL, NULL),
        \\(4, 'Việt Nam', 12, 99999.99, -3.25, -1e10, true, '1999-12-31 00:00:00', '1999-12-31', 'x', NULL, 'zz ', 0, 0, -3),
        \\(5, 'alpine', 1, 1.00, 0.001, 3.75, true, '2024-01-05 11:30:00', '2024-01-06', '', 2, 'a  ', 42, 1, 2)
    );
    try insertBoth(c, "company", "(1, 'Acme'), (2, 'Duck Co'), (3, 'Empty')");
}

test "SELECTs on compat tables run in DuckDB and give the rows Postgres gives" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_query");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, "*"));
    try c.start();
    try setup(&c);

    // Column types come back in Postgres's text.
    try same(&c, "SELECT * FROM partner ORDER BY id");
    try same(&c, "SELECT id, name FROM partner WHERE id = 3");
    // Filters, NULLs, LIKE and ILIKE.
    try same(&c, "SELECT id FROM partner WHERE active AND qty > 1 ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE active IS NOT TRUE ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE note IS NULL OR note = '' ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE name LIKE 'al%' ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE name ILIKE 'AL%' OR name NOT ILIKE '%e%' ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE id IN (1, 3, 5) AND id <> ALL (ARRAY[3]) ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE id = ANY (ARRAY[2, 4]) ORDER BY id");
    // IN on a varchar column: the list is varchar[] relabelled as text[], as Odoo sends it.
    try same(&c, "SELECT id FROM partner WHERE name IN ('alpha', 'gamma') ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE name NOT IN ('alpha', 'gamma') ORDER BY id");
    // The shape of ir_model_data's cleanup query at the end of a module install.
    try same(&c,
        \\SELECT id, name || '.' || code AS xmlid, company_id,
        \\  (SELECT COUNT(*) - 1 FROM partner AS other WHERE other.company_id = p.company_id AND other.active = p.active) AS other_count
        \\FROM partner AS p WHERE name IN ('alpha', 'beta', 'gamma') AND company_id IS NOT NULL AND active IS NOT TRUE ORDER BY id DESC
    );
    try same(&c, "SELECT id FROM partner WHERE created BETWEEN '2024-01-01' AND '2024-03-01' ORDER BY id");
    // Integer division and modulo truncate toward zero, as in Postgres (gap 6.2).
    try same(&c, "SELECT id, qty / 2, qty % 3, -qty / 2, big / 7, small / 2 FROM partner ORDER BY id");
    try same(&c, "SELECT id, qty * 2 + 1, qty - big, ratio * 2, real4 / 2, price + 1, price - amount FROM partner ORDER BY id");
    // Sorting: NULLs come last going up and first going down, as in Postgres.
    try same(&c, "SELECT id, note FROM partner ORDER BY note, id");
    try same(&c, "SELECT id, note FROM partner ORDER BY note DESC, id");
    try same(&c, "SELECT id, qty FROM partner ORDER BY qty DESC NULLS LAST, id");
    try same(&c, "SELECT name FROM partner ORDER BY name");
    // Aggregates and grouping.
    try same(&c, "SELECT count(*), count(qty), sum(qty), min(name), max(created), sum(big), sum(price) FROM partner");
    try same(&c, "SELECT company_id, count(*), sum(qty) FROM partner GROUP BY company_id HAVING count(*) > 1 ORDER BY company_id");
    // A numeric without a typmod (its scale comes from each value) as a GROUP BY key, as in stock.
    try same(&c, "SELECT amount, company_id, count(*) FROM partner GROUP BY amount, company_id ORDER BY 1, 2");
    try same(&c, "SELECT amount * 2, sum(qty) FROM partner GROUP BY amount ORDER BY 1");
    // Equal numerics with different scales (0.0, 0.00) are one value to DISTINCT, GROUP BY and set operations.
    try same(&c, "SELECT count(*) FROM (SELECT DISTINCT amount * 0 FROM partner) s");
    try same(&c, "SELECT count(*) FROM (SELECT amount * 0 AS z FROM partner GROUP BY 1) s");
    try same(&c, "SELECT count(*) FROM (SELECT amount * 0 FROM partner UNION SELECT 0) s");
    try same(&c, "SELECT count(*) FROM (SELECT amount * 0, company_id FROM partner INTERSECT SELECT 0.0, 2) s");
    try same(&c, "SELECT count(*) FROM (SELECT amount * 0 FROM partner EXCEPT SELECT 0.0) s");
    try same(&c, "SELECT count(*) FROM (SELECT price * 0, note FROM partner UNION SELECT 0, NULL) s");
    try same(&c, "SELECT company_id, bool_and(active), bool_or(active), string_agg(name, ',' ORDER BY id) FROM partner GROUP BY company_id ORDER BY company_id NULLS FIRST");
    try same(&c, "SELECT count(DISTINCT company_id), array_agg(id ORDER BY id) FROM partner");
    // Joins, subqueries, CTEs and set operations.
    try same(&c, "SELECT p.id, c.name FROM partner p JOIN company c ON c.id = p.company_id ORDER BY p.id");
    try same(&c, "SELECT c.name, p.id FROM company c LEFT JOIN partner p ON p.company_id = c.id ORDER BY c.id, p.id");
    try same(&c, "SELECT p.id FROM partner p, company c WHERE c.id = p.company_id AND c.name = 'Acme' ORDER BY 1");
    try same(&c, "SELECT id FROM partner WHERE company_id IN (SELECT id FROM company WHERE name <> 'Acme') ORDER BY id");
    try same(&c, "SELECT c.id FROM company c WHERE NOT EXISTS (SELECT 1 FROM partner p WHERE p.company_id = c.id) ORDER BY 1");
    try same(&c, "SELECT id, (SELECT name FROM company c WHERE c.id = p.company_id) FROM partner p ORDER BY id");
    // Subqueries of a numeric whose scale comes from the rows (unconstrained numeric).
    try same(&c, "SELECT id, (SELECT max(amount) FROM partner q WHERE q.company_id = p.company_id) FROM partner p ORDER BY id");
    try same(&c, "SELECT id, (SELECT amount FROM partner q WHERE q.company_id = p.company_id ORDER BY q.id DESC LIMIT 1) FROM partner p ORDER BY id");
    try same(&c, "SELECT id, COALESCE((SELECT amount FROM partner q WHERE q.id = p.id + 1), 1.0) FROM partner p ORDER BY id");
    try same(&c, "SELECT id, (SELECT amount FROM partner q WHERE q.id = p.id) * 2 FROM partner p ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE amount IN (SELECT amount FROM partner WHERE amount > 0) ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE amount > ALL (SELECT amount FROM partner WHERE id <> 2 AND amount IS NOT NULL) ORDER BY id");
    try same(&c, "WITH t AS (SELECT company_id, count(*) AS n FROM partner GROUP BY company_id) SELECT c.name, t.n FROM t JOIN company c ON c.id = t.company_id ORDER BY 1");
    // Groups that tie on the ORDER BY come in the order of their group keys, as from Postgres's
    // sorted GroupAggregate (Odoo's least_packages removal strategy reads the first of equal packages).
    _ = try c.psql(db, "CREATE TABLE pk(id int PRIMARY KEY, g int, v int)");
    _ = try c.psql(db, "INSERT INTO pk SELECT i, (i * 7) % 30 + 1, 1 FROM generate_series(1, 30) i");
    _ = try c.psql(db, "INSERT INTO pk VALUES (31, 20, 1), (32, NULL, 1), (33, NULL, 1)");
    for ([_][2][]const u8{
        .{ "SELECT g, count(*) AS n FROM pk GROUP BY g ORDER BY n DESC LIMIT 5", "\n20|2\n|2\n1|1\n2|1\n3|1" },
        .{ "SELECT g FROM pk GROUP BY g ORDER BY sum(v) DESC, 1 DESC NULLS LAST LIMIT 3", "\n20\n\n30" },
        .{ "SELECT g FROM pk WHERE g IS NOT NULL GROUP BY g HAVING sum(v) > 0 ORDER BY sum(v) DESC LIMIT 4", "\n20\n1\n2\n3" },
    }) |t| {
        try cl.expect(std.mem.indexOf(u8, try plan(&c, t[0]), "DuckQuery") != null, "not run in DuckDB: {s}", .{t[0]});
        const got = try withQuery(&c, true, t[0]);
        try cl.expect(std.mem.endsWith(u8, got, t[1]), "ties not in group key order: {s}\n{s}", .{ t[0], got });
    }
    // Recursive CTEs, shaped like the ir_ui_view inheritance walk.
    try same(&c, "WITH RECURSIVE t(n, s) AS (SELECT id, price FROM partner WHERE id = 1 UNION SELECT p.id, p.price FROM partner p JOIN t ON p.id = t.n + 1 WHERE p.id <= 4) SELECT * FROM t ORDER BY n");
    try same(&c, "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 5) SELECT n, (SELECT name FROM partner WHERE id = t.n) FROM t ORDER BY n");
    try same(&c, "SELECT id FROM partner WHERE qty > 2 UNION SELECT id FROM company ORDER BY 1");
    try same(&c, "SELECT name FROM partner UNION ALL SELECT name FROM company ORDER BY 1 LIMIT 4 OFFSET 2");
    try same(&c, "SELECT id FROM company EXCEPT SELECT company_id FROM partner ORDER BY 1");
    try same(&c, "SELECT DISTINCT company_id FROM partner ORDER BY 1 NULLS FIRST");
    try same(&c, "SELECT DISTINCT ON (company_id) company_id, id FROM partner ORDER BY company_id, id DESC");
    try same(&c, "SELECT * FROM (SELECT id, row_number() OVER (PARTITION BY company_id ORDER BY id DESC) AS rn FROM partner) s ORDER BY id");
    try same(&c, "SELECT id, sum(qty) OVER (ORDER BY id) FROM partner ORDER BY id");
    // Expressions and functions.
    try same(&c, "SELECT id, CASE WHEN qty > 2 THEN 'many' WHEN qty IS NULL THEN 'none' ELSE 'few' END, coalesce(note, '-'), nullif(note, 'x'), greatest(qty, 1), least(qty, 1) FROM partner ORDER BY id");
    try same(&c, "SELECT id, lower(name), upper(name), length(name), substring(name from 2 for 3), name || '!' || id, concat(name, note), trim(code), position('a' in name) FROM partner ORDER BY id");
    try same(&c, "SELECT id, qty::text, id::numeric, price::float8, ratio::bigint, code::text, created::date, day::timestamp FROM partner ORDER BY 1");
    try same(&c, "SELECT id, date_trunc('month', created), created + interval '1 day', day + 1, extract(year from day), day - date '2024-01-01' FROM partner ORDER BY id");
    try same(&c, "SELECT id, abs(qty), round(ratio::numeric, 1), round(price, 0), floor(ratio), ceil(ratio), coalesce(price, 0) * 2 FROM partner ORDER BY id");
    try same(&c, "SELECT id, active, NOT active, qty IS NULL FROM partner ORDER BY id");
    // A row that exists only in DuckDB shows that DuckDB answered.
    try h.duckOk(&c, db, try std.fmt.allocPrint(a, "INSERT INTO r{s}(a1, a2) VALUES (99, 'only in duckdb')", .{try tableOid(&c, "partner")}));
    try cl.expect(std.mem.endsWith(u8, try withQuery(&c, true, "SELECT count(*) FROM partner"), "\n6"), "DuckDB did not answer count(*)", .{});
    try cl.expect(std.mem.endsWith(u8, try withQuery(&c, false, "SELECT count(*) FROM partner"), "\n6"), "duckpg.query = off did not read DuckDB", .{});
    try h.duckOk(&c, db, try std.fmt.allocPrint(a, "DELETE FROM r{s} WHERE a1 = 99", .{try tableOid(&c, "partner")}));

    // Prepared statements with parameters.
    try cl.expect(std.mem.endsWith(u8, try withQuery(&c, true, "PREPARE q(int) AS SELECT name FROM partner WHERE id = $1; EXECUTE q(2)"), "\nBeta"), "a prepared statement does not run", .{});

    // EXPLAIN shows, under DuckQuery, the plan Postgres would run: Odoo's own tests read its join types.
    {
        const p = try plan(&c, "SELECT p.id, (SELECT name FROM company k WHERE k.id = p.company_id) FROM partner p LEFT JOIN company c ON c.id = p.company_id WHERE p.company_id IS NULL OR c.name IS NULL");
        try cl.expect(std.mem.indexOf(u8, p, "DuckQuery") != null and std.mem.indexOf(u8, p, "Left Join") != null and
            std.mem.indexOf(u8, p, "SubPlan") != null, "EXPLAIN does not show the Postgres plan:\n{s}", .{p});
        const j = try withQuery(&c, true, "EXPLAIN (FORMAT JSON) SELECT p.id FROM partner p LEFT JOIN company c ON c.id = p.company_id WHERE p.company_id IS NULL OR c.name IS NULL");
        try cl.expect(std.mem.indexOf(u8, j, "\"Join Type\": \"Left\"") != null, "EXPLAIN (FORMAT JSON) has no Left join:\n{s}", .{j});
        const an = try withQuery(&c, true, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT p.id, (SELECT name FROM company k WHERE k.id = p.company_id) FROM partner p");
        try cl.expect(std.mem.indexOf(u8, an, "DuckQuery") != null and std.mem.indexOf(u8, an, "rows=5") != null, "EXPLAIN ANALYZE:\n{s}", .{an});
        const w = try plan(&c, "WITH t AS MATERIALIZED (SELECT company_id FROM partner) SELECT t.company_id, c.name FROM t JOIN company c ON c.id = t.company_id");
        try cl.expect(std.mem.indexOf(u8, w, "CTE t") != null, "EXPLAIN with a CTE:\n{s}", .{w});
    }

    // What has no translation stays with Postgres, and so do tables that are not compat tables.
    try fallsBack(&c, "SELECT id, md5(name) FROM partner ORDER BY id");
    try fallsBack(&c, "SELECT relname FROM pg_class WHERE relname = 'partner'");
    try fallsBack(&c, "SELECT p.id FROM partner p JOIN pg_class k ON k.relname = p.name ORDER BY 1");
    try fallsBack(&c, "SELECT id FROM partner ORDER BY id FOR UPDATE");

    // In a database whose LC_CTYPE is C, Postgres changes the case of ASCII letters only and
    // DuckDB changes all of them, so upper() and lower() stay with Postgres there.
    _ = try c.psql("postgres", "CREATE DATABASE ctype_c TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'");
    _ = try c.psql("ctype_c", "CREATE TABLE t(s text)");
    _ = try c.psql("ctype_c", "INSERT INTO t VALUES ('Việt')");
    const out = try c.psql("ctype_c", "SET duckpg.query = on; EXPLAIN (COSTS OFF) SELECT upper(s) FROM t");
    try cl.expect(std.mem.indexOf(u8, out, "DuckQuery") == null, "upper() ran in DuckDB in a database with LC_CTYPE C:\n{s}", .{out});

    failed = false;
}

test "a SQL injection in a literal stays a literal in DuckDB" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_quote");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, "*"));
    try c.start();
    try setup(&c);

    try same(&c, "SELECT id FROM partner WHERE name = 'x''; DROP TABLE partner; --' ORDER BY id");
    try same(&c, "SELECT id FROM partner WHERE name = E'a\\\\b\\'c' ORDER BY id");
    try same(&c, "SELECT 'it''s', E'tab\\there', 'back\\slash' FROM partner WHERE id = 1");
    try same(&c, "SELECT \"Mixed Case\".id FROM partner AS \"Mixed Case\" WHERE \"Mixed Case\".id = 1");
    // The table is still there in DuckDB.
    try cl.expect(std.mem.endsWith(u8, try withQuery(&c, true, "SELECT count(*) FROM partner"), "\n5"), "the DuckDB table lost rows", .{});

    failed = false;
}

test "numeric division, avg, jsonb, to_char, COLLATE and time zones run in DuckDB as in Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_query_b");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, "*"));
    try c.start();
    try setup(&c);
    _ = try c.psql(db, "CREATE TABLE product(id int PRIMARY KEY, name jsonb, price numeric(12,2), qty int, rate numeric(12,6), info jsonb, created timestamp)");
    // The JSON is written as a client would write it (keys out of order, 1e2, escapes);
    // Postgres keeps jsonb in its own form, and DuckDB must give that same text back.
    try insertBoth(&c, "product",
        \\(1, '{"vi_VN": "Bàn", "en_US": "Desk"}', 10.50, 3, 1.000000, '{"b": 1.50, "a": [1, "x", null], "aa": {"z": true}}', '2024-01-05 20:00:00'),
        \\(2, '{"en_US": "Chair"}', 0.00, -7, 24500.5, '{"n": 1e2, "s": "à\/"}', '2024-02-29 16:59:59.5'),
        \\(3, NULL, NULL, NULL, NULL, NULL, NULL),
        \\(4, '{"en_US": "O\"Brien\\n", "fr_FR": "Bureau"}', 99999.99, 12, 0.333333, '[]', '1999-12-31 23:30:00')
    );

    // Numeric division keeps Postgres's scale (at least 16 significant digits), and avg()
    // divides the same way (gap 6.3).
    try same(&c, "SELECT id, price / 3, price / nullif(qty, 0), price / rate, qty / 2.0, price % 3, round(price / 3, 2) FROM product ORDER BY id");
    try same(&c, "SELECT avg(qty), avg(price), avg(rate), avg(qty::float8) FROM product");
    try same(&c, "SELECT company_id, avg(qty), avg(price) FROM partner GROUP BY company_id ORDER BY 1");
    try same(&c, "SELECT id, 1 / 3.0, 0.001 / 3, 3::numeric / 3, 12345678901234567890.5 / price FROM product WHERE price > 0 ORDER BY id");

    // A product of numerics whose scale comes from each value is exact, with the sum of the
    // scales (a cast to DECIMAL(38,9) cut it to 9 decimals).
    _ = try c.psql(db, "CREATE TABLE measure(id int PRIMARY KEY, a numeric, b numeric)");
    try insertBoth(&c, "measure", "(1, 12.34567890123, 7.4333), (2, 0.0000000001, 3), (3, 1.50, -2.500), (4, NULL, 1)");
    try same(&c, "SELECT id, a * b, a * 2, b * 1.5, round(a * b, 12) FROM measure ORDER BY id");
    const prod_sum = "SELECT sum(a * b), max(a * b) FROM measure";
    try cl.expect(std.mem.eql(u8, try withQuery(&c, true, prod_sum), try withQuery(&c, false, prod_sum)), "a sum of numeric products differs", .{});

    // A numeric without a typmod is read as DECIMAL(38,18): a value that does not fit it
    // (19 decimals, 24 integer digits, NaN), or a float whose numeric does not, makes Postgres
    // run the query, which gives Postgres's answer (it was rounded to 18 decimals).
    _ = try c.psql(db, "CREATE TABLE wide(id int PRIMARY KEY, n numeric, f float8, code char(3))");
    try insertBoth(&c, "wide",
        \\(1, 0.1234567890123456789, 0.00001, 'ab'), (2, 123456789012345678901234.5, 0.000015, 'cd '),
        \\(3, 'NaN', 1e-20, NULL), (4, 1.00, 0.1, 'ab ')
    );
    try same(&c, "SELECT id, n FROM wide ORDER BY id");
    try same(&c, "SELECT count(*) FROM wide WHERE n = 0.1234567890123456789");
    try cl.expect(std.mem.endsWith(u8, try withQuery(&c, true, "SELECT count(*) FROM wide WHERE n = 0.1234567890123456789"), "\n1"), "a numeric of 19 decimals was rounded", .{});
    try same(&c, "SELECT id, n * 2, (SELECT max(w.n) FROM wide w WHERE w.id <= wide.id) FROM wide ORDER BY id");
    // In a transaction that wrote, the query Postgres runs after DuckDB failed still sees the write.
    const in_txn = "BEGIN; INSERT INTO wide VALUES (9, 9, 9, NULL); SELECT id, n FROM wide ORDER BY id; SELECT count(*) FROM wide; ROLLBACK";
    try cl.expect(std.mem.eql(u8, try withQuery(&c, true, in_txn), try withQuery(&c, false, in_txn)), "a transaction that wrote lost its write when Postgres ran the query", .{});
    // float8 to numeric is the %g text read as numeric: 1e-05 is 0.00001, with scale 5.
    try same(&c, "SELECT id, f::numeric FROM wide WHERE id <> 3 ORDER BY id");
    try same(&c, "SELECT id, f::numeric FROM wide ORDER BY id");
    // greatest and least keep the scale of the argument they return: greatest(1.00, 0) is 1.00.
    try same(&c, "SELECT id, greatest(price, 0), least(price, 1.5), greatest(qty, price), least(price, rate) FROM product ORDER BY id");
    // ANY / ALL of a NULL array is NULL, as in Postgres (not true or false).
    try same(&c, "SELECT count(*) FROM wide WHERE id <> ALL (NULL::int[])");
    try same(&c, "SELECT id, id = ANY (NULL::int[]) IS NULL, id <> ALL (NULL::int[]) IS NULL FROM wide ORDER BY id");
    const any_null = "PREPARE an(int[]) AS SELECT id, id = ANY ($1) FROM wide ORDER BY id; EXECUTE an(NULL); EXECUTE an('{1,NULL}')";
    try cl.expect(std.mem.eql(u8, try withQuery(&c, true, any_null), try withQuery(&c, false, any_null)), "= ANY of a NULL array parameter differs", .{});
    // char(n) values equal but for trailing spaces are one row to UNION, INTERSECT and DISTINCT.
    try same(&c, "SELECT count(*) FROM (SELECT code FROM wide UNION SELECT 'ab'::bpchar) s");
    try same(&c, "SELECT count(*) FROM (SELECT code FROM wide INTERSECT SELECT 'ab'::bpchar) s");
    try same(&c, "SELECT count(*) FROM (SELECT DISTINCT c FROM (SELECT code AS c FROM wide UNION ALL SELECT 'ab'::bpchar) u) d");
    // Postgres's centuries and millennia start at year 1: 2024 is in the century of 2001.
    try same(&c, "SELECT id, date_trunc('century', created), date_trunc('millennium', created), date_trunc('decade', created) FROM product ORDER BY id");
    // A float written while the session shows fewer digits (extra_float_digits = 0) keeps every bit.
    _ = try c.psql(db, "SET extra_float_digits = 0; INSERT INTO wide VALUES (5, 1, 0.1::float8 + 0.2::float8, NULL)");
    try cl.expect(std.mem.endsWith(u8, try withQuery(&c, false, "SELECT f FROM wide WHERE id = 5"), "0.30000000000000004"), "a float was written rounded", .{});

    // jsonb, the way Odoo reads translated fields.
    try same(&c, "SELECT id, name, name->>'vi_VN', name->'en_US', coalesce(name->>'vi_VN', name->>'en_US'), info, info->'a', info->'aa', info->>'aa' FROM product ORDER BY id");
    try same(&c, "SELECT id FROM product WHERE name ? 'vi_VN' OR name->>'en_US' = 'Chair' ORDER BY id");
    // ->> with an index: Odoo reads a company-dependent field as (coalesce(col->'1', to_jsonb(NULL))->>0),
    // and on a scalar ->>0 gives the scalar's text.
    try same(&c, "SELECT id, (COALESCE(name->('en_US'::varchar), to_jsonb(NULL::varchar))->>0)::varchar, info->'a'->>0, info->'a'->>1, info->'a'->>-1, info->'b'->>0, info->'aa'->>0, info->'a'->0, info->'b'->0 FROM product ORDER BY id");
    try same(&c, "SELECT id, name || '{\"fr_FR\": \"Bureau\", \"en_US\": null}', jsonb_build_object('en_US', name->>'en_US', 'id', id, 'p', price) FROM product ORDER BY id");
    try same(&c, "SELECT id FROM product ORDER BY name->>'en_US' NULLS FIRST");

    // to_char with the patterns Odoo uses.
    try same(&c, "SELECT id, to_char(created, 'YYYY-MM-DD HH24:MI:SS'), to_char(created, 'DD/MM/YYYY'), to_char(created::date, 'YYYY-MM') FROM product ORDER BY id");

    // COLLATE "C" is the database's own order (gap 6.4); other collations stay with Postgres.
    try same(&c, "SELECT name FROM partner ORDER BY name COLLATE \"C\"");
    try same(&c, "SELECT id FROM partner WHERE name COLLATE \"C\" < 'b' ORDER BY id");
    try fallsBack(&c, "SELECT name FROM partner ORDER BY name COLLATE \"C.utf8\"");

    // Time zones: the read_group of Odoo turns UTC timestamps into the user's zone.
    _ = try c.psql(db, "ALTER DATABASE odoo_like SET TimeZone = 'Asia/Ho_Chi_Minh'");
    try same(&c, "SELECT id, timezone('Asia/Ho_Chi_Minh', timezone('UTC', created)), created AT TIME ZONE 'UTC', date_trunc('day', timezone('Asia/Ho_Chi_Minh', timezone('UTC', created))) FROM product ORDER BY id");

    // The DuckDB file cannot be used to read files of the server (gap 6.16).
    const sock = try h.dbSock(&c, db);
    const out = try c.queryAt(sock, "SELECT count(*) FROM read_text('/etc/hostname')");
    try cl.expect(std.mem.indexOf(u8, out, "E ") != null, "DuckDB read a file of the server: {s}", .{out});

    failed = false;
}

/// No plan line scans a compat table of these tests (partner, misc) in Postgres.
fn noPgScan(p: []const u8) bool {
    for ([_][]const u8{ "Scan on partner", "Scan on misc", "Scan using partner", "Scan using misc", "on partner_", "on misc_" }) |needle|
        if (std.mem.indexOf(u8, p, needle) != null) return false;
    return true;
}

/// `sql` runs in Postgres with every compat table it reads scanned in DuckDB ("DuckScan"),
/// and gives what Postgres gives from its own tables.
fn scansDuck(c: *cl.Cluster, sql: []const u8) !void {
    const p = try plan(c, sql);
    try cl.expect(std.mem.indexOf(u8, p, "DuckQuery") == null, "should not run whole in DuckDB: {s}\n{s}", .{ sql, p });
    try cl.expect(std.mem.indexOf(u8, p, "DuckScan") != null, "compat tables not read in DuckDB: {s}\n{s}", .{ sql, p });
    try cl.expect(noPgScan(p), "a compat table read in Postgres: {s}\n{s}", .{ sql, p });
    const want = try withQuery(c, false, sql);
    const got = try withQuery(c, true, sql);
    try cl.expect(std.mem.eql(u8, want, got), "{s}\n--- Postgres\n{s}\n--- DuckScan\n{s}", .{ sql, want, got });
}

test "queries DuckDB cannot run whole still read compat tables from DuckDB (DuckScan)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_scan");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, "*"));
    try c.start();
    try setup(&c);
    _ = try c.psql(db,
        \\CREATE TABLE misc(id int PRIMARY KEY, b bytea, ia int[], ta text[], j jsonb, iv interval, u uuid,
        \\  tz timestamptz, t time, v5 varchar(5), n51 numeric(5,1), dropped int, f4 real)
    );
    _ = try c.psql(db, "ALTER TABLE misc DROP COLUMN dropped");
    _ = try c.psql(db,
        \\INSERT INTO misc VALUES (1, '\x00ff', '{1,NULL,3}', '{"a b","x,y",NULL}', '{"b": 1, "a": [true]}', '1 year 2 mons 3 days 04:05:06.5',
        \\ 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2024-01-05 10:00:00+00', '23:59:59.25', 'abc', 12.5, 1.25),
        \\(2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    );

    // Functions with no DuckDB translation: Postgres computes them over rows read from DuckDB.
    try scansDuck(&c, "SELECT id, md5(name) FROM partner ORDER BY id");
    try scansDuck(&c, "SELECT * FROM partner WHERE md5(name) <> '' ORDER BY id");
    try scansDuck(&c, "SELECT id, md5(b), ia, ta, j, iv, u, tz, t, v5, n51, f4 FROM misc ORDER BY id");
    try scansDuck(&c, "SELECT m.*, md5(m.v5) FROM misc m ORDER BY id");
    // Tables of Postgres's catalog and compat tables in one query.
    try scansDuck(&c, "SELECT p.id, k.relkind FROM partner p JOIN pg_class k ON k.relname = 'partner' ORDER BY 1");
    // A numeric division used inside another expression stays with Postgres.
    try scansDuck(&c, "SELECT id, price / qty + 1 FROM partner WHERE qty <> 0 ORDER BY id");
    // Subqueries, correlated or not, and a CTE.
    try scansDuck(&c, "SELECT id, (SELECT md5(c.name) FROM company c WHERE c.id = p.company_id) FROM partner p ORDER BY id");
    try scansDuck(&c, "WITH t AS MATERIALIZED (SELECT id, md5(name) AS h FROM partner) SELECT t.id, t.h, c.name FROM t LEFT JOIN company c ON c.id = t.id ORDER BY 1");
    try scansDuck(&c, "SELECT id FROM partner WHERE company_id IN (SELECT id FROM company WHERE md5(name) <> '') ORDER BY id");
    // Parameters.
    const prep = "PREPARE q(text) AS SELECT id, md5(name) FROM partner WHERE name = $1; EXECUTE q('Beta')";
    try cl.expect(std.mem.eql(u8, try withQuery(&c, true, prep), try withQuery(&c, false, prep)), "a prepared statement read through DuckScan differs", .{});

    // Postgres compiles costly plans with JIT, and JIT reads a NOT NULL column without checking for
    // NULL. DuckScan leaves the columns it does not read NULL, the NOT NULL name among them, so the
    // columns after it must still read right with JIT on.
    const costs = "SET jit_above_cost = 0; SET jit_inline_above_cost = 0; SET jit_optimize_above_cost = 0; ";
    for ([_][]const u8{
        "SELECT id, note, company_id, md5(coalesce(note, '')) FROM partner ORDER BY id",
        "SELECT p.id, p.code, (SELECT max(price) FROM partner q WHERE q.company_id = p.company_id) FROM partner p, generate_series(1, 2) g ORDER BY 1, 2",
    }) |sql| {
        const want = try withQuery(&c, false, try std.fmt.allocPrint(a, "SET jit = off; {s}{s}", .{ costs, sql }));
        const got = try withQuery(&c, false, try std.fmt.allocPrint(a, "SET jit = on; {s}{s}", .{ costs, sql }));
        try cl.expect(std.mem.eql(u8, want, got), "JIT reads DuckScan rows wrong: {s}\n--- no JIT\n{s}\n--- JIT\n{s}", .{ sql, want, got });
    }

    // A row that exists only in DuckDB shows that DuckDB answered.
    try h.duckOk(&c, db, try std.fmt.allocPrint(a, "INSERT INTO r{s}(a1, a2) VALUES (99, 'only in duckdb')", .{try tableOid(&c, "partner")}));
    try cl.expect(std.mem.endsWith(u8, try withQuery(&c, true, "SELECT count(md5(name)) FROM partner"), "\n6"), "DuckScan did not read DuckDB", .{});
    try cl.expect(std.mem.eql(u8, try withQuery(&c, true, "SELECT md5(name) FROM partner WHERE id = 99"), try withQuery(&c, true, "SELECT md5('only in duckdb')")), "DuckScan did not read the row of DuckDB", .{});
    try cl.expect(std.mem.endsWith(u8, try withQuery(&c, false, "SELECT count(md5(name)) FROM partner"), "\n6"), "duckpg.query = off did not read DuckDB", .{});

    failed = false;
}
