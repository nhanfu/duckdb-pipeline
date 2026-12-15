//! duck_compat gives the DuckDB file of a managed database the tables of its Postgres
//! catalog: a table is "r<oid>" in DuckDB and a column is "a<attnum>". These tests change the
//! schema in Postgres and check the shape DuckDB ends with.
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");

fn tableOid(c: *cl.Cluster, db: []const u8, name: []const u8) ![]const u8 {
    return c.psql(db, try std.fmt.allocPrint(c.gpa, "SELECT '{s}'::regclass::oid", .{name}));
}

/// The columns of DuckDB table "r<oid>" as "name type nullable, ..." in attnum order, or
/// "missing". (A rollback to a savepoint can leave DuckDB's own column order different.)
fn shapeOf(c: *cl.Cluster, db: []const u8, oid: []const u8) ![]const u8 {
    return h.duckValue(c, db, try std.fmt.allocPrint(c.gpa,
        "SELECT coalesce(string_agg(column_name || ' ' || data_type || ' ' || is_nullable, ', ' ORDER BY length(column_name), column_name), 'missing') FROM information_schema.columns WHERE table_schema = 'main' AND table_name = 'r{s}'",
        .{oid}));
}

fn shape(c: *cl.Cluster, db: []const u8, name: []const u8) ![]const u8 {
    return shapeOf(c, db, try tableOid(c, db, name));
}

fn expectShape(c: *cl.Cluster, db: []const u8, oid: []const u8, want: []const u8) !void {
    const got = try shapeOf(c, db, oid);
    try cl.expect(std.mem.eql(u8, got, want), "table {s} in DuckDB of {s}:\n  want {s}\n  got  {s}", .{ oid, db, want, got });
}

fn metaCount(c: *cl.Cluster, db: []const u8, relname: []const u8) ![]const u8 {
    return h.duckValue(c, db, try std.fmt.allocPrint(c.gpa, "SELECT count(*) FROM duckpg_meta.tables WHERE relname = '{s}'", .{relname}));
}

fn expectNotMirrored(c: *cl.Cluster, db: []const u8, relname: []const u8) !void {
    const n = try metaCount(c, db, relname);
    try cl.expect(std.mem.eql(u8, n, "0"), "{s} should have no DuckDB table, duckpg_meta has {s}", .{ relname, n });
}

test "CREATE, ALTER and DROP TABLE give the DuckDB file the same tables, and sequences stay in Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_schema");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, "*"));
    try c.start();
    const db = "duck_test";

    _ = try c.psql(db, "CREATE TABLE items(id serial PRIMARY KEY, name varchar(20) NOT NULL, price numeric(12,2), tags text[], data jsonb, created timestamptz DEFAULT now())");
    const items = try tableOid(&c, db, "items");
    try expectShape(&c, db, items, "a1 INTEGER YES, a2 VARCHAR YES, a3 DECIMAL(12,2) YES, a4 VARCHAR[] YES, a5 JSON YES, a6 TIMESTAMP WITH TIME ZONE YES");
    // The serial's sequence and every default stay in Postgres.
    try cl.expect(std.mem.eql(u8, try h.duckValue(&c, db, "SELECT count(*) FROM duckdb_sequences()"), "0"), "DuckDB got a sequence", .{});
    try cl.expect(std.mem.eql(u8, try h.duckValue(&c, db, try std.fmt.allocPrint(a, "SELECT count(*) FROM duckdb_columns() WHERE table_name = 'r{s}' AND column_default IS NOT NULL", .{items})), "0"), "DuckDB got a column default", .{});
    _ = try c.psql(db, "INSERT INTO items(name) VALUES ('a')");
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT nextval('items_id_seq')"), "2"), "the serial sequence of items does not count in Postgres", .{});

    // Renames change nothing in DuckDB but the names recorded in duckpg_meta.
    _ = try c.psql(db, "ALTER TABLE items RENAME TO goods");
    _ = try c.psql(db, "ALTER TABLE goods RENAME COLUMN name TO title");
    try cl.expect(std.mem.eql(u8, try metaCount(&c, db, "goods"), "1"), "duckpg_meta does not know items as goods", .{});
    try cl.expect(std.mem.eql(u8, try h.duckValue(&c, db, try std.fmt.allocPrint(a, "SELECT attname FROM duckpg_meta.columns WHERE relid = {s} AND attnum = 2", .{items})), "title"), "duckpg_meta does not know the column as title", .{});

    // Several changes in one statement, then each kind on its own.
    _ = try c.psql(db, "ALTER TABLE goods ADD COLUMN qty int NOT NULL DEFAULT 0, DROP COLUMN tags");
    _ = try c.psql(db, "ALTER TABLE goods ALTER COLUMN price TYPE numeric(14,4)");
    _ = try c.psql(db, "ALTER TABLE goods ALTER COLUMN title DROP NOT NULL");
    _ = try c.psql(db, "UPDATE goods SET price = 1; ALTER TABLE goods ALTER COLUMN price SET NOT NULL");
    _ = try c.psql(db, "ALTER TABLE goods ALTER COLUMN qty TYPE bigint");
    try expectShape(&c, db, items, "a1 INTEGER YES, a2 VARCHAR YES, a3 DECIMAL(14,4) YES, a5 JSON YES, a6 TIMESTAMP WITH TIME ZONE YES, a7 BIGINT YES");

    // A rollback to a savepoint undoes the DDL after it in DuckDB too, and so does a rollback.
    _ = try c.psql(db, "BEGIN; ALTER TABLE goods ADD COLUMN kept int; SAVEPOINT s; ALTER TABLE goods ADD COLUMN undone int; ALTER TABLE goods DROP COLUMN qty; CREATE TABLE inner_t(a int); ROLLBACK TO s; COMMIT");
    try expectShape(&c, db, items, "a1 INTEGER YES, a2 VARCHAR YES, a3 DECIMAL(14,4) YES, a5 JSON YES, a6 TIMESTAMP WITH TIME ZONE YES, a7 BIGINT YES, a8 INTEGER YES");
    try expectNotMirrored(&c, db, "inner_t");
    _ = try c.psql(db, "BEGIN; CREATE TABLE gone(a int); ALTER TABLE goods ADD COLUMN gone int; ROLLBACK");
    try expectNotMirrored(&c, db, "gone");
    try expectShape(&c, db, items, "a1 INTEGER YES, a2 VARCHAR YES, a3 DECIMAL(14,4) YES, a5 JSON YES, a6 TIMESTAMP WITH TIME ZONE YES, a7 BIGINT YES, a8 INTEGER YES");

    // DDL run by PL/pgSQL, also inside an exception block that rolls back.
    _ = try c.psql(db, "DO $$ BEGIN EXECUTE 'CREATE TABLE from_do(a int)'; BEGIN CREATE TABLE caught(a int); RAISE EXCEPTION 'no'; EXCEPTION WHEN others THEN NULL; END; END $$");
    try expectShape(&c, db, try tableOid(&c, db, "from_do"), "a1 INTEGER YES");
    try expectNotMirrored(&c, db, "caught");
    _ = try c.psql(db, "CREATE TABLE made_as AS SELECT 1 AS n, 'x'::text AS s");
    try cl.expect(std.mem.eql(u8, try shape(&c, db, "made_as"), "a1 INTEGER YES, a2 VARCHAR YES"), "CREATE TABLE AS is not mirrored", .{});

    // A table without columns keeps a marker column in DuckDB.
    _ = try c.psql(db, "CREATE TABLE empty()");
    const empty = try tableOid(&c, db, "empty");
    try expectShape(&c, db, empty, "_duckpg_empty BOOLEAN YES");
    _ = try c.psql(db, "ALTER TABLE empty ADD COLUMN a int");
    try expectShape(&c, db, empty, "a1 INTEGER YES");
    _ = try c.psql(db, "ALTER TABLE empty DROP COLUMN a");
    try expectShape(&c, db, empty, "_duckpg_empty BOOLEAN YES");

    // Temporary tables, partitioned tables and their partitions are not mirrored yet.
    _ = try c.psql(db, "CREATE TEMP TABLE tmp_t(a int); CREATE TABLE part(a int) PARTITION BY RANGE (a); CREATE TABLE part_1 PARTITION OF part FOR VALUES FROM (0) TO (10)");
    try expectNotMirrored(&c, db, "tmp_t");
    try expectNotMirrored(&c, db, "part");
    try expectNotMirrored(&c, db, "part_1");
    // A table that becomes a partition leaves DuckDB.
    _ = try c.psql(db, "CREATE TABLE part_2(a int)");
    try cl.expect(std.mem.eql(u8, try metaCount(&c, db, "part_2"), "1"), "part_2 is not mirrored", .{});
    _ = try c.psql(db, "ALTER TABLE part ATTACH PARTITION part_2 FOR VALUES FROM (10) TO (20)");
    try expectNotMirrored(&c, db, "part_2");
    // And comes back when it is detached.
    _ = try c.psql(db, "ALTER TABLE part DETACH PARTITION part_1");
    try cl.expect(std.mem.eql(u8, try metaCount(&c, db, "part_1"), "1"), "a detached partition is not mirrored", .{});

    // DROP TABLE removes the DuckDB table.
    _ = try c.psql(db, "DROP TABLE goods");
    try expectShape(&c, db, items, "missing");
    try expectNotMirrored(&c, db, "goods");

    // Commands that touch no table run as in plain Postgres.
    _ = try c.psql(db, "CREATE SEQUENCE plain_seq");
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT nextval('plain_seq')"), "1"), "a sequence does not count", .{});
    try cl.expect(std.mem.eql(u8, try h.duckValue(&c, db, "SELECT count(*) FROM duckdb_sequences()"), "0"), "DuckDB got a sequence", .{});
    _ = try c.psql(db, "CREATE EXTENSION pg_trgm");
    _ = try c.psql(db, "LISTEN ping; NOTIFY ping, 'hi'");
    _ = try c.psql(db, "BEGIN; LOCK TABLE made_as IN ACCESS EXCLUSIVE MODE; COMMIT");
    _ = try c.psql(db, "CREATE VIEW v AS SELECT * FROM made_as; CREATE INDEX ON made_as(n); COMMENT ON TABLE made_as IS 'c'; ANALYZE made_as");
    _ = try c.psql(db, "VACUUM made_as");
    try expectNotMirrored(&c, db, "v");

    // A database outside duckpg.databases is left alone.
    _ = try c.psql("postgres", "CREATE TABLE outside(a int); ALTER TABLE outside ADD COLUMN b int; DROP TABLE outside");

    failed = false;
}

test "after a restart, the first DDL repairs tables that DuckDB lost or kept, and a TEMPLATE copy keeps its tables" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_drift");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, "*"));
    try c.start();
    const db = "duck_test";

    _ = try c.psql(db, "CREATE TABLE lost(a int, b text); CREATE TABLE changed(a int)");
    const lost = try tableOid(&c, db, "lost");
    const changed = try tableOid(&c, db, "changed");
    // Make DuckDB disagree with the catalog, as a crash between the two commits could.
    try h.duckOk(&c, db, try std.fmt.allocPrint(a, "DROP TABLE r{s}", .{lost}));
    try h.duckOk(&c, db, try std.fmt.allocPrint(a, "DELETE FROM duckpg_meta.tables WHERE relid = {s}", .{lost}));
    try h.duckOk(&c, db, try std.fmt.allocPrint(a, "DELETE FROM duckpg_meta.columns WHERE relid = {s}", .{lost}));
    try h.duckOk(&c, db, try std.fmt.allocPrint(a, "ALTER TABLE r{s} ADD COLUMN a9 INTEGER", .{changed}));
    try h.duckOk(&c, db, try std.fmt.allocPrint(a, "INSERT INTO duckpg_meta.columns VALUES ({s}, 9, 'x', 'INTEGER', false)", .{changed}));
    try h.duckOk(&c, db, "CREATE TABLE r999999(a1 INTEGER)");
    try h.duckOk(&c, db, "INSERT INTO duckpg_meta.tables VALUES (999999, 'public', 'stray')");
    try h.duckOk(&c, db, "INSERT INTO duckpg_meta.columns VALUES (999999, 1, 'a', 'INTEGER', false)");

    c.stop();
    try c.restart();
    _ = try c.psql(db, "CREATE TABLE trigger_t(a int)");
    try expectShape(&c, db, lost, "a1 INTEGER YES, a2 VARCHAR YES");
    try expectShape(&c, db, changed, "a1 INTEGER YES");
    try expectShape(&c, db, "999999", "missing");
    try expectNotMirrored(&c, db, "stray");

    // A copy made with TEMPLATE has the same table oids, so its DuckDB tables match.
    _ = try c.psql("postgres", "CREATE DATABASE copy1 TEMPLATE duck_test");
    try expectShape(&c, "copy1", lost, "a1 INTEGER YES, a2 VARCHAR YES");
    _ = try c.psql("copy1", "ALTER TABLE lost ADD COLUMN c date");
    try expectShape(&c, "copy1", lost, "a1 INTEGER YES, a2 VARCHAR YES, a3 DATE YES");
    try expectShape(&c, db, lost, "a1 INTEGER YES, a2 VARCHAR YES");

    failed = false;
}

const using_sql =
    \\CREATE TABLE u(id int PRIMARY KEY, x int, s text, n numeric(10,2));
    \\INSERT INTO u VALUES (1, 5, '10', 1.25), (2, -3, 'abc', NULL), (3, NULL, ' 7 ', 2.5);
    \\ALTER TABLE u ALTER COLUMN x TYPE bigint USING x * 10;
    \\ALTER TABLE u ALTER COLUMN s TYPE int USING CASE WHEN s ~ '^ *[0-9]+ *$' THEN trim(s)::int ELSE length(s) END;
    \\ALTER TABLE u ALTER COLUMN n TYPE text USING to_char(n, 'FM990.00') || '!', ALTER COLUMN id TYPE bigint USING id + 100;
    \\SELECT * FROM u ORDER BY id;
    \\BEGIN;
    \\UPDATE u SET x = 0 WHERE id = 101;
    \\ALTER TABLE u ALTER COLUMN x TYPE int USING x - 1;
    \\COMMIT;
    \\ALTER TABLE u ALTER COLUMN x TYPE int USING x * 2;
    \\SELECT * FROM u ORDER BY id;
    \\DO $$ BEGIN ALTER TABLE u ALTER COLUMN s TYPE bigint USING s + 1; DELETE FROM u WHERE id = 102; END $$;
    \\SELECT * FROM u ORDER BY id;
    \\ALTER TABLE u ALTER COLUMN s TYPE int USING s / 0;
    \\BEGIN;
    \\SAVEPOINT a;
    \\ALTER TABLE u ALTER COLUMN x TYPE text USING 'gone';
    \\ROLLBACK TO a;
    \\ALTER TABLE u ALTER COLUMN n TYPE varchar(3) USING left(n, 3);
    \\COMMIT;
    \\SELECT * FROM u ORDER BY id;
    \\
;

test "ALTER COLUMN ... TYPE ... USING gives the rows the values of the expression, as in Postgres" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "compat_alter_using");
    var failed = true;
    defer c.deinit(failed);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, "odoo_like"));
    try c.start();
    for ([_][]const u8{ "odoo_like", "plain_pg" }) |name|
        _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'", .{name}));
    const sql = try c.writeWork("using.sql", using_sql);
    const script = try c.writeWork("using.sh", try std.fmt.allocPrint(a,
        \\"{s}/psql" -X -h '{s}' -p {d} -U '{s}' -d "$1" -f '{s}' 2>&1 | sed 's/^psql:[^ ]*: //'
        \\
    , .{ c.pg_bin, c.sock, c.pg_port, c.user, sql }));
    const want = try c.runOut(&.{ "bash", script, "plain_pg" });
    const got = try c.runOut(&.{ "bash", script, "odoo_like" });
    try cl.expect(std.mem.indexOf(u8, want, "|  50 |") != null, "Postgres did not compute the USING values:\n{s}", .{want});
    try cl.expect(std.mem.eql(u8, want, got), "output differs\n--- Postgres\n{s}\n--- compat\n{s}", .{ want, got });
    const left = try h.duckValue(&c, "odoo_like", "SELECT count(*) FROM duckdb_tables() WHERE table_name LIKE '%using%'");
    try cl.expect(std.mem.eql(u8, std.mem.trim(u8, left, " \n"), "0"), "tables of USING values left in DuckDB: {s}", .{left});
    failed = false;
}
