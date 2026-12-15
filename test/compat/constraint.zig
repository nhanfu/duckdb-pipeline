//! Constraints on compat tables (P8 of the plan). Postgres's catalog says what the
//! constraints are; the rows are in DuckDB, so compat checks them itself, the way Postgres
//! does and with the same errors (SQLSTATE, message, DETAIL, constraint and table name):
//!   - PRIMARY KEY and UNIQUE (columns, expressions, partial, NULLS NOT DISTINCT) on INSERT,
//!     UPDATE, ON CONFLICT and COPY, at once for each row; DEFERRABLE ones at the end of the
//!     statement or at commit;
//!   - foreign keys from both sides: the referenced row must be there, and deleting or
//!     changing it does NO ACTION, RESTRICT, CASCADE, SET NULL or SET DEFAULT; DEFERRABLE
//!     ones at commit or SET CONSTRAINTS ... IMMEDIATE;
//!   - EXCLUDE constraints;
//!   - ADD CONSTRAINT, CREATE UNIQUE INDEX, SET NOT NULL, VALIDATE CONSTRAINT and ADD COLUMN
//!     ... NOT NULL check the rows the table already has.
//! Two transactions that write the same key wait for each other as in Postgres.
//!
//! The same scripts run in a managed database and in a plain one and must print the same.
const std = @import("std");
const cl = @import("../framework/cluster.zig");
const h = @import("common.zig");
const lock = @import("lock.zig");

const managed = "odoo_like";
const plain = "plain_pg";

const script =
    \\SET TimeZone = 'UTC';
    \\CREATE FUNCTION diag(q text) RETURNS text LANGUAGE plpgsql AS $$
    \\DECLARE s text; c text; t text; col text; sc text; m text; d text;
    \\BEGIN
    \\  EXECUTE q;
    \\  RETURN 'ok';
    \\EXCEPTION WHEN others THEN
    \\  GET STACKED DIAGNOSTICS s = RETURNED_SQLSTATE, sc = SCHEMA_NAME, t = TABLE_NAME, col = COLUMN_NAME,
    \\    c = CONSTRAINT_NAME, m = MESSAGE_TEXT, d = PG_EXCEPTION_DETAIL;
    \\  RETURN concat_ws(' | ', s, sc, t, col, c, m, d);
    \\END $$;
    \\
    \\\echo == unique and primary key on INSERT
    \\CREATE TABLE u(id int PRIMARY KEY, code text UNIQUE, a int, b int, name text, active bool DEFAULT true, UNIQUE (a, b));
    \\CREATE UNIQUE INDEX u_lower_name ON u (lower(name)) WHERE active;
    \\CREATE TABLE und(x int, y int, UNIQUE NULLS NOT DISTINCT (x, y));
    \\CREATE TABLE num(n numeric PRIMARY KEY);
    \\INSERT INTO u VALUES (1, 'one', 1, 1, 'Ann'), (2, 'two', 1, 2, 'Bob');
    \\INSERT INTO u VALUES (1, 'uno', 5, 5, 'x');
    \\\echo :LAST_ERROR_SQLSTATE
    \\SELECT diag($q$INSERT INTO u VALUES (1, 'uno', 5, 5, 'x')$q$);
    \\SELECT diag($q$INSERT INTO u VALUES (3, 'one', 1, 2, 'x')$q$);
    \\SELECT diag($q$INSERT INTO u VALUES (3, 'three', 1, 2, 'x')$q$);
    \\SELECT diag($q$INSERT INTO u VALUES (3, 'three', 3, 3, 'ANN')$q$);
    \\SELECT diag($q$INSERT INTO u VALUES (3, 'three', 3, 3, 'ANN', false)$q$);
    \\SELECT diag($q$INSERT INTO u VALUES (4, 'four', 4, 4, 'd'), (5, 'five', 5, 5, 'e'), (4, 'x', 6, 6, 'f')$q$);
    \\SELECT diag($q$INSERT INTO u VALUES (6, NULL, NULL, 1, NULL), (7, NULL, NULL, 1, NULL)$q$);
    \\SELECT diag($q$INSERT INTO u SELECT g, 'g' || g, g, g, 'n' || g FROM generate_series(10, 1500) g$q$);
    \\SELECT diag($q$INSERT INTO u SELECT g, 'h' || g, -g, g, 'm' || g FROM generate_series(1499, 1600) g$q$);
    \\SELECT diag($q$INSERT INTO u SELECT 3000 + g % 1100, 'k' || g, -g, -g, 'k' || g FROM generate_series(1, 1200) g$q$);
    \\INSERT INTO und VALUES (1, NULL);
    \\SELECT diag($q$INSERT INTO und VALUES (1, NULL)$q$);
    \\SELECT diag($q$INSERT INTO und VALUES (NULL, 1), (NULL, 2)$q$);
    \\INSERT INTO num VALUES (1.5);
    \\SELECT diag($q$INSERT INTO num VALUES (1.50)$q$);
    \\SELECT count(*), sum(id) FROM u;
    \\SELECT * FROM und ORDER BY x, y;
    \\
    \\\echo == unique on UPDATE
    \\CREATE TABLE v(id int PRIMARY KEY, k int UNIQUE, note text);
    \\INSERT INTO v VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c');
    \\SELECT diag($q$UPDATE v SET k = k + 1$q$);
    \\SELECT diag($q$UPDATE v SET k = 2 WHERE id = 1$q$);
    \\SELECT diag($q$UPDATE v SET note = 'x' WHERE id = 1$q$);
    \\SELECT diag($q$UPDATE v SET k = k + 10$q$);
    \\SELECT diag($q$UPDATE v SET k = 13 WHERE id IN (1, 2)$q$);
    \\SELECT diag($q$UPDATE v SET id = 3 WHERE id = 1$q$);
    \\SELECT diag($q$UPDATE v SET id = id, k = k$q$);
    \\BEGIN;
    \\DELETE FROM v WHERE id = 1;
    \\INSERT INTO v VALUES (1, 11, 'again');
    \\UPDATE v SET k = 100 WHERE id = 2;
    \\INSERT INTO v VALUES (5, 12, 'took 12');
    \\SELECT diag($q$INSERT INTO v VALUES (6, 100, 'dup of own update')$q$);
    \\UPDATE v SET id = 7 WHERE id = 5;
    \\INSERT INTO v VALUES (5, 14, 'five again');
    \\COMMIT;
    \\SELECT * FROM v ORDER BY id;
    \\
    \\\echo == ON CONFLICT and the other unique indexes
    \\SELECT diag($q$INSERT INTO v VALUES (2, 13, 'x') ON CONFLICT (id) DO UPDATE SET note = 'upserted'$q$);
    \\SELECT diag($q$INSERT INTO v VALUES (8, 13, 'x') ON CONFLICT (id) DO NOTHING$q$);
    \\SELECT diag($q$INSERT INTO v VALUES (8, 13, 'x') ON CONFLICT DO NOTHING$q$);
    \\SELECT diag($q$INSERT INTO v VALUES (2, 0, 'x') ON CONFLICT (id) DO UPDATE SET k = 13$q$);
    \\SELECT diag($q$INSERT INTO v VALUES (2, 0, 'x') ON CONFLICT (id) DO UPDATE SET k = 200$q$);
    \\SELECT * FROM v ORDER BY id;
    \\
    \\\echo == COPY
    \\COPY v FROM STDIN (DELIMITER ',');
    \\20,20,copied
    \\21,20,dup
    \\\.
    \\\echo :LAST_ERROR_SQLSTATE
    \\COPY v FROM STDIN (DELIMITER ',');
    \\20,20,copied
    \\21,21,copied too
    \\\.
    \\SELECT count(*) FROM v;
    \\
    \\\echo == deferrable unique
    \\CREATE TABLE du(id int, k int UNIQUE DEFERRABLE INITIALLY IMMEDIATE, CONSTRAINT du_id UNIQUE (id) DEFERRABLE INITIALLY DEFERRED);
    \\INSERT INTO du VALUES (1, 1), (2, 2), (3, 3);
    \\SELECT diag($q$UPDATE du SET k = k + 1$q$);
    \\SELECT diag($q$UPDATE du SET k = 4 WHERE id = 1$q$);
    \\SELECT diag($q$INSERT INTO du VALUES (4, 5), (5, 5)$q$);
    \\SELECT diag($q$UPDATE du SET k = CASE k WHEN 2 THEN 3 WHEN 3 THEN 2 ELSE k END$q$);
    \\BEGIN;
    \\INSERT INTO du VALUES (1, 10);
    \\UPDATE du SET id = 9 WHERE k = 10;
    \\COMMIT;
    \\BEGIN;
    \\INSERT INTO du VALUES (1, 11);
    \\COMMIT;
    \\\echo :LAST_ERROR_SQLSTATE
    \\BEGIN;
    \\SET CONSTRAINTS ALL DEFERRED;
    \\UPDATE du SET k = 2 WHERE id = 2;
    \\SET CONSTRAINTS du_k_key IMMEDIATE;
    \\\echo :LAST_ERROR_SQLSTATE
    \\ROLLBACK;
    \\BEGIN;
    \\SET CONSTRAINTS ALL DEFERRED;
    \\UPDATE du SET k = 2 WHERE id = 2;
    \\UPDATE du SET k = 30 WHERE id = 1;
    \\SET CONSTRAINTS ALL IMMEDIATE;
    \\COMMIT;
    \\SELECT * FROM du ORDER BY id;
    \\
    \\\echo == foreign keys: the referencing side
    \\CREATE TABLE p(id int PRIMARY KEY, code text UNIQUE, name text);
    \\CREATE TABLE c(id int PRIMARY KEY, pid int REFERENCES p, pcode text REFERENCES p(code) ON UPDATE CASCADE, note text);
    \\CREATE TABLE big(id bigint PRIMARY KEY);
    \\CREATE TABLE cb(id int, ref int REFERENCES big);
    \\CREATE TABLE p2(a int, b int, PRIMARY KEY (a, b));
    \\CREATE TABLE c2(id int, a int, b int, FOREIGN KEY (a, b) REFERENCES p2);
    \\CREATE TABLE c2f(id int, a int, b int, FOREIGN KEY (a, b) REFERENCES p2 MATCH FULL);
    \\INSERT INTO p VALUES (1, 'a', 'one'), (2, 'b', 'two'), (3, 'c', 'three');
    \\INSERT INTO big VALUES (1), (5000000000);
    \\INSERT INTO p2 VALUES (1, 1), (1, 2);
    \\INSERT INTO c VALUES (1, 1, 'a', 'x'), (2, NULL, NULL, 'y'), (3, 2, 'b', 'z');
    \\INSERT INTO c VALUES (4, 9, NULL, 'missing');
    \\\echo :LAST_ERROR_SQLSTATE
    \\SELECT diag($q$INSERT INTO c VALUES (4, 9, NULL, 'missing')$q$);
    \\SELECT diag($q$INSERT INTO c VALUES (4, 1, 'zz', 'missing code')$q$);
    \\SELECT diag($q$UPDATE c SET pid = 9 WHERE id = 1$q$);
    \\SELECT diag($q$UPDATE c SET note = 'n' WHERE id = 1$q$);
    \\SELECT diag($q$INSERT INTO cb VALUES (1, 1), (2, 2)$q$);
    \\SELECT diag($q$INSERT INTO c2 VALUES (1, 1, 2), (2, 1, NULL), (3, 9, NULL)$q$);
    \\SELECT diag($q$INSERT INTO c2 VALUES (4, 2, 2)$q$);
    \\SELECT diag($q$INSERT INTO c2f VALUES (1, 1, NULL)$q$);
    \\SELECT diag($q$INSERT INTO c2f VALUES (1, NULL, NULL), (2, 1, 1)$q$);
    \\SELECT diag($q$INSERT INTO c VALUES (5, 3, 'c', 'ok') ON CONFLICT (id) DO UPDATE SET pid = 9$q$);
    \\SELECT diag($q$INSERT INTO c VALUES (5, 3, 'c', 'ok') ON CONFLICT (id) DO UPDATE SET pid = 9$q$);
    \\COPY c FROM STDIN (DELIMITER ',');
    \\6,9,c,copied
    \\\.
    \\\echo :LAST_ERROR_SQLSTATE
    \\CREATE TABLE tree(id int PRIMARY KEY, parent int REFERENCES tree ON DELETE CASCADE, name text);
    \\SELECT diag($q$INSERT INTO tree VALUES (2, 1, 'child'), (1, NULL, 'root'), (3, 2, 'grandchild'), (4, NULL, 'other')$q$);
    \\SELECT diag($q$WITH x AS (INSERT INTO p VALUES (4, 'd', 'four') RETURNING id) INSERT INTO c SELECT 10, id, 'd', 'via with' FROM x$q$);
    \\SELECT diag($q$WITH x AS (INSERT INTO c VALUES (11, 5, NULL, 'parent later')) INSERT INTO p VALUES (5, 'e', 'five')$q$);
    \\SELECT * FROM c ORDER BY id;
    \\
    \\\echo == foreign keys: the referenced side
    \\SELECT diag($q$DELETE FROM p WHERE id = 1$q$);
    \\SELECT diag($q$UPDATE p SET id = 10 WHERE id = 1$q$);
    \\SELECT diag($q$UPDATE p SET name = 'uno' WHERE id = 1$q$);
    \\SELECT diag($q$UPDATE p SET code = 'aa' WHERE id = 1$q$);
    \\SELECT diag($q$UPDATE p SET id = id$q$);
    \\SELECT diag($q$DELETE FROM p WHERE id = 3$q$);
    \\SELECT * FROM c ORDER BY id;
    \\BEGIN;
    \\DELETE FROM c WHERE pid = 2;
    \\DELETE FROM p WHERE id = 2;
    \\ROLLBACK;
    \\CREATE TABLE q(id int PRIMARY KEY);
    \\CREATE TABLE qc(id int, qid int REFERENCES q);
    \\INSERT INTO q VALUES (1), (2);
    \\INSERT INTO qc VALUES (1, 1);
    \\SELECT diag($q$WITH d AS (DELETE FROM q WHERE id = 1 RETURNING id) INSERT INTO q SELECT id FROM d$q$);
    \\SELECT diag($q$WITH d AS (DELETE FROM q WHERE id = 1 RETURNING id) INSERT INTO q SELECT id + 10 FROM d$q$);
    \\SELECT diag($q$TRUNCATE q$q$);
    \\SELECT * FROM q ORDER BY id;
    \\
    \\\echo == ON DELETE and ON UPDATE actions
    \\CREATE TABLE pa(id int PRIMARY KEY);
    \\CREATE TABLE ch_cascade(id int PRIMARY KEY, pid int REFERENCES pa ON DELETE CASCADE ON UPDATE CASCADE);
    \\CREATE TABLE gch(id int, cid int REFERENCES ch_cascade ON DELETE CASCADE);
    \\CREATE TABLE ch_null(id int, pid int REFERENCES pa ON DELETE SET NULL ON UPDATE SET NULL, other int);
    \\CREATE TABLE ch_default(id int, pid int DEFAULT 0 REFERENCES pa ON DELETE SET DEFAULT);
    \\CREATE TABLE ch_restrict(id int, pid int REFERENCES pa ON DELETE RESTRICT ON UPDATE RESTRICT);
    \\CREATE TABLE ch_cols(id int, a int, b int, FOREIGN KEY (a, b) REFERENCES p2 ON DELETE SET NULL (b));
    \\INSERT INTO pa VALUES (0), (1), (2), (3), (4);
    \\INSERT INTO ch_cascade VALUES (10, 1), (11, 1), (12, 2);
    \\INSERT INTO gch VALUES (100, 10), (101, 11), (102, 12);
    \\INSERT INTO ch_null VALUES (1, 1, 7), (2, 2, 7);
    \\INSERT INTO ch_default VALUES (1, 1), (2, 3);
    \\INSERT INTO ch_restrict VALUES (1, 4);
    \\INSERT INTO ch_cols VALUES (1, 1, 2), (2, 1, 1);
    \\DELETE FROM pa WHERE id = 1;
    \\SELECT * FROM ch_cascade ORDER BY id;
    \\SELECT * FROM gch ORDER BY id;
    \\SELECT * FROM ch_null ORDER BY id;
    \\SELECT * FROM ch_default ORDER BY id;
    \\UPDATE pa SET id = 22 WHERE id = 2;
    \\SELECT * FROM ch_cascade ORDER BY id;
    \\SELECT * FROM ch_null ORDER BY id;
    \\DELETE FROM pa WHERE id = 3;
    \\SELECT * FROM ch_default ORDER BY id;
    \\SELECT diag($q$DELETE FROM pa WHERE id = 0$q$);
    \\SELECT diag($q$DELETE FROM pa WHERE id = 4$q$);
    \\SELECT diag($q$UPDATE pa SET id = 44 WHERE id = 4$q$);
    \\DELETE FROM c2 WHERE a = 1 AND b = 2;
    \\DELETE FROM p2 WHERE a = 1 AND b = 2;
    \\SELECT * FROM ch_cols ORDER BY id;
    \\DELETE FROM ch_cascade;
    \\SELECT count(*) FROM gch;
    \\CREATE TABLE selfdel(id int PRIMARY KEY, parent int REFERENCES selfdel ON DELETE CASCADE);
    \\INSERT INTO selfdel VALUES (1, NULL), (2, 1), (3, 2), (4, 3), (5, NULL);
    \\DELETE FROM selfdel WHERE id = 2;
    \\SELECT * FROM selfdel ORDER BY id;
    \\CREATE TABLE jn(id int PRIMARY KEY);
    \\CREATE TABLE co(id int, j1 int REFERENCES jn ON DELETE SET NULL, j2 int REFERENCES jn ON DELETE SET NULL);
    \\INSERT INTO jn VALUES (1), (2), (3), (4), (5), (6);
    \\INSERT INTO co VALUES (3, 5, 6);
    \\BEGIN;
    \\INSERT INTO co VALUES (1, 1, 2), (2, 3, 2);
    \\DELETE FROM jn WHERE id IN (1, 2);
    \\SELECT * FROM co ORDER BY id;
    \\COMMIT;
    \\DELETE FROM jn WHERE id IN (5, 6);
    \\SELECT * FROM co ORDER BY id;
    \\
    \\\echo == deferred foreign keys
    \\CREATE TABLE dp(id int PRIMARY KEY);
    \\CREATE TABLE dc(id int, pid int REFERENCES dp DEFERRABLE INITIALLY DEFERRED);
    \\CREATE TABLE dc2(id int, pid int REFERENCES dp DEFERRABLE);
    \\BEGIN;
    \\INSERT INTO dc VALUES (1, 1);
    \\INSERT INTO dp VALUES (1);
    \\COMMIT;
    \\BEGIN;
    \\INSERT INTO dc VALUES (2, 2);
    \\COMMIT;
    \\\echo :LAST_ERROR_SQLSTATE
    \\BEGIN;
    \\SET CONSTRAINTS ALL DEFERRED;
    \\INSERT INTO dc2 VALUES (1, 5);
    \\DELETE FROM dp WHERE id = 1;
    \\INSERT INTO dp VALUES (1), (5);
    \\SET CONSTRAINTS ALL IMMEDIATE;
    \\COMMIT;
    \\BEGIN;
    \\INSERT INTO dc2 VALUES (2, 6);
    \\ROLLBACK;
    \\BEGIN;
    \\SET CONSTRAINTS dc2_pid_fkey DEFERRED;
    \\INSERT INTO dc2 VALUES (2, 6);
    \\SET CONSTRAINTS dc2_pid_fkey IMMEDIATE;
    \\\echo :LAST_ERROR_SQLSTATE
    \\ROLLBACK;
    \\BEGIN;
    \\INSERT INTO dc VALUES (3, 7);
    \\SAVEPOINT s;
    \\INSERT INTO dc VALUES (4, 8);
    \\ROLLBACK TO s;
    \\INSERT INTO dp VALUES (7);
    \\COMMIT;
    \\BEGIN;
    \\DELETE FROM dp WHERE id = 7;
    \\COMMIT;
    \\\echo :LAST_ERROR_SQLSTATE
    \\SELECT * FROM dc ORDER BY id;
    \\SELECT * FROM dc2 ORDER BY id;
    \\
    \\\echo == constraints added to a table that has rows
    \\CREATE TABLE ad(id int, k int, v text, pid int);
    \\INSERT INTO ad VALUES (1, 1, NULL, 1), (2, 1, 'b', 7), (3, 2, 'c', NULL);
    \\ALTER TABLE ad ADD CONSTRAINT ad_k_key UNIQUE (k);
    \\\echo :LAST_ERROR_SQLSTATE
    \\CREATE UNIQUE INDEX ad_k_idx ON ad (k);
    \\CREATE UNIQUE INDEX ad_k_part ON ad (k) WHERE v IS NOT NULL;
    \\CREATE UNIQUE INDEX ad_k_expr ON ad ((k % 2));
    \\ALTER TABLE ad ADD PRIMARY KEY (id);
    \\ALTER TABLE ad ALTER COLUMN v SET NOT NULL;
    \\\echo :LAST_ERROR_SQLSTATE
    \\ALTER TABLE ad ADD CONSTRAINT ad_v_check CHECK (v <> 'b');
    \\\echo :LAST_ERROR_SQLSTATE
    \\ALTER TABLE ad ADD CONSTRAINT ad_v_nv CHECK (v <> 'b') NOT VALID;
    \\ALTER TABLE ad VALIDATE CONSTRAINT ad_v_nv;
    \\ALTER TABLE ad ADD CONSTRAINT ad_pid_fkey FOREIGN KEY (pid) REFERENCES p;
    \\\echo :LAST_ERROR_SQLSTATE
    \\ALTER TABLE ad ADD CONSTRAINT ad_pid_fkey FOREIGN KEY (pid) REFERENCES p NOT VALID;
    \\ALTER TABLE ad VALIDATE CONSTRAINT ad_pid_fkey;
    \\ALTER TABLE ad ADD COLUMN must int NOT NULL;
    \\\echo :LAST_ERROR_SQLSTATE
    \\ALTER TABLE ad ADD COLUMN must int NOT NULL DEFAULT 0;
    \\ALTER TABLE ad ADD COLUMN must2 int, ADD CONSTRAINT ad_must2 CHECK (must2 > 0);
    \\ALTER TABLE ad ADD COLUMN must3 int DEFAULT 0, ADD CONSTRAINT ad_must3 CHECK (must3 > 0);
    \\DELETE FROM ad WHERE id = 2;
    \\ALTER TABLE ad ADD CONSTRAINT ad_k_key UNIQUE (k);
    \\ALTER TABLE ad VALIDATE CONSTRAINT ad_pid_fkey;
    \\ALTER TABLE ad VALIDATE CONSTRAINT ad_v_nv;
    \\SELECT conname, contype, convalidated FROM pg_constraint WHERE conrelid = 'ad'::regclass ORDER BY conname;
    \\SELECT indexrelid::regclass FROM pg_index WHERE indrelid = 'ad'::regclass ORDER BY 1;
    \\
    \\\echo == exclusion constraints
    \\CREATE EXTENSION btree_gist;
    \\CREATE TABLE booking(id int, room int, during tsrange, EXCLUDE USING gist (room WITH =, during WITH &&));
    \\CREATE TABLE onlyrange(id int, r int4range, EXCLUDE USING gist (r WITH &&) WHERE (id > 0));
    \\INSERT INTO booking VALUES (1, 1, '[2024-01-01 10:00, 2024-01-01 12:00)'), (2, 2, '[2024-01-01 10:00, 2024-01-01 12:00)');
    \\SELECT diag($q$INSERT INTO booking VALUES (3, 1, '[2024-01-01 11:00, 2024-01-01 13:00)')$q$);
    \\SELECT diag($q$INSERT INTO booking VALUES (3, 1, '[2024-01-01 12:00, 2024-01-01 13:00)')$q$);
    \\SELECT diag($q$UPDATE booking SET during = '[2024-01-01 09:00, 2024-01-01 10:30)' WHERE id = 3$q$);
    \\SELECT diag($q$UPDATE booking SET during = '[2024-01-01 09:00, 2024-01-01 11:00)' WHERE id = 1$q$);
    \\SELECT diag($q$INSERT INTO booking VALUES (4, 3, '[2024-01-02, 2024-01-03)'), (5, 3, '[2024-01-02 12:00, 2024-01-04)')$q$);
    \\INSERT INTO onlyrange VALUES (1, '[1,5)'), (-1, '[1,5)');
    \\SELECT diag($q$INSERT INTO onlyrange VALUES (2, '[4,6)')$q$);
    \\SELECT diag($q$INSERT INTO onlyrange VALUES (-2, '[4,6)')$q$);
    \\SELECT * FROM booking ORDER BY id;
    \\INSERT INTO booking VALUES (6, 1, '[2024-01-01 10:30, 2024-01-01 11:30)');
    \\\echo :LAST_ERROR_SQLSTATE
    \\
    \\\echo == ADD CONSTRAINT inside a DO block with an exception handler
    \\CREATE TABLE t6(id int, k int);
    \\INSERT INTO t6 VALUES (1, 1), (2, 1);
    \\DO $$ BEGIN ALTER TABLE t6 ADD CONSTRAINT u6 UNIQUE (k); BEGIN PERFORM 1/0; EXCEPTION WHEN others THEN NULL; END; END $$;
    \\\echo :LAST_ERROR_SQLSTATE
    \\DO $$ BEGIN ALTER TABLE t6 ADD CONSTRAINT u6 UNIQUE (k); EXCEPTION WHEN unique_violation THEN RAISE NOTICE 'caught'; END $$;
    \\DO $$ BEGIN BEGIN PERFORM 1/0; EXCEPTION WHEN others THEN NULL; END; ALTER TABLE t6 ADD CONSTRAINT c6 CHECK (k > 1); END $$;
    \\\echo :LAST_ERROR_SQLSTATE
    \\DELETE FROM t6 WHERE id = 2;
    \\DO $$ BEGIN ALTER TABLE t6 ADD CONSTRAINT u6 UNIQUE (k); BEGIN PERFORM 1/0; EXCEPTION WHEN others THEN NULL; END; END $$;
    \\SELECT conname FROM pg_constraint WHERE conrelid = 't6'::regclass ORDER BY 1;
    \\
    \\\echo == SET CONSTRAINTS IMMEDIATE inside a savepoint that is rolled back
    \\CREATE TABLE p5(id int PRIMARY KEY);
    \\CREATE TABLE c5(id int, pid int REFERENCES p5 DEFERRABLE INITIALLY DEFERRED);
    \\BEGIN;
    \\INSERT INTO c5 VALUES (1, 7);
    \\SAVEPOINT s;
    \\INSERT INTO p5 VALUES (7);
    \\SET CONSTRAINTS ALL IMMEDIATE;
    \\ROLLBACK TO s;
    \\COMMIT;
    \\\echo :LAST_ERROR_SQLSTATE
    \\BEGIN;
    \\INSERT INTO c5 VALUES (2, 8);
    \\SAVEPOINT s;
    \\INSERT INTO p5 VALUES (8);
    \\SET CONSTRAINTS ALL IMMEDIATE;
    \\RELEASE s;
    \\COMMIT;
    \\SELECT * FROM c5 ORDER BY id;
    \\SELECT count(*) FROM c5 WHERE pid NOT IN (SELECT id FROM p5);
    \\
;

/// Two sessions side by side (the shell helpers of lock.zig).
const concurrent_body =
    \\Q -c "DROP TABLE IF EXISTS cu, cc, cp; CREATE TABLE cu(id int PRIMARY KEY, k int UNIQUE); CREATE TABLE cp(id int PRIMARY KEY); CREATE TABLE cc(id int, pid int REFERENCES cp)"
    \\Q -c "INSERT INTO cp VALUES (1), (2), (3), (4)"
    \\open A; open B
    \\
    \\echo "== the same new key in two transactions: the second waits for the first"
    \\send A "BEGIN; INSERT INTO cu VALUES (1, 1);"
    \\start B "INSERT INTO cu VALUES (2, 1);"
    \\send A "COMMIT;"
    \\finish B
    \\send A "BEGIN; INSERT INTO cu VALUES (3, 3);"
    \\start B "INSERT INTO cu VALUES (3, 30);"
    \\send A "ROLLBACK;"
    \\finish B
    \\send B "SELECT * FROM cu ORDER BY id;"
    \\show A; show B
    \\
    \\echo "== a key that another transaction deletes or changes"
    \\send A "BEGIN; DELETE FROM cu WHERE id = 1;"
    \\start B "INSERT INTO cu VALUES (1, 100);"
    \\send A "COMMIT;"
    \\finish B
    \\send A "BEGIN; UPDATE cu SET k = 31 WHERE id = 3;"
    \\start B "INSERT INTO cu VALUES (4, 30);"
    \\send A "COMMIT;"
    \\finish B
    \\send A "BEGIN; UPDATE cu SET k = 32 WHERE id = 3;"
    \\start B "INSERT INTO cu VALUES (5, 31);"
    \\send A "ROLLBACK;"
    \\finish B
    \\send B "SELECT * FROM cu ORDER BY id;"
    \\show A; show B
    \\
    \\echo "== REPEATABLE READ: keys committed after the snapshot"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM cu;"
    \\send A "INSERT INTO cu VALUES (6, 6);"
    \\send B "INSERT INTO cu VALUES (6, 60);"
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM cu;"
    \\send A "DELETE FROM cu WHERE id = 6;"
    \\send B "INSERT INTO cu VALUES (6, 60); COMMIT;"
    \\send B "SELECT * FROM cu ORDER BY id;"
    \\show A; show B
    \\
    \\echo "== a referenced row and a new referencing row in two transactions"
    \\send A "BEGIN; INSERT INTO cc VALUES (2, 2);"
    \\start B "DELETE FROM cp WHERE id = 2;"
    \\send A "COMMIT;"
    \\finish B
    \\send A "BEGIN; INSERT INTO cc VALUES (3, 3);"
    \\start B "DELETE FROM cp WHERE id = 3;"
    \\send A "ROLLBACK;"
    \\finish B
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM cc;"
    \\send A "INSERT INTO cc VALUES (4, 4);"
    \\send B "DELETE FROM cp WHERE id = 4;"
    \\send B "ROLLBACK;"
    \\send B "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM cc;"
    \\send A "BEGIN; DELETE FROM cp WHERE id = 1;"
    \\start B "INSERT INTO cc VALUES (1, 1);"
    \\send A "COMMIT;"
    \\finish B
    \\send B "ROLLBACK;"
    \\send B "SELECT * FROM cp ORDER BY id; SELECT * FROM cc ORDER BY id;"
    \\show A; show B
    \\close A; close B
    \\wait
    \\rm -rf "$DIR"
    \\
;

fn setUp(a: std.mem.Allocator, name: []const u8) !cl.Cluster {
    var c = try cl.Cluster.init(a, std.testing.io, name);
    errdefer c.deinit(true);
    try c.linkCompat();
    try c.init_db(try h.compatConf(a, managed));
    try c.start();
    for ([_][]const u8{ managed, plain }) |db|
        _ = try c.psql("postgres", try std.fmt.allocPrint(a, "CREATE DATABASE {s} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C.utf8'", .{db}));
    return c;
}

test "constraints on compat tables: unique, foreign keys, exclusion, deferred, and ADD CONSTRAINT on rows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try setUp(a, "compat_constraint");
    var failed = true;
    defer c.deinit(failed);

    const file = try c.writeWork("constraint.sql", script);
    const want = try c.psqlScript(plain, file);
    const got = try c.psqlScript(managed, file);
    try cl.expect(std.mem.eql(u8, want.out, got.out), "output differs\n--- Postgres\n{s}\n--- compat\n{s}\n--- compat errors\n{s}", .{ want.out, got.out, got.err });
    try cl.expect(std.mem.eql(u8, want.err, got.err), "errors differ\n--- Postgres\n{s}\n--- compat\n{s}", .{ want.err, got.err });

    const size = try c.psql(managed, "SELECT sum(pg_relation_size(oid)) FROM pg_class WHERE relname IN ('u', 'v', 'p', 'c', 'pa', 'ad', 'booking')");
    try cl.expect(std.mem.eql(u8, size, "0"), "compat tables have rows in Postgres: {s}", .{size});
    failed = false;
}

test "constraints on compat tables: two transactions writing the same key or a referenced row" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try setUp(a, "compat_constraint_conc");
    var failed = true;
    defer c.deinit(failed);

    const vars = try std.fmt.allocPrint(a, "PSQL='{s}/psql'\nSOCK='{s}'\nPORT={d}\nPGU='{s}'\n", .{ c.pg_bin, c.sock, c.pg_port, c.user });
    const file = try c.writeWork("constraint.sh", try std.mem.concat(a, u8, &.{ lock.script_head, vars, concurrent_body }));
    const want = try c.runOut(&.{ "bash", file, plain });
    const got = try c.runOut(&.{ "bash", file, managed });
    try cl.expect(std.mem.eql(u8, want, got), "script output differs\n--- Postgres\n{s}\n--- compat\n{s}", .{ want, got });
    failed = false;
}
