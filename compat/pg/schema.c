/*
 * Keeps the DuckDB file of a managed database in step with the tables of its Postgres catalog.
 *
 * Postgres stays the owner of the schema: CREATE, ALTER and DROP TABLE run in Postgres as
 * usual, and this file then gives DuckDB the same shape. In DuckDB a table is named by its
 * Postgres oid ("r<oid>") and a column by its attribute number ("a<attnum>"), so renames
 * cost nothing and never clash. duckpg_meta.tables and duckpg_meta.columns record what each
 * DuckDB table stands for; defaults, sequences, constraints (NOT NULL too: every write
 * goes through Postgres, which checks them), indexes, triggers and privileges stay in
 * Postgres only.
 *
 * A "compat table" is an ordinary table (relkind 'r') that is not temporary, not a partition
 * and not in a system schema, in a managed database.
 *
 * How it runs:
 *   - object_access_hook notes every relation that is created, altered or dropped;
 *   - when the outermost utility command returns, and before commit, each noted relation is
 *     compared with duckpg_meta and DuckDB gets the difference (CREATE, ADD/DROP COLUMN,
 *     ALTER TYPE, DROP TABLE);
 *   - this happens in one DuckDB transaction per Postgres transaction, on one connection to
 *     the database's worker that the backend keeps open. It commits at PRE_COMMIT, so a
 *     failure there aborts the Postgres transaction, and rolls back when Postgres aborts;
 *   - when a subtransaction rolls back, every relation touched so far is compared again, so
 *     DuckDB ends with the shape that Postgres commits;
 *   - DuckDB has no savepoints, and any error in a DuckDB transaction spoils it. So every
 *     statement that changes something in the DuckDB transaction (rows and shape) is written
 *     to a redo log (a temporary file). When a subtransaction rolls back after it changed
 *     something, or after DuckDB failed, the log is cut back to where the subtransaction
 *     began, and before DuckDB is used again (or at commit) its transaction starts over and
 *     runs the log again. The new DuckDB transaction has a newer snapshot: under REPEATABLE
 *     READ it sees what others committed since the first one began;
 *   - each start of the worker has a new generation. The first DuckDB transaction after a
 *     start (or after a Postgres abort that came after a DuckDB commit) compares every table,
 *     which repairs drift left by a crash between the two commits.
 */
#include "compat.h"

#include "access/htup_details.h"
#include "executor/executor.h"
#include "nodes/nodeFuncs.h"
#include "parser/parse_coerce.h"
#include "parser/parse_collate.h"
#include "parser/parse_expr.h"
#include "parser/parse_relation.h"
#include "parser/parse_type.h"
#include "utils/lsyscache.h"
#include "access/tupdesc_details.h"
#include "access/genam.h"
#include "access/heapam.h"
#include "access/relation.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/catalog.h"
#include "catalog/namespace.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_type.h"
#include "commands/dbcommands.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "tcop/tcopprot.h"
#include "nodes/parsenodes.h"
#include "access/parallel.h"
#include "storage/buffile.h"
#include "storage/lmgr.h"
#include "utils/resowner.h"
#include "storage/lock.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/snapmgr.h"
#include "executor/executor.h"

/* Milliseconds a backend waits for the worker of its database to listen. */
#define DUCKPG_CONNECT_WAIT_MS 30000
/* Advisory lock key (with the database oid) taken while every table is compared. */
#define DUCKPG_LOCK_KEY 0x6475636b

static object_access_hook_type prev_object_access_hook = NULL;

static DuckpgConn conn = {-1, InvalidOid};
static bool in_duck_txn = false;		/* a DuckDB transaction is open on conn */
static bool duck_committed = false;		/* this Postgres transaction committed DuckDB */
static bool resync_needed = false;		/* a subtransaction rolled back */
static bool duck_dirty = false;			/* this DuckDB transaction wrote (beyond `written`) */
static bool snapshot_stale = false;		/* a READ COMMITTED statement started since BEGIN */

/*
 * The redo log of the DuckDB transaction: records of a uint32 length and the statement, then
 * (duckpg.log) a uint32 count and that many replica forms, each a uint32 length and its SQL
 * and a uint32 length and the command tag it gives. A replica runs the forms in place of the
 * statement: they name rows by their values, not by a DuckDB rowid, which differs there.
 */
typedef struct RedoMark
{
	SubTransactionId subid;
	int64		len;
	int			fileno;
	off_t		off;
} RedoMark;

static BufFile *redo = NULL;
static int64 redo_len = 0;				/* bytes of the log that count */
static int	redo_fileno = 0;			/* where the next record goes */
static off_t redo_off = 0;
static List *redo_marks = NIL;			/* where each open subtransaction began */
static bool replay_needed = false;		/* a subtransaction that changed DuckDB rolled back */
static bool replaying = false;
static List *next_forms = NIL;			/* forms of the next statement (pairs of sql, tag) */
static void ensure_duck_txn(void);
static bool duck_broken = false;		/* a statement failed in the DuckDB transaction */
static bool duck_unusable = false;		/* a replay did not finish */
static int	utility_depth = 0;

/*
 * A column that ALTER TABLE ... ALTER COLUMN ... TYPE ... USING changes: Postgres computed its
 * new values from the old rows before the ALTER, into the DuckDB table "r<relid>_using<attnum>"
 * (rid, v), which the rebuild of the table reads (see prepare_using and alter_table).
 */
typedef struct UsingCol
{
	Oid			relid;
	int			attnum;
	int			depth;			/* utility_depth of the ALTER TABLE */
} UsingCol;

static List *using_cols = NIL;			/* in TopTransactionContext */
static List *pending = NIL;				/* relids noted since the last reconcile */
static List *touched = NIL;				/* relids reconciled in this transaction */
static List *written = NIL;				/* relids whose rows this transaction changed */
static List *partition_cmds = NIL;		/* RangeVars of ATTACH/DETACH PARTITION being run */
static bool callbacks_registered = false;

/* ---------------------------------------------------------------- which tables */

static bool
database_managed(void)
{
	char	   *name;

	if (!OidIsValid(MyDatabaseId) || IsParallelWorker() || IsBackgroundWorker)
		return false;
	name = get_database_name(MyDatabaseId);
	return name != NULL && duckpg_managed(name);
}

static bool
is_compat_class(Form_pg_class c)
{
	if (c->relkind != RELKIND_RELATION || c->relpersistence == RELPERSISTENCE_TEMP || c->relispartition ||
		c->relhassubclass)
		return false;
	if (IsCatalogNamespace(c->relnamespace) || IsToastNamespace(c->relnamespace) ||
		isAnyTempNamespace(c->relnamespace))
		return false;
	if (c->relnamespace == get_namespace_oid("information_schema", true))
		return false;
	return true;
}

/* True when `relid` is a table whose rows duck_compat keeps in DuckDB. */
bool
duckpg_is_compat_relation(Oid relid)
{
	HeapTuple	tup;
	bool		res;

	if (!database_managed())
		return false;
	tup = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(tup))
		return false;
	res = is_compat_class((Form_pg_class) GETSTRUCT(tup));
	ReleaseSysCache(tup);
	return res;
}

/* ---------------------------------------------------------------- type mapping */

static const char *
duck_scalar_type(Oid typid, int32 typmod)
{
	switch (typid)
	{
		case BOOLOID:
			return "BOOLEAN";
		case INT2OID:
			return "SMALLINT";
		case INT4OID:
			return "INTEGER";
		case INT8OID:
			return "BIGINT";
		case FLOAT4OID:
			return "FLOAT";
		case FLOAT8OID:
			return "DOUBLE";
		case NUMERICOID:
			if (typmod >= (int32) VARHDRSZ)
			{
				int			p = ((typmod - VARHDRSZ) >> 16) & 0xffff;
				int			s = (((typmod - VARHDRSZ) & 0x7ff) ^ 1024) - 1024;

				if (p >= 1 && p <= 38 && s >= 0 && s <= p)
					return psprintf("DECIMAL(%d,%d)", p, s);
				return "VARCHAR";
			}
			/* Postgres keeps each value's own scale (1.50 is not 1.5): the text keeps it too. */
			return "VARCHAR";
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
		case NAMEOID:
		case CHAROID:
			return "VARCHAR";
		case DATEOID:
			return "DATE";
		case TIMEOID:
			return "TIME";
		case TIMETZOID:
			return "TIMETZ";
		case TIMESTAMPOID:
			return "TIMESTAMP";
		case TIMESTAMPTZOID:
			return "TIMESTAMPTZ";
		case INTERVALOID:
			return "INTERVAL";
		case BYTEAOID:
			return "BLOB";
		case UUIDOID:
			return "UUID";
		case JSONOID:
		case JSONBOID:
			return "JSON";
		case OIDOID:
			return "UINTEGER";
		default:
			return "VARCHAR";
	}
}

/* The DuckDB type that holds values of a Postgres column of type `typid` / `typmod`. */
static const char *
duck_type(Oid typid, int32 typmod)
{
	Oid			elem;

	typid = getBaseTypeAndTypmod(typid, &typmod);
	elem = get_element_type(typid);
	if (OidIsValid(elem))
	{
		int32		emod = typmod;

		elem = getBaseTypeAndTypmod(elem, &emod);
		return psprintf("%s[]", duck_scalar_type(elem, emod));
	}
	return duck_scalar_type(typid, typmod);
}

const char *
duckpg_duck_type(Oid typid, int32 typmod)
{
	return duck_type(typid, typmod);
}

/* ---------------------------------------------------------------- DuckDB transaction */

static void duckpg_xact_callback(XactEvent event, void *arg);
static void duckpg_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
									SubTransactionId parentSubid, void *arg);
static void reconcile_relid(Oid relid, bool lock_first);

/* Whether a statement can change anything in the DuckDB transaction. */
static bool
is_write(const char *sql)
{
	while (*sql == ' ' || *sql == '\n')
		sql++;
	return pg_strncasecmp(sql, "SELECT", 6) != 0 && pg_strncasecmp(sql, "BEGIN", 5) != 0 &&
		pg_strncasecmp(sql, "COMMIT", 6) != 0 && pg_strncasecmp(sql, "ROLLBACK", 8) != 0;
}

static void
redo_write(const char *s)
{
	uint32		len = strlen(s);

	BufFileWrite(redo, &len, sizeof(len));
	BufFileWrite(redo, s, len);
	redo_len += sizeof(len) + len;
}

static void
redo_append(const char *sql, const char *tag)
{
	uint32		len = strlen(sql);
	uint32		n;
	ListCell   *lc;

	if (redo == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
		ResourceOwner owner = CurrentResourceOwner;

		/* The file lives until the transaction ends, whichever subtransaction made it. */
		CurrentResourceOwner = TopTransactionResourceOwner;
		redo = BufFileCreateTemp(false);
		CurrentResourceOwner = owner;
		MemoryContextSwitchTo(old);
	}
	if (BufFileSeek(redo, redo_fileno, redo_off, SEEK_SET) != 0)
		ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: could not seek in the redo log")));
	BufFileWrite(redo, &len, sizeof(len));
	BufFileWrite(redo, sql, len);
	redo_len += sizeof(len) + len;
	if (duckpg_log_on())
	{
		/*
		 * The statement replicates as it is unless the caller gave other forms; the
		 * worker's own bookkeeping (which start the file was compared at) not at all.
		 */
		if (next_forms != NIL)
			n = list_length(next_forms) / 2;
		else
			n = pg_strncasecmp(sql, "UPDATE duckpg_meta.state ", 25) == 0 ? 0 : 1;
		BufFileWrite(redo, &n, sizeof(n));
		redo_len += sizeof(n);
		if (next_forms != NIL)
			foreach(lc, next_forms)
				redo_write(lfirst(lc));
		else if (n == 1)
		{
			redo_write(sql);
			redo_write(tag ? tag : "");
		}
	}
	BufFileTell(redo, &redo_fileno, &redo_off);
}

/* Reads `len` bytes of the redo log into *buf (grown as needed), NUL terminated. */
static void
redo_read_str(char **buf, uint32 *cap)
{
	uint32		len;

	BufFileReadExact(redo, &len, sizeof(len));
	if (len + 1 > *cap)
	{
		*cap = Max(len + 1, 1024);
		*buf = *buf ? repalloc(*buf, *cap) : palloc(*cap);
	}
	if (len > 0)
		BufFileReadExact(redo, *buf, len);
	(*buf)[len] = '\0';
}

/* Keeps the redo log of the session connection, and notes when DuckDB failed. */
static void
session_after(DuckpgConn *c, const char *sql, DuckpgResult *res)
{
	List	   *forms = next_forms;

	if (!in_duck_txn || replaying)
		return;
	next_forms = NIL;
	if (res->error != NULL)
		duck_broken = true;
	else if (is_write(sql))
	{
		next_forms = forms;
		PG_TRY();
		{
			redo_append(sql, res->tag);
		}
		PG_FINALLY();
		{
			next_forms = NIL;
		}
		PG_END_TRY();
	}
}

/*
 * Runs a write in the DuckDB transaction whose replica forms are `forms` (pairs of SQL and
 * command tag, see the redo log). With duckpg.log off the forms are not needed and ignored.
 */
DuckpgResult *
duckpg_exec_with_forms(const char *sql, List *forms)
{
	DuckpgResult *volatile r = NULL;

	ensure_duck_txn();
	if (duckpg_log_on())
		next_forms = forms;
	/* No return inside PG_TRY: it would leave the error stack pointing at this frame. */
	PG_TRY();
	{
		r = duckpg_conn_exec(&conn, sql);
	}
	PG_FINALLY();
	{
		next_forms = NIL;
	}
	PG_END_TRY();
	return r;
}

static void
ensure_conn(void)
{
	if (conn.fd >= 0 && conn.dboid == MyDatabaseId)
		return;
	duckpg_conn_close(&conn);
	if (!duckpg_conn_open(&conn, MyDatabaseId, DUCKPG_CONNECT_WAIT_MS))
		ereport(ERROR,
				(errmsg("duckpg: the DuckDB worker of database \"%s\" is not running",
						get_database_name(MyDatabaseId)),
				 errhint("Check the server log for duckpg errors; the launcher starts a worker for each managed database.")));
	conn.after = session_after;
	/* This connection is a backend's: the worker takes its commits under duckpg.log. */
	duckpg_conn_send(&conn, 'b', "", 0);
}

static int64
stored_generation(void)
{
	DuckpgResult *r = duckpg_conn_exec(&conn, "SELECT generation FROM duckpg_meta.state");
	char	  **row;

	if (r->rows == NIL)
		return 0;
	row = linitial(r->rows);
	return row[0] ? strtoll(row[0], NULL, 10) : 0;
}

/* Starts a DuckDB transaction, BEGIN on a connection that may have broken since last time. */
static void
duck_begin(void)
{
	ensure_conn();
	if (!duckpg_conn_try(&conn, "BEGIN"))
	{
		/* The worker restarted: connect again once. */
		duckpg_conn_close(&conn);
		ensure_conn();
		(void) duckpg_conn_exec(&conn, "BEGIN");
	}
}

/*
 * A statement failed in DuckDB and the caller goes on without it (query.c lets Postgres run
 * the query): DuckDB's transaction is spoilt, so it starts over and runs the redo log before
 * DuckDB is used again.
 */
void
duckpg_duck_error_handled(void)
{
	if (in_duck_txn && duck_broken)
		replay_needed = true;
}

/* Starts the DuckDB transaction over and runs the redo log in it. */
static void
replay(void)
{
	char	   *buf = NULL;
	uint32		cap = 0;

	duck_unusable = true;
	replay_needed = false;
	if (in_duck_txn)
	{
		in_duck_txn = false;
		if (!duckpg_conn_try(&conn, "ROLLBACK"))
			duckpg_conn_close(&conn);
	}
	duck_begin();
	in_duck_txn = true;
	duck_broken = false;
	replaying = true;
	PG_TRY();
	{
		int64		pos = 0;

		if (redo_len > 0 && BufFileSeek(redo, 0, 0, SEEK_SET) != 0)
			ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: could not seek in the redo log")));
		while (pos < redo_len)
		{
			uint32		n;

			redo_read_str(&buf, &cap);
			pos += sizeof(uint32) + strlen(buf);
			(void) duckpg_conn_exec(&conn, buf);
			if (!duckpg_log_on())
				continue;
			/* The forms stay where they are; the commit reads them. */
			BufFileReadExact(redo, &n, sizeof(n));
			pos += sizeof(n);
			for (uint32 i = 0; i < 2 * n; i++)
			{
				redo_read_str(&buf, &cap);
				pos += sizeof(uint32) + strlen(buf);
			}
		}
	}
	PG_FINALLY();
	{
		replaying = false;
	}
	PG_END_TRY();
	if (buf)
		pfree(buf);
	duck_unusable = false;
}

/* Compares every table of the database with DuckDB. */
static void
reconcile_all(void)
{
	Relation	rel;
	TableScanDesc scan;
	HeapTuple	tup;
	List	   *relids = NIL;
	DuckpgResult *r;
	ListCell   *lc;

	rel = table_open(RelationRelationId, AccessShareLock);
	scan = table_beginscan_catalog(rel, 0, NULL);
	while ((tup = heap_getnext(scan, ForwardScanDirection)) != NULL)
	{
		Form_pg_class c = (Form_pg_class) GETSTRUCT(tup);

		if (is_compat_class(c))
			relids = list_append_unique_oid(relids, c->oid);
	}
	table_endscan(scan);
	table_close(rel, AccessShareLock);

	r = duckpg_conn_exec(&conn, "SELECT relid FROM duckpg_meta.tables");
	foreach(lc, r->rows)
	{
		char	  **row = lfirst(lc);

		if (row[0] != NULL)
			relids = list_append_unique_oid(relids, (Oid) strtoul(row[0], NULL, 10));
	}
	foreach(lc, relids)
		reconcile_relid(lfirst_oid(lc), true);
}

/*
 * Opens the DuckDB transaction of this Postgres transaction when it is not open yet. When
 * the worker started since the file was last compared with the catalog, compares every
 * table first, holding an advisory lock so that only one backend does it.
 */
static void
ensure_duck_txn(void)
{
	uint64		gen;

	if (replay_needed || duck_unusable)
	{
		snapshot_stale = false;
		replay();
		return;
	}
	if (in_duck_txn && snapshot_stale)
	{
		/*
		 * Under READ COMMITTED each statement sees what committed before it started. A
		 * DuckDB transaction that has only read starts again; one that wrote keeps its
		 * snapshot (it cannot let go of its own changes).
		 */
		snapshot_stale = false;
		if (written == NIL && touched == NIL && pending == NIL && !duck_dirty && redo_len == 0)
		{
			in_duck_txn = false;
			if (!duckpg_conn_try(&conn, "ROLLBACK"))
				duckpg_conn_close(&conn);
		}
	}
	snapshot_stale = false;
	if (in_duck_txn)
		return;
	if (!callbacks_registered)
	{
		RegisterXactCallback(duckpg_xact_callback, NULL);
		RegisterSubXactCallback(duckpg_subxact_callback, NULL);
		callbacks_registered = true;
	}
	duck_begin();
	in_duck_txn = true;
	/* A hot standby's file follows the primary's (duckpg.log), which compares it there. */
	if (RecoveryInProgress())
		return;
	gen = duckpg_worker_generation(MyDatabaseId);
	if ((uint64) stored_generation() == gen)
		return;

	/* Wait for any other backend doing the same, then look again with a fresh snapshot. */
	(void) duckpg_conn_exec(&conn, "ROLLBACK");
	in_duck_txn = false;
	DirectFunctionCall2(pg_advisory_xact_lock_int4,
						Int32GetDatum(DUCKPG_LOCK_KEY), Int32GetDatum((int32) MyDatabaseId));
	(void) duckpg_conn_exec(&conn, "BEGIN");
	in_duck_txn = true;
	gen = duckpg_worker_generation(MyDatabaseId);
	if ((uint64) stored_generation() == gen)
		return;
	duck_dirty = true;
	reconcile_all();
	(void) duckpg_conn_exec(&conn, psprintf("UPDATE duckpg_meta.state SET generation = " INT64_FORMAT, (int64) gen));
}

/*
 * Starts the DuckDB transaction over on what is committed now, running this transaction's
 * writes again in it. For a statement that holds ACCESS EXCLUSIVE on what it changes (ALTER
 * TABLE, TRUNCATE): Postgres works on every row committed before it got that lock, which an
 * older DuckDB snapshot may not see.
 */
void
duckpg_fresh_snapshot(void)
{
	if (!in_duck_txn)
	{
		ensure_duck_txn();
		return;
	}
	replay_needed = true;
	ensure_duck_txn();
}

/*
 * The connection to the worker of this database, inside the DuckDB transaction of the
 * current Postgres transaction (opened here when needed). Reads use it, so they see what
 * this transaction changed and keep one snapshot until commit.
 */
DuckpgConn *
duckpg_session(void)
{
	ensure_duck_txn();
	return &conn;
}

/* Called as each statement starts (an ExecutorStart hook in lock.c). */
void
duckpg_statement_start(void)
{
	if (in_duck_txn && !IsolationUsesXactSnapshot())
		snapshot_stale = true;
}

bool
duckpg_table_reshaped(Oid relid)
{
	return list_member_oid(touched, relid);
}

/* ---------------------------------------------------------------- one table */

typedef struct MetaCol
{
	int			attnum;
	char	   *type;
	bool		notnull;
} MetaCol;

static void
run(const char *fmt,...) pg_attribute_printf(1, 2);

static void
run(const char *fmt,...)
{
	StringInfoData buf;

	initStringInfo(&buf);
	for (;;)
	{
		va_list		args;
		int			needed;

		va_start(args, fmt);
		needed = appendStringInfoVA(&buf, fmt, args);
		va_end(args);
		if (needed == 0)
			break;
		enlargeStringInfo(&buf, needed);
	}
	(void) duckpg_conn_exec(&conn, buf.data);
}

static char *
duck_literal(const char *s)
{
	StringInfoData buf;

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '\'');
	for (; *s; s++)
	{
		if (*s == '\'')
			appendStringInfoChar(&buf, '\'');
		appendStringInfoChar(&buf, *s);
	}
	appendStringInfoChar(&buf, '\'');
	return buf.data;
}

/* Rewrites the duckpg_meta rows of `relid` from the Postgres catalog. */
static void
write_meta(Oid relid, Form_pg_class c, Relation rel, bool marker)
{
	TupleDesc	desc = RelationGetDescr(rel);
	StringInfoData buf;
	bool		any = false;
	int			i;

	run("DELETE FROM duckpg_meta.tables WHERE relid = %u", relid);
	run("DELETE FROM duckpg_meta.columns WHERE relid = %u", relid);
	run("INSERT INTO duckpg_meta.tables VALUES (%u, %s, %s)", relid,
		duck_literal(get_namespace_name(c->relnamespace)), duck_literal(NameStr(c->relname)));
	initStringInfo(&buf);
	appendStringInfoString(&buf, "INSERT INTO duckpg_meta.columns VALUES ");
	if (marker)
	{
		appendStringInfo(&buf, "(%u, 0, NULL, 'BOOLEAN', false)", relid);
		any = true;
	}
	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, i);

		if (a->attisdropped)
			continue;
		appendStringInfo(&buf, "%s(%u, %d, %s, %s, %s)", any ? ", " : "", relid, a->attnum,
						 duck_literal(NameStr(a->attname)), duck_literal(duck_type(a->atttypid, a->atttypmod)),
						 a->attnotnull ? "true" : "false");
		any = true;
	}
	if (any)
		(void) duckpg_conn_exec(&conn, buf.data);
}

/* The value that a new column gives the rows there, when Postgres computed it once. */
static char *
missing_value(Relation rel, Form_pg_attribute a)
{
	TupleDesc	desc = RelationGetDescr(rel);

	if (desc->constr && desc->constr->missing && desc->constr->missing[a->attnum - 1].am_present)
		return duckpg_value_sql(a, desc->constr->missing[a->attnum - 1].am_value, false);
	return NULL;
}

static MetaCol *
meta_col(List *meta, int attnum)
{
	ListCell   *lc;

	foreach(lc, meta)
		if (((MetaCol *) lfirst(lc))->attnum == attnum)
			return lfirst(lc);
	return NULL;
}

static UsingCol *
using_col(Oid relid, int attnum)
{
	ListCell   *lc;

	foreach(lc, using_cols)
	{
		UsingCol   *u = lfirst(lc);

		if (u->relid == relid && u->attnum == attnum)
			return u;
	}
	return NULL;
}

static bool
has_using(Oid relid)
{
	ListCell   *lc;

	foreach(lc, using_cols)
		if (((UsingCol *) lfirst(lc))->relid == relid)
			return true;
	return false;
}

/* Drops the tables of the USING values of `relid`, which its rebuild has read. */
static void
drop_using(Oid relid)
{
	List	   *keep = NIL;
	ListCell   *lc;
	MemoryContext old;

	old = MemoryContextSwitchTo(TopTransactionContext);
	foreach(lc, using_cols)
	{
		UsingCol   *u = lfirst(lc);

		if (u->relid == relid)
			run("DROP TABLE \"r%u_using%d\"", u->relid, u->attnum);
		else
			keep = lappend(keep, u);
	}
	using_cols = keep;
	MemoryContextSwitchTo(old);
}

/*
 * Before ALTER TABLE ... ALTER COLUMN ... TYPE ... USING on a compat table: Postgres would
 * compute the new values from each old row while rewriting the heap, which holds no rows here.
 * So the expression is computed here, by Postgres, over the rows in DuckDB (read on a fresh
 * snapshot, holding the ALTER's lock), and kept by rowid for the rebuild of the table.
 */
static void
prepare_using(AlterTableStmt *stmt)
{
	ParseState *pstate;
	ParseNamespaceItem *nsitem;
	Relation	rel;
	TupleDesc	desc;
	List	   *attnums = NIL;
	List	   *exprs = NIL;
	List	   *types = NIL;
	List	   *typmods = NIL;
	List	   *states = NIL;
	DuckpgReader reader;
	DuckpgResult *r;
	EState	   *estate;
	ExprContext *econtext;
	TupleTableSlot *slot;
	StringInfoData *bufs;
	int			nrows = 0;
	Oid			relid;
	bool		any = false;
	ListCell   *lc,
			   *lc2,
			   *lc3,
			   *lc4,
			   *lc5;
	int			k;

	if (stmt->objtype != OBJECT_TABLE)
		return;
	foreach(lc, stmt->cmds)
	{
		AlterTableCmd *cmd = lfirst(lc);

		if (cmd->subtype == AT_AlterColumnType && cmd->def != NULL && IsA(cmd->def, ColumnDef) &&
			((ColumnDef *) cmd->def)->raw_default != NULL)
			any = true;
	}
	if (!any)
		return;
	relid = RangeVarGetRelid(stmt->relation, AccessExclusiveLock, stmt->missing_ok);
	if (!OidIsValid(relid) || !duckpg_is_compat_relation(relid))
		return;
	duckpg_fresh_snapshot();

	rel = relation_open(relid, NoLock);
	desc = RelationGetDescr(rel);
	pstate = make_parsestate(NULL);
	nsitem = addRangeTableEntryForRelation(pstate, rel, AccessShareLock, NULL, false, true);
	addNSItemToQuery(pstate, nsitem, false, true, true);
	foreach(lc, stmt->cmds)
	{
		AlterTableCmd *cmd = lfirst(lc);
		ColumnDef  *def;
		AttrNumber	attnum;
		Oid			type;
		int32		typmod;
		Node	   *expr;

		if (cmd->subtype != AT_AlterColumnType || cmd->def == NULL || !IsA(cmd->def, ColumnDef) ||
			((ColumnDef *) cmd->def)->raw_default == NULL)
			continue;
		def = (ColumnDef *) cmd->def;
		attnum = get_attnum(relid, cmd->name);
		/* What Postgres refuses, it refuses with its own message in the ALTER itself. */
		if (attnum <= 0 || using_col(relid, attnum) != NULL)
			continue;
		typenameTypeIdAndMod(pstate, def->typeName, &type, &typmod);
		expr = transformExpr(pstate, copyObject(def->raw_default), EXPR_KIND_ALTER_COL_TRANSFORM);
		assign_expr_collations(pstate, expr);
		expr = coerce_to_target_type(pstate, expr, exprType(expr), type, typmod,
									 COERCION_ASSIGNMENT, COERCE_IMPLICIT_CAST, -1);
		if (expr == NULL)
			continue;
		attnums = lappend_int(attnums, attnum);
		exprs = lappend(exprs, expr);
		types = lappend_oid(types, type);
		typmods = lappend_int(typmods, typmod);
	}
	if (attnums == NIL)
	{
		free_parsestate(pstate);
		relation_close(rel, NoLock);
		return;
	}

	estate = CreateExecutorState();
	econtext = GetPerTupleExprContext(estate);
	slot = MakeSingleTupleTableSlot(desc, &TTSOpsVirtual);
	econtext->ecxt_scantuple = slot;
	foreach(lc, exprs)
		states = lappend(states, ExecPrepareExpr((Expr *) lfirst(lc), estate));
	bufs = palloc0(sizeof(StringInfoData) * list_length(attnums));
	k = 0;
	forboth(lc, attnums, lc2, types)
	{
		run("CREATE TABLE \"r%u_using%d\" (rid BIGINT, v %s)", relid, lfirst_int(lc),
			duck_type(lfirst_oid(lc2), list_nth_int(typmods, k)));
		initStringInfo(&bufs[k]);
		k++;
	}

	duckpg_reader_init(&reader, desc, NIL, true);
	r = duckpg_conn_exec(&conn, psprintf("SELECT %s FROM \"r%u\"", reader.select_list, relid));
	foreach(lc, r->rows)
	{
		int64		rowid;

		ExecClearTuple(slot);
		duckpg_reader_values(&reader, lfirst(lc), slot->tts_values, slot->tts_isnull, desc->natts, &rowid);
		ExecStoreVirtualTuple(slot);
		k = 0;
		forfour(lc2, attnums, lc3, states, lc4, types, lc5, typmods)
		{
			FormData_pg_attribute att = *TupleDescAttr(desc, lfirst_int(lc2) - 1);
			bool		isnull;
			Datum		v = ExecEvalExprSwitchContext(lfirst(lc3), econtext, &isnull);

			att.atttypid = lfirst_oid(lc4);
			att.atttypmod = lfirst_int(lc5);
			appendStringInfo(&bufs[k], "%s(" INT64_FORMAT ", %s)", bufs[k].len ? ", " : "",
							 rowid, duckpg_value_sql(&att, v, isnull));
			k++;
		}
		ResetExprContext(econtext);
		if (++nrows % 500 == 0 || lnext(r->rows, lc) == NULL)
		{
			k = 0;
			foreach(lc2, attnums)
			{
				if (bufs[k].len > 0)
					run("INSERT INTO \"r%u_using%d\" VALUES %s", relid, lfirst_int(lc2), bufs[k].data);
				resetStringInfo(&bufs[k]);
				k++;
			}
		}
	}
	ExecDropSingleTupleTableSlot(slot);
	FreeExecutorState(estate);
	free_parsestate(pstate);
	relation_close(rel, NoLock);

	foreach(lc, attnums)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
		UsingCol   *u = palloc(sizeof(UsingCol));

		u->relid = relid;
		u->attnum = lfirst_int(lc);
		u->depth = utility_depth;
		using_cols = lappend(using_cols, u);
		MemoryContextSwitchTo(old);
	}
}

/*
 * Gives the DuckDB table of `rel` the columns it has in Postgres now, keeping its rows.
 *
 * DuckDB cannot commit a transaction that changed rows of a table and then added, dropped or
 * retyped one of its columns. When this transaction has written to the table, it is rebuilt
 * instead: a new table with the new columns gets every row, and takes the old one's name.
 */
static void
alter_table(Oid relid, Relation rel, List *meta, bool marker)
{
	TupleDesc	desc = RelationGetDescr(rel);
	bool		has_marker = meta_col(meta, 0) != NULL;
	bool		changed = marker != has_marker;
	bool		rebuild;
	List	   *added = NIL;
	ListCell   *lc;
	int			i;

	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, i);
		MetaCol    *m;

		if (a->attisdropped)
			continue;
		m = meta_col(meta, a->attnum);
		if (m == NULL)
		{
			added = lappend(added, a);
			changed = true;
		}
		else if (strcmp(duck_type(a->atttypid, a->atttypmod), m->type) != 0)
			changed = true;
	}
	foreach(lc, meta)
	{
		MetaCol    *m = lfirst(lc);

		if (m->attnum > 0 &&
			(m->attnum > desc->natts || TupleDescAttr(desc, m->attnum - 1)->attisdropped))
			changed = true;
	}
	if (has_using(relid))
		changed = true;
	if (!changed)
		return;

	/*
	 * Postgres changes the table holding ACCESS EXCLUSIVE, so it changes every row committed
	 * before it got the lock. The DuckDB transaction may have started before some of them
	 * committed: start it again on what is committed now, so they are changed (and kept) too.
	 * prepare_using already did, and read the rowids the rebuild matches on: not again.
	 */
	if (!has_using(relid))
		duckpg_fresh_snapshot();

	/*
	 * DuckDB fills a new column's default by writing every row, unless the default is a plain
	 * constant, so a column that gives the rows a value counts as a write too.
	 */
	rebuild = list_member_oid(written, relid) || has_using(relid);
	foreach(lc, added)
		if (!rebuild && missing_value(rel, lfirst(lc)) != NULL)
		{
			DuckpgResult *r = duckpg_conn_exec(&conn, psprintf("SELECT 1 FROM \"r%u\" LIMIT 1", relid));

			rebuild = r->rows != NIL;
			break;
		}

	if (rebuild)
	{
		StringInfoData create;
		StringInfoData select;
		bool		first = true;

		initStringInfo(&create);
		initStringInfo(&select);
		appendStringInfo(&create, "CREATE TABLE \"r%u_rebuild\" (", relid);
		if (marker)
		{
			appendStringInfoString(&create, "_duckpg_empty BOOLEAN");
			appendStringInfoString(&select, has_marker ? "_duckpg_empty" : "NULL");
			first = false;
		}
		for (i = 0; i < desc->natts; i++)
		{
			Form_pg_attribute a = TupleDescAttr(desc, i);
			const char *t;
			char	   *v;

			if (a->attisdropped)
				continue;
			t = duck_type(a->atttypid, a->atttypmod);
			if (using_col(relid, a->attnum) != NULL)
				v = psprintf("(SELECT u.v FROM \"r%u_using%d\" u WHERE u.rid = src.rowid)", relid, a->attnum);
			else if (meta_col(meta, a->attnum) == NULL)
				v = missing_value(rel, a) ? missing_value(rel, a) : "NULL";
			else if (strcmp(t, meta_col(meta, a->attnum)->type) != 0)
				v = psprintf("CAST(\"a%d\" AS %s)", a->attnum, t);
			else
				v = psprintf("\"a%d\"", a->attnum);
			appendStringInfo(&create, "%s\"a%d\" %s", first ? "" : ", ", a->attnum, t);
			appendStringInfo(&select, "%s%s", first ? "" : ", ", v);
			first = false;
		}
		run("%s)", create.data);
		run("INSERT INTO \"r%u_rebuild\" SELECT %s FROM \"r%u\" src", relid, select.data, relid);
		run("DROP TABLE \"r%u\"", relid);
		run("ALTER TABLE \"r%u_rebuild\" RENAME TO \"r%u\"", relid, relid);
		drop_using(relid);
		duckpg_note_write(relid);
	}
	else
	{
		/* New columns first, so the table never runs out of columns. */
		foreach(lc, added)
		{
			Form_pg_attribute a = lfirst(lc);

			run("ALTER TABLE \"r%u\" ADD COLUMN \"a%d\" %s", relid, a->attnum,
				duck_type(a->atttypid, a->atttypmod));
		}
		if (marker && !has_marker)
			run("ALTER TABLE \"r%u\" ADD COLUMN _duckpg_empty BOOLEAN", relid);
		foreach(lc, meta)
		{
			MetaCol    *m = lfirst(lc);
			Form_pg_attribute a = NULL;
			const char *t;

			if (m->attnum == 0)
			{
				if (!marker)
					run("ALTER TABLE \"r%u\" DROP COLUMN _duckpg_empty", relid);
				continue;
			}
			if (m->attnum <= desc->natts && !TupleDescAttr(desc, m->attnum - 1)->attisdropped)
				a = TupleDescAttr(desc, m->attnum - 1);
			if (a == NULL)
			{
				run("ALTER TABLE \"r%u\" DROP COLUMN \"a%d\"", relid, m->attnum);
				continue;
			}
			t = duck_type(a->atttypid, a->atttypmod);
			if (strcmp(t, m->type) != 0)
				run("ALTER TABLE \"r%u\" ALTER COLUMN \"a%d\" TYPE %s", relid, m->attnum, t);
		}
	}

	/* A default computed for each row (or a stored generated column) is computed last. */
	foreach(lc, added)
		duckpg_fill_new_column(rel, lfirst(lc));
}

/* Notes that this transaction changed rows of `relid` in DuckDB. */
void
duckpg_note_write(Oid relid)
{
	MemoryContext old;

	if (list_member_oid(written, relid))
		return;
	old = MemoryContextSwitchTo(TopTransactionContext);
	written = lappend_oid(written, relid);
	MemoryContextSwitchTo(old);
}

/*
 * A table whose rows Postgres keeps from now on (it became a partition or got an inheritance
 * child) gets the rows it has in DuckDB in its own heap and indexes, so that Postgres sees
 * them, and checks them (ATTACH PARTITION reads the heap to check the partition bound).
 * With `clear`, they also leave the DuckDB table.
 */
static void
rows_to_heap(Oid relid, bool clear)
{
	Relation	rel;
	TupleDesc	desc;
	DuckpgReader reader;
	DuckpgResult *r;
	EState	   *estate;
	ResultRelInfo *rri;
	TupleTableSlot *slot;
	CommandId	cid;
	ListCell   *lc;

	r = duckpg_conn_exec(&conn, psprintf("SELECT count(*) FROM duckpg_meta.tables WHERE relid = %u", relid));
	if (r->rows == NIL || strcmp(((char **) linitial(r->rows))[0], "0") == 0)
		return;
	rel = table_open(relid, NoLock);
	desc = RelationGetDescr(rel);
	duckpg_reader_init(&reader, desc, NIL, false);
	r = duckpg_conn_exec(&conn, psprintf("SELECT %s FROM \"r%u\"", reader.select_list, relid));
	if (r->rows != NIL)
	{
		estate = CreateExecutorState();
		rri = makeNode(ResultRelInfo);
		InitResultRelInfo(rri, rel, 0, NULL, 0);
		ExecOpenIndices(rri, false);
		slot = table_slot_create(rel, NULL);
		cid = GetCurrentCommandId(true);
		foreach(lc, r->rows)
		{
			ExecClearTuple(slot);
			duckpg_reader_values(&reader, lfirst(lc), slot->tts_values, slot->tts_isnull, desc->natts, NULL);
			ExecStoreVirtualTuple(slot);
			table_tuple_insert(rel, slot, cid, 0, NULL);
			if (rri->ri_NumIndices > 0)
				(void) ExecInsertIndexTuples(rri, slot, estate, false, false, NULL, NIL, false);
			ResetPerTupleExprContext(estate);
		}
		ExecDropSingleTupleTableSlot(slot);
		ExecCloseIndices(rri);
		FreeExecutorState(estate);
		if (clear)
		{
			run("DELETE FROM \"r%u\"", relid);
			duckpg_note_write(relid);
		}
		CommandCounterIncrement();
	}
	table_close(rel, NoLock);
}

/*
 * A table that becomes a compat table (a partition that is detached, a table that Postgres
 * wrote before) brings the rows of its heap into its new DuckDB table, and they leave the heap.
 */
static void
heap_rows_to_duck(Relation rel, bool marker)
{
	Oid			relid = RelationGetRelid(rel);
	TupleDesc	desc = RelationGetDescr(rel);
	Snapshot	snap;
	TableScanDesc scan;
	TupleTableSlot *slot;
	StringInfoData cols;
	StringInfoData vals;
	int			nrows = 0;
	int			i;

	CommandCounterIncrement();
	snap = RegisterSnapshot(GetLatestSnapshot());
	slot = table_slot_create(rel, NULL);
	scan = table_beginscan(rel, snap, 0, NULL);
	initStringInfo(&cols);
	initStringInfo(&vals);
	if (marker)
		appendStringInfoString(&cols, "_duckpg_empty");
	for (i = 0; i < desc->natts; i++)
		if (!TupleDescAttr(desc, i)->attisdropped)
			appendStringInfo(&cols, "%s\"a%d\"", cols.len ? ", " : "", i + 1);
	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		bool		first = true;

		slot_getallattrs(slot);
		appendStringInfoString(&vals, vals.len ? ", (" : "(");
		if (marker)
		{
			appendStringInfoString(&vals, "NULL");
			first = false;
		}
		for (i = 0; i < desc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(desc, i);

			if (att->attisdropped)
				continue;
			appendStringInfo(&vals, "%s%s", first ? "" : ", ",
							 duckpg_value_sql(att, slot->tts_values[i], slot->tts_isnull[i]));
			first = false;
		}
		appendStringInfoChar(&vals, ')');
		simple_table_tuple_delete(rel, &slot->tts_tid, snap);
		if (++nrows % 500 == 0)
		{
			run("INSERT INTO \"r%u\" (%s) VALUES %s", relid, cols.data, vals.data);
			resetStringInfo(&vals);
		}
	}
	if (vals.len > 0)
		run("INSERT INTO \"r%u\" (%s) VALUES %s", relid, cols.data, vals.data);
	table_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);
	UnregisterSnapshot(snap);
	if (nrows > 0)
	{
		duckpg_note_write(relid);
		CommandCounterIncrement();
	}
}

/*
 * Gives DuckDB the shape that `relid` has in the Postgres catalog now. With `lock_first`
 * (comparing every table), the relation is locked first, so a table created or dropped by a
 * transaction that has committed in DuckDB but not yet in Postgres is seen as it will be.
 */
static void
reconcile_relid(Oid relid, bool lock_first)
{
	HeapTuple	tup;
	bool		compat = false;
	bool		still_table = false;
	bool		in_meta;
	List	   *meta = NIL;
	DuckpgResult *r;
	ListCell   *lc;

	if (lock_first)
		LockRelationOid(relid, AccessShareLock);
	tup = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (HeapTupleIsValid(tup))
	{
		Form_pg_class c = (Form_pg_class) GETSTRUCT(tup);

		/* Indexes, sequences, views and temp tables never become compat tables. */
		if (c->relkind != RELKIND_RELATION || c->relpersistence == RELPERSISTENCE_TEMP)
		{
			ReleaseSysCache(tup);
			if (lock_first)
				UnlockRelationOid(relid, AccessShareLock);
			return;
		}
		compat = is_compat_class(c);
		still_table = true;
		ReleaseSysCache(tup);
	}

	ensure_duck_txn();
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

		touched = list_append_unique_oid(touched, relid);
		MemoryContextSwitchTo(old);
	}

	r = duckpg_conn_exec(&conn, psprintf("SELECT c.attnum, c.type, c.not_null FROM duckpg_meta.tables t "
										 "LEFT JOIN duckpg_meta.columns c ON c.relid = t.relid "
										 "WHERE t.relid = %u ORDER BY c.attnum", relid));
	in_meta = r->rows != NIL;
	foreach(lc, r->rows)
	{
		char	  **row = lfirst(lc);
		MetaCol    *m;

		if (row[0] == NULL)
			continue;
		m = palloc(sizeof(MetaCol));
		m->attnum = atoi(row[0]);
		m->type = row[1] ? row[1] : "";
		m->notnull = row[2] != NULL && strcmp(row[2], "true") == 0;
		meta = lappend(meta, m);
	}

	if (!compat)
	{
		if (in_meta)
		{
			/* A table that is still there (a partition, a parent) keeps its rows in its heap. */
			if (still_table)
				rows_to_heap(relid, false);
			run("DROP TABLE IF EXISTS \"r%u\"", relid);
			run("DELETE FROM duckpg_meta.columns WHERE relid = %u", relid);
			run("DELETE FROM duckpg_meta.tables WHERE relid = %u", relid);
		}
	}
	else
	{
		Relation	rel = relation_open(relid, NoLock);
		TupleDesc	desc = RelationGetDescr(rel);
		Form_pg_class c = rel->rd_rel;
		int			live = 0;
		bool		marker;
		int			i;

		for (i = 0; i < desc->natts; i++)
			if (!TupleDescAttr(desc, i)->attisdropped)
				live++;
		/* DuckDB has no tables without columns: such a table keeps a marker column. */
		marker = live == 0;

		if (!in_meta)
		{
			StringInfoData buf;
			bool		first = true;

			initStringInfo(&buf);
			appendStringInfo(&buf, "CREATE TABLE \"r%u\" (", relid);
			if (marker)
			{
				appendStringInfoString(&buf, "_duckpg_empty BOOLEAN");
				first = false;
			}
			for (i = 0; i < desc->natts; i++)
			{
				Form_pg_attribute a = TupleDescAttr(desc, i);

				if (a->attisdropped)
					continue;
				appendStringInfo(&buf, "%s\"a%d\" %s", first ? "" : ", ", a->attnum,
								 duck_type(a->atttypid, a->atttypmod));
				first = false;
			}
			appendStringInfoChar(&buf, ')');
			(void) duckpg_conn_exec(&conn, buf.data);
			heap_rows_to_duck(rel, marker);
		}
		else
			alter_table(relid, rel, meta, marker);
		write_meta(relid, c, rel, marker);
		relation_close(rel, NoLock);
	}
	if (lock_first)
		UnlockRelationOid(relid, AccessShareLock);
}

/* Reconciles what was noted since the last call (everything touched after a rollback to savepoint). */
static void
reconcile_pending(void)
{
	List	   *todo;
	ListCell   *lc;
	MemoryContext old;

	if (pending == NIL && !resync_needed)
		return;
	old = MemoryContextSwitchTo(TopTransactionContext);
	todo = pending;
	if (resync_needed)
		todo = list_concat_unique_oid(list_copy(touched), pending);
	pending = NIL;
	resync_needed = false;
	MemoryContextSwitchTo(old);

	CommandCounterIncrement();
	foreach(lc, todo)
	{
		old = MemoryContextSwitchTo(TopTransactionContext);
		reconcile_relid(lfirst_oid(lc), false);
		MemoryContextSwitchTo(old);
	}
}

/* ---------------------------------------------------------------- hooks and callbacks */

static void
duckpg_object_access(ObjectAccessType access, Oid classId, Oid objectId, int subId, void *arg)
{
	if (prev_object_access_hook)
		prev_object_access_hook(access, classId, objectId, subId, arg);
	if (classId != RelationRelationId)
		return;
	if (access != OAT_POST_CREATE && access != OAT_DROP && access != OAT_POST_ALTER)
		return;
	if (!IsTransactionState() || !database_managed())
		return;
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

		pending = list_append_unique_oid(pending, objectId);
		MemoryContextSwitchTo(old);
	}
	if (!callbacks_registered)
	{
		RegisterXactCallback(duckpg_xact_callback, NULL);
		RegisterSubXactCallback(duckpg_subxact_callback, NULL);
		callbacks_registered = true;
	}
}

/*
 * Commits the DuckDB transaction. With duckpg.log on, a transaction that wrote sends the
 * replica forms of its writes first ('y' frames), then commits with 'Y': the worker logs
 * the forms and the commit together, in the order transactions commit.
 */
static void
duck_commit(void)
{
	StringInfoData chunk;
	char	   *buf = NULL;
	uint32		cap = 0;
	int64		pos = 0;

	if (!duckpg_log_on() || redo_len == 0)
	{
		(void) duckpg_conn_exec(&conn, "COMMIT");
		return;
	}
	initStringInfo(&chunk);
	if (BufFileSeek(redo, 0, 0, SEEK_SET) != 0)
		ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: could not seek in the redo log")));
	while (pos < redo_len)
	{
		uint32		n;

		redo_read_str(&buf, &cap);
		pos += sizeof(uint32) + strlen(buf);
		BufFileReadExact(redo, &n, sizeof(n));
		pos += sizeof(n);
		for (uint32 i = 0; i < 2 * n; i++)
		{
			uint32		len;

			redo_read_str(&buf, &cap);
			len = strlen(buf);
			pos += sizeof(uint32) + len;
			appendBinaryStringInfo(&chunk, (char *) &len, sizeof(len));
			appendBinaryStringInfo(&chunk, buf, len);
		}
		if (chunk.len >= 4 * 1024 * 1024)
		{
			duckpg_conn_send(&conn, 'y', chunk.data, chunk.len);
			resetStringInfo(&chunk);
		}
	}
	if (chunk.len > 0)
		duckpg_conn_send(&conn, 'y', chunk.data, chunk.len);
	(void) duckpg_conn_exec_kind(&conn, 'Y', "", 0, "COMMIT");

	/*
	 * A cancel or a termination that came while the worker waited for standbys ended the wait,
	 * not the commit, which DuckDB already made: as SyncRepWaitForLSN does.
	 */
	if (duckpg_commit_wait_canceled)
	{
		duckpg_commit_wait_canceled = false;
		if (ProcDiePending)
		{
			ereport(WARNING,
					(errcode(ERRCODE_ADMIN_SHUTDOWN),
					 errmsg("canceling the wait for synchronous replication and terminating connection due to administrator command"),
					 errdetail("The transaction has already committed locally, but might not have been replicated to the standby.")));
			whereToSendOutput = DestNone;
		}
		else if (QueryCancelPending)
		{
			QueryCancelPending = false;
			ereport(WARNING,
					(errmsg("canceling wait for synchronous replication due to user request"),
					 errdetail("The transaction has already committed locally, but might not have been replicated to the standby.")));
		}
	}
}

static void
reset_txn_state(void)
{
	pending = NIL;
	touched = NIL;
	written = NIL;
	partition_cmds = NIL;
	using_cols = NIL;
	resync_needed = false;
	duck_dirty = false;
	snapshot_stale = false;
	if (redo != NULL)
		BufFileClose(redo);
	redo = NULL;
	redo_len = 0;
	redo_fileno = 0;
	redo_off = 0;
	redo_marks = NIL;
	replay_needed = false;
	replaying = false;
	duck_broken = false;
	duck_unusable = false;
	utility_depth = 0;
	in_duck_txn = false;
	duck_committed = false;
	next_forms = NIL;
}

static void
duckpg_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PARALLEL_PRE_COMMIT:
			/* What rolled back to a savepoint must be gone before DuckDB commits. */
			if (in_duck_txn && (replay_needed || duck_unusable))
				ensure_duck_txn();
			reconcile_pending();
			if (in_duck_txn)
			{
				/* A COMMIT that fails has rolled back in DuckDB already. */
				in_duck_txn = false;
				duck_commit();
				duck_committed = true;
			}
			break;
		case XACT_EVENT_PRE_PREPARE:
			if (in_duck_txn || pending != NIL)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("duckpg: cannot PREPARE a transaction that changed tables of a managed database")));
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PREPARE:
			reset_txn_state();
			break;
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
			if (in_duck_txn && !duckpg_conn_try(&conn, "ROLLBACK"))
				duckpg_conn_close(&conn);
			if (duck_committed && conn.fd >= 0)
			{
				/* DuckDB has what Postgres just threw away: the next transaction compares all. */
				if (!duckpg_conn_try(&conn, "UPDATE duckpg_meta.state SET generation = -1"))
					duckpg_conn_close(&conn);
			}
			reset_txn_state();
			break;
	}
}

static void
duckpg_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
						SubTransactionId parentSubid, void *arg)
{
	RedoMark   *m;
	MemoryContext old;

	switch (event)
	{
		case SUBXACT_EVENT_START_SUB:
			old = MemoryContextSwitchTo(TopTransactionContext);
			m = palloc(sizeof(RedoMark));
			m->subid = mySubid;
			m->len = redo_len;
			m->fileno = redo_fileno;
			m->off = redo_off;
			redo_marks = lcons(m, redo_marks);
			MemoryContextSwitchTo(old);
			break;
		case SUBXACT_EVENT_COMMIT_SUB:
		case SUBXACT_EVENT_ABORT_SUB:
			if (redo_marks == NIL)
				break;
			m = linitial(redo_marks);
			if (m->subid != mySubid)
				break;
			redo_marks = list_delete_first(redo_marks);
			if (event == SUBXACT_EVENT_ABORT_SUB && in_duck_txn && (redo_len > m->len || duck_broken))
			{
				redo_len = m->len;
				redo_fileno = m->fileno;
				redo_off = m->off;
				replay_needed = true;
			}
			pfree(m);
			break;
		default:
			break;
	}
	if (event == SUBXACT_EVENT_ABORT_SUB && (touched != NIL || pending != NIL))
		resync_needed = true;
}

/* Notes a table whose kind (compat table or not) the utility command running may change. */
static void
note_partition_cmd(RangeVar *name)
{
	MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

	partition_cmds = lappend(partition_cmds, copyObject(name));
	MemoryContextSwitchTo(old);
}

void
duckpg_schema_before_utility(Node *parsetree)
{
	utility_depth++;

	/*
	 * ATTACH and DETACH PARTITION change whether a table is a partition without an
	 * object-access event for that table, so it is noted here.
	 */
	if (IsA(parsetree, AlterTableStmt) && IsTransactionState() && database_managed())
	{
		ListCell   *lc;

		foreach(lc, ((AlterTableStmt *) parsetree)->cmds)
		{
			AlterTableCmd *cmd = lfirst(lc);

			if ((cmd->subtype == AT_AttachPartition || cmd->subtype == AT_DetachPartition) &&
				cmd->def != NULL && IsA(cmd->def, PartitionCmd))
			{
				RangeVar   *name = ((PartitionCmd *) cmd->def)->name;

				note_partition_cmd(name);
				/* ATTACH checks the partition bound against the heap, so the rows go there first. */
				if (cmd->subtype == AT_AttachPartition)
				{
					Oid			relid = RangeVarGetRelid(name, AccessExclusiveLock, true);

					if (OidIsValid(relid) && duckpg_is_compat_relation(relid))
					{
						duckpg_fresh_snapshot();
						rows_to_heap(relid, true);
					}
				}
			}
			/* A table that gets an inheritance child keeps its rows in Postgres. */
			if (cmd->subtype == AT_AddInherit && cmd->def != NULL && IsA(cmd->def, RangeVar))
				note_partition_cmd((RangeVar *) cmd->def);
		}
		prepare_using((AlterTableStmt *) parsetree);
	}
	if (IsA(parsetree, CreateStmt) && ((CreateStmt *) parsetree)->partbound == NULL &&
		IsTransactionState() && database_managed())
	{
		ListCell   *lc;

		foreach(lc, ((CreateStmt *) parsetree)->inhRelations)
			if (IsA(lfirst(lc), RangeVar))
				note_partition_cmd((RangeVar *) lfirst(lc));
	}
}

void
duckpg_schema_utility_failed(void)
{
	List	   *keep = NIL;
	ListCell   *lc;
	MemoryContext old;

	/* The DuckDB tables of a failed ALTER's USING values go with the (sub)transaction. */
	old = MemoryContextSwitchTo(TopTransactionContext);
	foreach(lc, using_cols)
		if (((UsingCol *) lfirst(lc))->depth < utility_depth)
			keep = lappend(keep, lfirst(lc));
	using_cols = keep;
	MemoryContextSwitchTo(old);
	if (utility_depth > 0)
		utility_depth--;
	partition_cmds = NIL;
}

void
duckpg_schema_after_utility(bool subcommand)
{
	if (utility_depth > 0)
		utility_depth--;
	if (partition_cmds != NIL && IsTransactionState())
	{
		List	   *cmds = partition_cmds;
		ListCell   *lc;

		partition_cmds = NIL;
		foreach(lc, cmds)
		{
			Oid			relid = RangeVarGetRelid((RangeVar *) lfirst(lc), NoLock, true);

			if (OidIsValid(relid))
			{
				MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

				pending = list_append_unique_oid(pending, relid);
				MemoryContextSwitchTo(old);
			}
		}
	}
	/*
	 * An ALTER with USING values gives DuckDB the new shape at once, even inside a function:
	 * the values are kept by rowid, which a later statement could change.
	 */
	if (using_cols != NIL && IsTransactionState())
	{
		List	   *now = NIL;
		ListCell   *lc;

		foreach(lc, using_cols)
			if (((UsingCol *) lfirst(lc))->depth > utility_depth)
				now = list_append_unique_oid(now, ((UsingCol *) lfirst(lc))->relid);
		if (now != NIL)
		{
			CommandCounterIncrement();
			foreach(lc, now)
			{
				reconcile_relid(lfirst_oid(lc), false);
				/* A table that is no compat table any more did not read them. */
				if (has_using(lfirst_oid(lc)))
					drop_using(lfirst_oid(lc));
			}
		}
	}
	/*
	 * A statement that is done gives DuckDB its shape at once, also inside a function or a DO
	 * block, where the next statement may write rows of the new shape. A subcommand waits for
	 * the statement it is part of, which may still be changing the catalog.
	 */
	if ((utility_depth == 0 || !subcommand) && IsTransactionState() && (pending != NIL || resync_needed) &&
		database_managed())
		reconcile_pending();
}

void
duckpg_schema_init(void)
{
	prev_object_access_hook = object_access_hook;
	object_access_hook = duckpg_object_access;
	/* From the start, so that every savepoint is seen (its redo log mark). */
	RegisterXactCallback(duckpg_xact_callback, NULL);
	RegisterSubXactCallback(duckpg_subxact_callback, NULL);
	callbacks_registered = true;
}
