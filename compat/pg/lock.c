/*
 * Row locks of compat tables.
 *
 * The rows of a compat table are in DuckDB, so Postgres's own row locks (the xmax of a heap
 * tuple) have nothing to lock. A row lock here is a lock of Postgres's lock manager on a
 * LOCKTAG_TUPLE tag made from the table and the row's identity (a hash of its primary key,
 * or of its DuckDB rowid when the table has none), held until the transaction ends. The four
 * row lock strengths map to lock modes the way heapam maps them for its own tuple locks, so
 * they conflict the way Postgres's row locks do. Waiting, NOWAIT, SKIP LOCKED, lock_timeout,
 * deadlock detection and pg_locks come from the lock manager as they are.
 *
 * Who takes them:
 *   - SELECT ... FOR UPDATE / NO KEY UPDATE / SHARE / KEY SHARE: the planner hook replaces
 *     the LockRows node of a query that locks rows of compat tables with "DuckLockRows",
 *     which locks the row that each DuckScan below it read;
 *   - UPDATE, DELETE and INSERT ... ON CONFLICT DO UPDATE (modify.c) lock each row they
 *     change, FOR UPDATE when a key column changes (DELETE too), FOR NO KEY UPDATE otherwise.
 * Rows this transaction inserted are seen by no one else and need no lock.
 *
 * Once it holds the lock, a transaction checks that the row it read is still the last
 * committed version, reading it again on a second connection to the worker outside any
 * transaction. When another transaction changed or deleted it since the snapshot, the
 * statement fails with "could not serialize access due to concurrent update" (or delete),
 * as Postgres does under REPEATABLE READ. (Under READ COMMITTED Postgres would go on with
 * the new version of the row; here the statement fails the same way.)
 *
 * A transaction that locks many rows of one table in one strength takes a lock on the whole
 * table for that strength instead, so the shared lock table does not fill up: every row
 * lock also takes a RowExclusiveLock on a tag of the table and the strength, and the whole
 * table lock is a ShareLock on the tags of the strengths it conflicts with. It is taken only
 * when no one holds a conflicting row lock of the table, without waiting.
 *
 * Under READ COMMITTED each statement must see what committed before it started: an
 * ExecutorStart hook tells schema.c, which starts the DuckDB transaction again when it has
 * only read.
 */
#include "compat.h"

#include "access/xact.h"
#include "common/hashfn.h"
#include "commands/dbcommands.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/lockoptions.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "parser/parsetree.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "utils/datum.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/relcache.h"

#define LOCAL_ROWID_START DUCKPG_LOCAL_ROWID_START

#define DUCKPG_CONNECT_WAIT_MS 30000

static int	lock_escalation = 256;

static ExecutorStart_hook_type prev_executor_start = NULL;

/* The lock mode of each row lock strength (LockTupleMode), as heapam has it. */
static const LOCKMODE row_lockmode[4] = {AccessShareLock, RowShareLock, ExclusiveLock, AccessExclusiveLock};

/* The strengths each strength conflicts with, as bits (1 << LockTupleMode). */
static const int conflicts[4] = {
	1 << LockTupleExclusive,
	(1 << LockTupleNoKeyExclusive) | (1 << LockTupleExclusive),
	(1 << LockTupleShare) | (1 << LockTupleNoKeyExclusive) | (1 << LockTupleExclusive),
	0xF,
};

/* ---------------------------------------------------------------- per transaction */

typedef struct RelLocks
{
	Oid			relid;
	int			count[4];		/* row locks taken in each strength */
	int			next_try[4];	/* row count at which to try a whole table lock again */
	int			whole;			/* strengths held on the whole table, as bits */
} RelLocks;

typedef struct OwnRow
{
	uint64		key;
	Oid			relid;
	uint32		pad;
	SubTransactionId subid;		/* the first subtransaction that wrote it */
} OwnRow;

#define OWN_ROW_KEYSIZE offsetof(OwnRow, subid)

static HTAB *rel_locks = NULL;
static HTAB *own_rows = NULL;
static bool callbacks_registered = false;

static void
lock_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_PREPARE:
			/* Their memory went with TopTransactionContext. */
			rel_locks = NULL;
			own_rows = NULL;
			break;
		default:
			break;
	}
}

/*
 * Locks taken in a subtransaction that rolls back are released: forget the table locks. Its
 * writes are undone (schema.c): forget them too. Subtransactions that began later than it
 * have larger ids and are all inside it.
 */
static void
lock_subxact_callback(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void *arg)
{
	HASH_SEQ_STATUS seq;
	RelLocks   *r;
	OwnRow	   *o;

	if (event != SUBXACT_EVENT_ABORT_SUB || rel_locks == NULL)
		return;
	hash_seq_init(&seq, rel_locks);
	while ((r = hash_seq_search(&seq)) != NULL)
		r->whole = 0;
	hash_seq_init(&seq, own_rows);
	while ((o = hash_seq_search(&seq)) != NULL)
		if (o->subid >= mySubid)
			(void) hash_search(own_rows, o, HASH_REMOVE, NULL);
}

static void
ensure_tables(void)
{
	HASHCTL		ctl;

	if (!callbacks_registered)
	{
		RegisterXactCallback(lock_xact_callback, NULL);
		RegisterSubXactCallback(lock_subxact_callback, NULL);
		callbacks_registered = true;
	}
	if (rel_locks != NULL)
		return;
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(Oid);
	ctl.entrysize = sizeof(RelLocks);
	ctl.hcxt = TopTransactionContext;
	rel_locks = hash_create("duckpg row locks", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = OWN_ROW_KEYSIZE;
	ctl.entrysize = sizeof(OwnRow);
	ctl.hcxt = TopTransactionContext;
	own_rows = hash_create("duckpg rows written", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

void
duckpg_note_row_written(Oid relid, uint64 key)
{
	OwnRow		k;
	OwnRow	   *o;
	bool		found;

	ensure_tables();
	memset(&k, 0, sizeof(k));
	k.key = key;
	k.relid = relid;
	o = hash_search(own_rows, &k, HASH_ENTER, &found);
	if (!found)
		o->subid = GetCurrentSubTransactionId();
}

bool
duckpg_row_written(Oid relid, uint64 key)
{
	OwnRow		k;

	if (own_rows == NULL)
		return false;
	memset(&k, 0, sizeof(k));
	k.key = key;
	k.relid = relid;
	return hash_search(own_rows, &k, HASH_FIND, NULL) != NULL;
}

/* ---------------------------------------------------------------- row identity */

/* The finalizer of MurmurHash3 (64 bits): spreads every input bit over the result. */
static uint64
mix64(uint64 h)
{
	h ^= h >> 33;
	h *= UINT64CONST(0xff51afd7ed558ccd);
	h ^= h >> 33;
	h *= UINT64CONST(0xc4ceb9fe1a85ec53);
	h ^= h >> 33;
	return h;
}

uint64
duckpg_row_key(Relation rel, Datum *values, bool *isnull, int64 rowid)
{
	Bitmapset  *pk = RelationGetIndexAttrBitmap(rel, INDEX_ATTR_BITMAP_PRIMARY_KEY);
	TupleDesc	desc = RelationGetDescr(rel);
	uint64		h = UINT64CONST(0x9e3779b97f4a7c15);
	int			k = -1;

	if (pk == NULL)
		return mix64(hash_combine64(h, (uint64) rowid));
	while ((k = bms_next_member(pk, k)) >= 0)
	{
		AttrNumber	attno = k + FirstLowInvalidHeapAttributeNumber;
		Form_pg_attribute att;

		if (attno <= 0)
			continue;
		att = TupleDescAttr(desc, attno - 1);
		h = hash_combine64(h, isnull[attno - 1] ? 0 :
						   (uint64) datum_image_hash(values[attno - 1], att->attbyval, att->attlen));
	}
	return mix64(h);
}

/* The tag of one row: the hash fills the block number and the offset (never 0). */
static void
row_tag(LOCKTAG *tag, Oid relid, uint64 key)
{
	SET_LOCKTAG_TUPLE(*tag, MyDatabaseId, relid, (BlockNumber) (key >> 16), (OffsetNumber) (key % 65535 + 1));
}

/* The tag of the whole table for one strength (offset 0 is no row's). */
static void
table_tag(LOCKTAG *tag, Oid relid, int mode)
{
	SET_LOCKTAG_TUPLE(*tag, MyDatabaseId, relid, (BlockNumber) mode, InvalidOffsetNumber);
}

/* ---------------------------------------------------------------- taking locks */

static bool
acquire(LOCKTAG *tag, LOCKMODE mode, Relation rel, bool nowait, bool skip)
{
	if (nowait || skip)
	{
		if (LockAcquire(tag, mode, false, true) != LOCKACQUIRE_NOT_AVAIL)
			return true;
		if (skip)
			return false;
		ereport(ERROR,
				(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
				 errmsg("could not obtain lock on row in relation \"%s\"", RelationGetRelationName(rel))));
	}
	(void) LockAcquire(tag, mode, false, false);
	return true;
}

static RelLocks *
rel_state(Oid relid)
{
	RelLocks   *r;
	bool		found;

	ensure_tables();
	r = hash_search(rel_locks, &relid, HASH_ENTER, &found);
	if (!found)
	{
		memset(r->count, 0, sizeof(r->count));
		memset(r->next_try, 0, sizeof(r->next_try));
		r->whole = 0;
	}
	return r;
}

/* Tries to lock the whole table in `mode` without waiting. */
static void
try_whole_table(Oid relid, RelLocks *r, int mode)
{
	LOCKTAG		tag;
	int			done = 0;
	int			m;

	for (m = 0; m < 4; m++)
	{
		if (!(conflicts[mode] & (1 << m)))
			continue;
		table_tag(&tag, relid, m);
		if (LockAcquire(&tag, ShareLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
		{
			for (m = 0; m < 4; m++)
				if (done & (1 << m))
				{
					table_tag(&tag, relid, m);
					LockRelease(&tag, ShareLock, false);
				}
			r->next_try[mode] = r->count[mode] * 2;
			return;
		}
		done |= 1 << m;
	}
	r->whole |= 1 << mode;
}

bool
duckpg_lock_row(Relation rel, int mode, uint64 key, bool nowait, bool skip)
{
	Oid			relid = RelationGetRelid(rel);
	RelLocks   *r = rel_state(relid);
	LOCKTAG		tag;
	int			m;

	/* A whole table lock that conflicts with all that this one conflicts with covers it. */
	for (m = 0; m < 4; m++)
		if ((r->whole & (1 << m)) && (conflicts[mode] & ~conflicts[m]) == 0)
			return true;

	table_tag(&tag, relid, mode);
	if (!acquire(&tag, RowExclusiveLock, rel, nowait, skip))
		return false;
	row_tag(&tag, relid, key);
	if (!acquire(&tag, row_lockmode[mode], rel, nowait, skip))
		return false;
	r->count[mode]++;
	if (lock_escalation > 0 && r->count[mode] >= lock_escalation && r->count[mode] >= r->next_try[mode])
		try_whole_table(relid, r, mode);
	return true;
}

/* ---------------------------------------------------------------- is the row current */

static DuckpgConn fresh = {-1, InvalidOid};

/* A connection outside any transaction: each statement sees the last commits. */
DuckpgConn *
duckpg_fresh_conn(void)
{
	if (fresh.fd >= 0 && fresh.dboid == MyDatabaseId)
		return &fresh;
	duckpg_conn_close(&fresh);
	if (!duckpg_conn_open(&fresh, MyDatabaseId, DUCKPG_CONNECT_WAIT_MS))
		ereport(ERROR,
				(errmsg("duckpg: the DuckDB worker of database \"%s\" is not running",
						get_database_name(MyDatabaseId))));
	return &fresh;
}

static void
serialization_failure(Relation rel, bool deleted)
{
	ereport(ERROR,
			(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
			 errmsg("could not serialize access due to concurrent %s", deleted ? "delete" : "update"),
			 errdetail("A row of compat table \"%s\" changed after this transaction read it.",
					   RelationGetRelationName(rel))));
}

void
duckpg_check_row_current(Relation rel, DuckpgReader *reader, char **row, Datum *values, bool *isnull,
						 int64 rowid, uint64 key, bool locking, bool key_share)
{
	Oid			relid = RelationGetRelid(rel);
	Bitmapset  *pk;
	Bitmapset  *keys;
	TupleDesc	desc = RelationGetDescr(rel);
	StringInfoData sql;
	DuckpgResult *res;
	char	  **cur;
	int			k = -1;
	int			i;

	if (rowid >= LOCAL_ROWID_START || duckpg_row_written(relid, key) || duckpg_table_reshaped(relid))
		return;
	pk = RelationGetIndexAttrBitmap(rel, INDEX_ATTR_BITMAP_PRIMARY_KEY);
	initStringInfo(&sql);
	appendStringInfo(&sql, "SELECT %s FROM \"r%u\" WHERE ", reader->select_list, relid);
	if (pk == NULL)
		appendStringInfo(&sql, "rowid = " INT64_FORMAT, rowid);
	else
	{
		bool		first = true;

		while ((k = bms_next_member(pk, k)) >= 0)
		{
			AttrNumber	attno = k + FirstLowInvalidHeapAttributeNumber;

			if (attno <= 0)
				continue;
			appendStringInfo(&sql, "%s%s", first ? "" : " AND ",
							 isnull[attno - 1] ? psprintf("\"a%d\" IS NULL", attno) :
							 duckpg_eq_sql(TupleDescAttr(desc, attno - 1), psprintf("\"a%d\"", attno), values[attno - 1]));
			first = false;
		}
	}
	res = duckpg_conn_exec(duckpg_fresh_conn(), sql.data);
	/* SELECT ... FOR UPDATE says "update" for a deleted row too, as Postgres does. */
	if (res->rows == NIL)
		serialization_failure(rel, !locking);
	cur = linitial(res->rows);
	keys = key_share ? RelationGetIndexAttrBitmap(rel, INDEX_ATTR_BITMAP_KEY) : NULL;
	for (i = 0; i < reader->ncols; i++)
	{
		/* KEY SHARE conflicts only with a change of a key column (or a delete, above). */
		if (key_share && !bms_is_member(reader->attnos[i] - FirstLowInvalidHeapAttributeNumber, keys))
			continue;
		if ((row[i] == NULL) != (cur[i] == NULL) ||
			(row[i] != NULL && strcmp(row[i], cur[i]) != 0))
			serialization_failure(rel, false);
	}
}

void
duckpg_lock_changed_row(Relation rel, int mode, DuckpgReader *reader, char **row, Datum *values, bool *isnull,
						int64 rowid)
{
	uint64		key;

	if (rowid >= LOCAL_ROWID_START)
		return;
	key = duckpg_row_key(rel, values, isnull, rowid);
	(void) duckpg_lock_row(rel, mode, key, false, false);
	duckpg_check_row_current(rel, reader, row, values, isnull, rowid, key, false, false);
	duckpg_note_row_written(RelationGetRelid(rel), key);
}

/* ---------------------------------------------------------------- DuckLockRows */

typedef struct LockMark
{
	PlanRowMark *rc;
	Relation	rel;
	PlanState  *scan;
	AttrNumber	ctid_attno;
	int			mode;
} LockMark;

typedef struct DuckLockRowsState
{
	CustomScanState css;
	PlanState  *child;
	List	   *marks;
} DuckLockRowsState;

static Node *dlr_create_state(CustomScan *cscan);
static void dlr_begin(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *dlr_exec(CustomScanState *node);
static void dlr_end(CustomScanState *node);
static void dlr_rescan(CustomScanState *node);

static const CustomScanMethods dlr_plan_methods = {
	.CustomName = "DuckLockRows",
	.CreateCustomScanState = dlr_create_state,
};

static const CustomExecMethods dlr_exec_methods = {
	.CustomName = "DuckLockRows",
	.BeginCustomScan = dlr_begin,
	.ExecCustomScan = dlr_exec,
	.EndCustomScan = dlr_end,
	.ReScanCustomScan = dlr_rescan,
};

static int
strength_mode(LockClauseStrength s)
{
	switch (s)
	{
		case LCS_FORKEYSHARE:
			return LockTupleKeyShare;
		case LCS_FORSHARE:
			return LockTupleShare;
		case LCS_FORNOKEYUPDATE:
			return LockTupleNoKeyExclusive;
		case LCS_FORUPDATE:
		default:
			return LockTupleExclusive;
	}
}

static Node *
dlr_create_state(CustomScan *cscan)
{
	DuckLockRowsState *s = (DuckLockRowsState *) newNode(sizeof(DuckLockRowsState), T_CustomScanState);

	s->css.methods = &dlr_exec_methods;
	return (Node *) s;
}

static void
dlr_begin(CustomScanState *node, EState *estate, int eflags)
{
	DuckLockRowsState *s = (DuckLockRowsState *) node;
	CustomScan *cs = (CustomScan *) node->ss.ps.plan;
	Plan	   *subplan = cs->scan.plan.lefttree;
	ListCell   *lc;

	s->child = ExecInitNode(subplan, estate, eflags);
	node->ss.ps.lefttree = s->child;
	foreach(lc, cs->custom_private)
	{
		PlanRowMark *rc = lfirst(lc);
		LockMark   *m = palloc0(sizeof(LockMark));
		char		name[32];

		m->rc = rc;
		m->rel = ExecGetRangeTableRelation(estate, rc->rti);
		m->mode = strength_mode(rc->strength);
		snprintf(name, sizeof(name), "ctid%u", rc->rowmarkId);
		m->ctid_attno = ExecFindJunkAttributeInTlist(subplan->targetlist, name);
		if (!AttributeNumberIsValid(m->ctid_attno))
			elog(ERROR, "duckpg: could not find junk %s column", name);
		m->scan = duckpg_find_locked_scan(s->child, rc->rti);
		if (m->scan == NULL)
			elog(ERROR, "duckpg: the rows of \"%s\" to lock were not read from DuckDB",
				 RelationGetRelationName(m->rel));
		s->marks = lappend(s->marks, m);
	}
}

static TupleTableSlot *
dlr_exec(CustomScanState *node)
{
	DuckLockRowsState *s = (DuckLockRowsState *) node;
	ExprContext *econtext = node->ss.ps.ps_ExprContext;

	for (;;)
	{
		TupleTableSlot *slot;
		MemoryContext old;
		ListCell   *lc;
		bool		locked = true;

		CHECK_FOR_INTERRUPTS();
		slot = ExecProcNode(s->child);
		if (TupIsNull(slot))
			return NULL;
		ResetExprContext(econtext);
		old = MemoryContextSwitchTo(econtext->ecxt_per_tuple_memory);
		foreach(lc, s->marks)
		{
			LockMark   *m = lfirst(lc);
			int			natts = RelationGetDescr(m->rel)->natts;
			Datum	   *values = palloc(sizeof(Datum) * Max(natts, 1));
			bool	   *isnull = palloc(sizeof(bool) * Max(natts, 1));
			bool		null;
			Datum		d = ExecGetJunkAttribute(slot, m->ctid_attno, &null);
			char	  **row;
			int64		rowid;
			uint64		key;

			/* The null side of an outer join locks nothing. */
			if (null)
				continue;
			row = duckpg_target_row(m->scan, DatumGetItemPointer(d), values, isnull, natts, &rowid);
			if (rowid >= LOCAL_ROWID_START)
				continue;
			key = duckpg_row_key(m->rel, values, isnull, rowid);
			if (!duckpg_lock_row(m->rel, m->mode, key, m->rc->waitPolicy == LockWaitError,
								 m->rc->waitPolicy == LockWaitSkip))
			{
				locked = false;
				break;
			}
			duckpg_check_row_current(m->rel, duckpg_target_reader(m->scan), row, values, isnull, rowid, key, true,
									 m->mode == LockTupleKeyShare);
		}
		MemoryContextSwitchTo(old);
		if (locked)
			return slot;
	}
}

static void
dlr_end(CustomScanState *node)
{
	ExecEndNode(((DuckLockRowsState *) node)->child);
}

static void
dlr_rescan(CustomScanState *node)
{
	DuckLockRowsState *s = (DuckLockRowsState *) node;

	if (s->child->chgParam == NULL)
		ExecReScan(s->child);
}

/* ---------------------------------------------------------------- planning */

static bool
compat_locking_mark(PlanRowMark *rc, List *rtable)
{
	RangeTblEntry *rte = rt_fetch(rc->rti, rtable);

	return RowMarkRequiresRowShareLock(rc->markType) && rte->rtekind == RTE_RELATION &&
		duckpg_is_compat_relation(rte->relid);
}

static Plan *lock_rewrite(Plan *plan, List *rtable);

static List *
rewrite_list(List *plans, List *rtable)
{
	ListCell   *lc;

	foreach(lc, plans)
		lfirst(lc) = lock_rewrite(lfirst(lc), rtable);
	return plans;
}

static Plan *
lock_rewrite(Plan *plan, List *rtable)
{
	LockRows   *lr;
	CustomScan *cs;
	List	   *mine = NIL;
	List	   *rest = NIL;
	List	   *scan_tlist = NIL;
	List	   *tlist = NIL;
	bool		rest_locks = false;
	ListCell   *lc;
	int			i = 0;

	if (plan == NULL)
		return NULL;
	plan->lefttree = lock_rewrite(plan->lefttree, rtable);
	plan->righttree = lock_rewrite(plan->righttree, rtable);
	switch (nodeTag(plan))
	{
		case T_Append:
			rewrite_list(((Append *) plan)->appendplans, rtable);
			break;
		case T_MergeAppend:
			rewrite_list(((MergeAppend *) plan)->mergeplans, rtable);
			break;
		case T_SubqueryScan:
			((SubqueryScan *) plan)->subplan = lock_rewrite(((SubqueryScan *) plan)->subplan, rtable);
			break;
		case T_CustomScan:
			rewrite_list(((CustomScan *) plan)->custom_plans, rtable);
			break;
		case T_BitmapAnd:
			rewrite_list(((BitmapAnd *) plan)->bitmapplans, rtable);
			break;
		case T_BitmapOr:
			rewrite_list(((BitmapOr *) plan)->bitmapplans, rtable);
			break;
		default:
			break;
	}
	if (!IsA(plan, LockRows))
		return plan;

	lr = (LockRows *) plan;
	foreach(lc, lr->rowMarks)
	{
		PlanRowMark *rc = lfirst(lc);

		if (compat_locking_mark(rc, rtable))
			mine = lappend(mine, rc);
		else
		{
			rest = lappend(rest, rc);
			if (RowMarkRequiresRowShareLock(rc->markType))
				rest_locks = true;
		}
	}
	if (mine == NIL)
		return plan;

	/* The node passes the rows of the plan below it through as they are. */
	foreach(lc, lr->plan.lefttree->targetlist)
	{
		TargetEntry *te = lfirst(lc);
		TargetEntry *out;
		Oid			type = exprType((Node *) te->expr);
		int32		typmod = exprTypmod((Node *) te->expr);
		Oid			coll = exprCollation((Node *) te->expr);

		i++;
		scan_tlist = lappend(scan_tlist,
							 makeTargetEntry((Expr *) makeNullConst(type, typmod, coll), i, te->resname, te->resjunk));
		out = makeTargetEntry((Expr *) makeVar(INDEX_VAR, i, type, typmod, coll, 0), i, te->resname, te->resjunk);
		out->ressortgroupref = te->ressortgroupref;
		out->resorigtbl = te->resorigtbl;
		out->resorigcol = te->resorigcol;
		tlist = lappend(tlist, out);
	}
	cs = makeNode(CustomScan);
	cs->scan.scanrelid = 0;
	cs->scan.plan.targetlist = tlist;
	cs->scan.plan.lefttree = lr->plan.lefttree;
	cs->scan.plan.startup_cost = lr->plan.startup_cost;
	cs->scan.plan.total_cost = lr->plan.total_cost;
	cs->scan.plan.plan_rows = lr->plan.plan_rows;
	cs->scan.plan.plan_width = lr->plan.plan_width;
	cs->custom_scan_tlist = scan_tlist;
	cs->custom_private = mine;
	cs->methods = &dlr_plan_methods;
	if (rest_locks)
	{
		/* Tables of Postgres's own in the same query keep their LockRows above. */
		lr->rowMarks = rest;
		lr->plan.lefttree = (Plan *) cs;
		return plan;
	}
	cs->scan.plan.initPlan = lr->plan.initPlan;
	cs->scan.plan.extParam = lr->plan.extParam;
	cs->scan.plan.allParam = lr->plan.allParam;
	return (Plan *) cs;
}

void
duckpg_lock_plan(PlannedStmt *stmt)
{
	ListCell   *lc;
	bool		any = false;

	foreach(lc, stmt->rowMarks)
		if (compat_locking_mark(lfirst(lc), stmt->rtable))
			any = true;
	if (!any)
		return;
	stmt->planTree = lock_rewrite(stmt->planTree, stmt->rtable);
	foreach(lc, stmt->subplans)
		lfirst(lc) = lock_rewrite(lfirst(lc), stmt->rtable);
}

/* ---------------------------------------------------------------- setup */

static void
duckpg_executor_start(QueryDesc *queryDesc, int eflags)
{
	duckpg_statement_start();
	if (prev_executor_start)
		prev_executor_start(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
}

void
duckpg_lock_init(void)
{
	DefineCustomIntVariable("duckpg.row_locks_per_table",
							"Row locks a transaction takes on one compat table before it locks the whole table",
							"0 never locks whole tables.",
							&lock_escalation, 256, 0, INT_MAX, PGC_USERSET, 0, NULL, NULL, NULL);
	RegisterCustomScanMethods(&dlr_plan_methods);
	RegisterXactCallback(lock_xact_callback, NULL);
	RegisterSubXactCallback(lock_subxact_callback, NULL);
	callbacks_registered = true;
	prev_executor_start = ExecutorStart_hook;
	ExecutorStart_hook = duckpg_executor_start;
}
