/*
 * Unique, exclusion and foreign key constraints of compat tables.
 *
 * The rows of a compat table are in DuckDB, which has no index of them, so Postgres's own
 * checks (the unique check of a btree insert, the exclusion check, the triggers that check
 * foreign keys) have nothing to work on. This file does what they do:
 *
 *   - Unique and exclusion constraints, as each row is written (modify.c, COPY): the new
 *     key is looked for among the rows of the table, in the DuckDB transaction of this
 *     Postgres transaction (its own rows) and on a connection outside any transaction (the
 *     rows other transactions committed since, which Postgres's dirty snapshot finds too).
 *     Before looking, the writer takes a lock on the key's value (a row lock of lock.c on
 *     the index, keyed by the hash of the value), so that two transactions writing the same
 *     key wait for each other as they do in Postgres. A DELETE or an UPDATE that changes a
 *     key takes the lock on the old value too. Deferrable unique constraints are checked
 *     at the end of the statement, or at commit when deferred, by counting the rows with
 *     the key.
 *   - Foreign keys: the referencing side and the referenced side queue "events" as Postgres's
 *     triggers do, fired when the statement ends (an ExecutorFinish hook), or at commit and
 *     at SET CONSTRAINTS for deferred constraints. Each event runs the queries Postgres's
 *     ri_triggers.c runs (SELECT ... FOR KEY SHARE, the actions' DELETE and UPDATE) through
 *     SPI, as the owner of the table, so the reads and writes go to DuckDB with their own
 *     row locks and checks. Rows of the referencing table that other transactions committed
 *     since the snapshot are looked for outside the transaction too, as Postgres does with
 *     its latest snapshot.
 *   - Constraints added to a table that has rows (ALTER TABLE, CREATE UNIQUE INDEX): Postgres
 *     checks the rows of its own (empty) table, so after the command the rows in DuckDB are
 *     checked with queries.
 *
 * Errors, their SQLSTATEs, messages, details and the constraint they name are those of
 * Postgres.
 */
#include "compat.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/index.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_am.h"
#include "catalog/pg_constraint.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_trigger.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/trigger.h"
#include "common/hashfn.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "parser/parse_relation.h"
#include "storage/lmgr.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/ruleutils.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/typcache.h"

#define LOCAL_ROWID_START DUCKPG_LOCAL_ROWID_START

/* ---------------------------------------------------------------- foreign key info */

enum
{
	PLAN_CHECK,					/* the referenced row of a new referencing row */
	PLAN_PKMATCH,				/* another referenced row with the old key */
	PLAN_RESTRICT,				/* referencing rows of an old key */
	PLAN_LIVE,					/* referencing rows with a key (deferred checks) */
	PLAN_CASCADE_DEL,
	PLAN_CASCADE_UPD,
	PLAN_SETNULL_DEL,
	PLAN_SETNULL_UPD,
	PLAN_SETDEFAULT_DEL,
	PLAN_SETDEFAULT_UPD,
	NUM_PLANS
};

typedef struct RiInfo
{
	Oid			conoid;			/* hash key */
	bool		valid;
	NameData	conname;
	Oid			fk_relid;
	Oid			pk_relid;
	char		confupdtype;
	char		confdeltype;
	char		confmatchtype;
	int			nkeys;
	AttrNumber	fk_attnums[INDEX_MAX_KEYS];
	AttrNumber	pk_attnums[INDEX_MAX_KEYS];
	Oid			pf_eq_oprs[INDEX_MAX_KEYS];
	Oid			pp_eq_oprs[INDEX_MAX_KEYS];
	Oid			ff_eq_oprs[INDEX_MAX_KEYS];
	int			ndelsetcols;
	AttrNumber	delsetcols[INDEX_MAX_KEYS];
	SPIPlanPtr	plans[NUM_PLANS];
} RiInfo;

static HTAB *ri_cache = NULL;

static void
ri_inval(Datum arg, int cacheid, uint32 hashvalue)
{
	HASH_SEQ_STATUS st;
	RiInfo	   *ri;

	if (ri_cache == NULL)
		return;
	hash_seq_init(&st, ri_cache);
	while ((ri = hash_seq_search(&st)) != NULL)
		ri->valid = false;
}

static RiInfo *
ri_info(Oid conoid)
{
	RiInfo	   *ri;
	bool		found;
	HeapTuple	tup;
	Form_pg_constraint con;
	int			i;

	if (ri_cache == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(RiInfo);
		ri_cache = hash_create("duckpg foreign keys", 64, &ctl, HASH_ELEM | HASH_BLOBS);
		CacheRegisterSyscacheCallback(CONSTROID, ri_inval, (Datum) 0);
	}
	ri = hash_search(ri_cache, &conoid, HASH_ENTER, &found);
	if (found && ri->valid)
		return ri;
	if (!found)
		memset(ri->plans, 0, sizeof(ri->plans));
	for (i = 0; i < NUM_PLANS; i++)
	{
		if (ri->plans[i])
			SPI_freeplan(ri->plans[i]);
		ri->plans[i] = NULL;
	}
	tup = SearchSysCache1(CONSTROID, ObjectIdGetDatum(conoid));
	if (!HeapTupleIsValid(tup))
		elog(ERROR, "duckpg: cache lookup failed for constraint %u", conoid);
	con = (Form_pg_constraint) GETSTRUCT(tup);
	if (con->contype != CONSTRAINT_FOREIGN)
		elog(ERROR, "duckpg: constraint %u is not a foreign key", conoid);
	ri->conname = con->conname;
	ri->fk_relid = con->conrelid;
	ri->pk_relid = con->confrelid;
	ri->confupdtype = con->confupdtype;
	ri->confdeltype = con->confdeltype;
	ri->confmatchtype = con->confmatchtype;
	DeconstructFkConstraintRow(tup, &ri->nkeys, ri->fk_attnums, ri->pk_attnums, ri->pf_eq_oprs, ri->pp_eq_oprs,
							   ri->ff_eq_oprs, &ri->ndelsetcols, ri->delsetcols);
	ReleaseSysCache(tup);
	ri->valid = true;
	return ri;
}

/* ---------------------------------------------------------------- events */

typedef enum EvKind
{
	EV_UNIQUE,					/* recheck a deferrable unique key */
	EV_FK_CHECK,				/* a new or changed referencing row */
	EV_FK_DEL,					/* a deleted referenced row */
	EV_FK_UPD					/* a referenced row whose key changed */
} EvKind;

typedef struct Event
{
	EvKind		kind;
	Oid			conoid;			/* the constraint (deferral state, foreign key info) */
	Oid			relid;			/* EV_UNIQUE: the table */
	Oid			indexoid;		/* EV_UNIQUE: the index */
	bool		deferrable;
	bool		initdeferred;
	SubTransactionId subid;
	int			nvals;
	Datum	   *vals;			/* the key (EV_FK_UPD: the old key) */
	bool	   *nulls;
	Datum	   *newvals;		/* EV_FK_UPD: the new key */
	bool	   *newnulls;
	int16	   *typlen;
	bool	   *typbyval;
} Event;

/* The events of one statement, fired when it ends. */
typedef struct Frame
{
	void	   *estate;
	SubTransactionId subid;
	MemoryContext cxt;
	List	   *events;
	bool		spill;			/* a foreign key action's statement: its events wait for the outer one */
} Frame;

/* What SET CONSTRAINTS said: about one constraint, or (conoid invalid) about all. */
typedef struct SetState
{
	Oid			conoid;
	bool		deferred;
	SubTransactionId subid;
} SetState;

/* ---------------------------------------------------------------- statement checks */

/* A unique or exclusion index of the table being written. */
typedef struct IndexCheck
{
	Relation	index;
	IndexInfo  *ii;
	ExprState  *pred;
	bool		exclusion;
	bool		deferrable;
	bool		initdeferred;
	Oid			conoid;
	int			nkeys;
	FmgrInfo   *ops;			/* equality (unique) or the exclusion operator of each key */
	Oid		   *colls;
	bool	   *eqcol;			/* keys compared for equality (all of a unique index) */
	FmgrInfo   *hash;			/* extended hash of each key compared for equality, or NULL */
	Oid		   *keytype;		/* the type of each key as FormIndexDatum gives it */
	int16	   *keylen;
	bool	   *keybyval;
	DuckpgReader reader;		/* the columns the index reads, the primary key and the rowid */
	TupleTableSlot *scratch;
} IndexCheck;

/* A trigger Postgres made for a foreign key, as this file fires it. */
typedef struct TrigRef
{
	Oid			conoid;
	bool		deferrable;
	bool		initdeferred;
	bool		ins;
	bool		upd;
	bool		del;
} TrigRef;

struct DuckpgChecks
{
	Relation	rel;
	Oid			relid;
	EState	   *estate;
	SubTransactionId subid;
	int			nindex;
	IndexCheck *ix;
	List	   *child_trigs;	/* of TrigRef: foreign keys of this table */
	List	   *parent_trigs;	/* of TrigRef: foreign keys that reference this table */
	void		(*flush) (void *arg);
	void	   *flush_arg;
	HTAB	   *pending;		/* hashes of keys of rows not yet sent to DuckDB */
	bool		any_pending;
};

static List *frames = NIL;		/* of Frame, newest first */
static List *deferred = NIL;	/* of Event, in TopTransactionContext */

/*
 * Deferred events that SET CONSTRAINTS ... IMMEDIATE fired, with the subtransaction that fired
 * them: when it rolls back they are pending again, as in Postgres (AfterTriggerEndSubXact),
 * so a check that passed only thanks to rows the rollback took away runs again at commit.
 */
typedef struct FiredEvent
{
	Event	   *ev;
	SubTransactionId subid;
} FiredEvent;

static List *fired = NIL;		/* of FiredEvent, in TopTransactionContext */

/*
 * The events of the statements that foreign key actions ran (ON DELETE SET NULL...), in
 * TopTransactionContext. Postgres runs those statements without firing their triggers and
 * fires them after the rest of the outer statement's: a row that two actions change is checked
 * once both have.
 */
static List *spilled = NIL;
static Oid	spill_relid = InvalidOid;	/* the table of the action statement starting now */
static List *set_states = NIL;	/* of SetState, newest first */
static List *active = NIL;		/* of DuckpgChecks: the writes running now */
static bool callbacks_registered = false;

static ExecutorFinish_hook_type prev_executor_finish = NULL;
static object_access_hook_type prev_object_access_hook = NULL;

/* What ALTER TABLE and CREATE INDEX added, to check against the rows after the command. */
static List *new_relids = NIL;	/* relations created (unique indexes among them) */
static List *new_cons = NIL;	/* constraints created or validated */
static List *new_notnull = NIL; /* of (relid, attnum) pairs, as two ints */
static int	utility_depth = 0;

/*
 * Each utility statement that is not part of another's work (a statement of a function or
 * DO block, not a subcommand of ALTER TABLE) checks what it added when it ends, as Postgres
 * does: an error there can be caught by the function. Its frame keeps the lists of the
 * statement around it.
 */
typedef struct UtilityFrame
{
	int			depth;
	List	   *relids;
	List	   *cons;
	List	   *notnull;
} UtilityFrame;

static List *utility_frames = NIL;	/* of UtilityFrame, newest first */
static List *checking_relids = NIL;	/* relations the statement being checked created */

static void
reset_all(void)
{
	frames = NIL;
	deferred = NIL;
	fired = NIL;
	spilled = NIL;
	spill_relid = InvalidOid;
	set_states = NIL;
	active = NIL;
	new_relids = NIL;
	new_cons = NIL;
	new_notnull = NIL;
	utility_depth = 0;
	utility_frames = NIL;
	checking_relids = NIL;
}

static void fire_deferred(bool all);

static void
constraint_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PRE_PREPARE:
			if (deferred != NIL)
			{
				PushActiveSnapshot(GetTransactionSnapshot());
				fire_deferred(true);
				PopActiveSnapshot();
			}
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_PREPARE:
			/* Their memory went with TopTransactionContext. */
			reset_all();
			break;
		default:
			break;
	}
}

static List *
drop_newer(List *list, size_t subid_offset, SubTransactionId subid)
{
	List	   *out = NIL;
	ListCell   *lc;
	MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

	foreach(lc, list)
	{
		SubTransactionId s = *(SubTransactionId *) ((char *) lfirst(lc) + subid_offset);

		if (s < subid)
			out = lappend(out, lfirst(lc));
	}
	MemoryContextSwitchTo(old);
	return out;
}

static void
retag(List *list, size_t subid_offset, SubTransactionId from, SubTransactionId to)
{
	ListCell   *lc;

	foreach(lc, list)
	{
		SubTransactionId *s = (SubTransactionId *) ((char *) lfirst(lc) + subid_offset);

		if (*s == from)
			*s = to;
	}
}

static void
constraint_subxact_callback(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void *arg)
{
	if (event == SUBXACT_EVENT_ABORT_SUB)
	{
		frames = drop_newer(frames, offsetof(Frame, subid), mySubid);
		deferred = drop_newer(deferred, offsetof(Event, subid), mySubid);
		{
			List	   *keep = NIL;
			ListCell   *lc;
			MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

			foreach(lc, fired)
			{
				FiredEvent *f = lfirst(lc);

				if (f->subid < mySubid)
					keep = lappend(keep, f);
				else if (f->ev->subid < mySubid)
					deferred = lappend(deferred, f->ev);
			}
			fired = keep;
			MemoryContextSwitchTo(old);
		}
		spilled = drop_newer(spilled, offsetof(Event, subid), mySubid);
		spill_relid = InvalidOid;
		set_states = drop_newer(set_states, offsetof(SetState, subid), mySubid);
		active = drop_newer(active, offsetof(DuckpgChecks, subid), mySubid);
		/* What utility statements added: their frames were unwound as they failed. */
	}
	else if (event == SUBXACT_EVENT_COMMIT_SUB)
	{
		retag(frames, offsetof(Frame, subid), mySubid, parentSubid);
		retag(deferred, offsetof(Event, subid), mySubid, parentSubid);
		retag(fired, offsetof(FiredEvent, subid), mySubid, parentSubid);
		retag(spilled, offsetof(Event, subid), mySubid, parentSubid);
		retag(set_states, offsetof(SetState, subid), mySubid, parentSubid);
		retag(active, offsetof(DuckpgChecks, subid), mySubid, parentSubid);
	}
}

/* Whether the constraint is deferred now (SET CONSTRAINTS, else how it was declared). */
static bool
is_deferred(Oid conoid, bool initdeferred)
{
	ListCell   *lc;

	foreach(lc, set_states)
	{
		SetState   *st = lfirst(lc);

		if (!OidIsValid(st->conoid) || st->conoid == conoid)
			return st->deferred;
	}
	return initdeferred;
}

static Frame *
find_frame(void *estate, bool create)
{
	ListCell   *lc;
	Frame	   *f;
	MemoryContext old;

	foreach(lc, frames)
	{
		f = lfirst(lc);
		if (f->estate == estate)
			return f;
	}
	if (!create)
		return NULL;
	old = MemoryContextSwitchTo(TopTransactionContext);
	f = palloc0(sizeof(Frame));
	f->estate = estate;
	f->subid = GetCurrentSubTransactionId();
	f->cxt = AllocSetContextCreate(TopTransactionContext, "duckpg constraint events", ALLOCSET_DEFAULT_SIZES);
	frames = lcons(f, frames);
	MemoryContextSwitchTo(old);
	return f;
}

static Event *
new_event(MemoryContext cxt, EvKind kind, int nvals, bool two)
{
	Event	   *e = MemoryContextAllocZero(cxt, sizeof(Event));

	e->kind = kind;
	e->nvals = nvals;
	e->vals = MemoryContextAllocZero(cxt, sizeof(Datum) * Max(nvals, 1));
	e->nulls = MemoryContextAllocZero(cxt, sizeof(bool) * Max(nvals, 1));
	e->typlen = MemoryContextAllocZero(cxt, sizeof(int16) * Max(nvals, 1));
	e->typbyval = MemoryContextAllocZero(cxt, sizeof(bool) * Max(nvals, 1));
	if (two)
	{
		e->newvals = MemoryContextAllocZero(cxt, sizeof(Datum) * Max(nvals, 1));
		e->newnulls = MemoryContextAllocZero(cxt, sizeof(bool) * Max(nvals, 1));
	}
	e->subid = GetCurrentSubTransactionId();
	return e;
}

static Event *
copy_event(Event *e, MemoryContext cxt)
{
	Event	   *c = new_event(cxt, e->kind, e->nvals, e->newvals != NULL);
	MemoryContext old = MemoryContextSwitchTo(cxt);
	int			i;

	c->conoid = e->conoid;
	c->relid = e->relid;
	c->indexoid = e->indexoid;
	c->deferrable = e->deferrable;
	c->initdeferred = e->initdeferred;
	for (i = 0; i < e->nvals; i++)
	{
		c->typlen[i] = e->typlen[i];
		c->typbyval[i] = e->typbyval[i];
		c->nulls[i] = e->nulls[i];
		if (!e->nulls[i])
			c->vals[i] = datumCopy(e->vals[i], e->typbyval[i], e->typlen[i]);
		if (e->newvals)
		{
			c->newnulls[i] = e->newnulls[i];
			if (!e->newnulls[i])
				c->newvals[i] = datumCopy(e->newvals[i], e->typbyval[i], e->typlen[i]);
		}
	}
	MemoryContextSwitchTo(old);
	return c;
}

static void
set_value(Event *e, int i, Datum v, bool isnull, Oid type, bool second, MemoryContext cxt)
{
	int16		typlen;
	bool		typbyval;
	MemoryContext old;

	get_typlenbyval(type, &typlen, &typbyval);
	e->typlen[i] = typlen;
	e->typbyval[i] = typbyval;
	old = MemoryContextSwitchTo(cxt);
	if (second)
	{
		e->newnulls[i] = isnull;
		e->newvals[i] = isnull ? (Datum) 0 : datumCopy(v, typbyval, typlen);
	}
	else
	{
		e->nulls[i] = isnull;
		e->vals[i] = isnull ? (Datum) 0 : datumCopy(v, typbyval, typlen);
	}
	MemoryContextSwitchTo(old);
}

/* ---------------------------------------------------------------- unique and exclusion indexes */

static bool
is_btree_equality(Oid op, Oid type)
{
	Oid			opclass = GetDefaultOpClass(type, BTREE_AM_OID);

	return OidIsValid(opclass) &&
		get_op_opfamily_strategy(op, get_opclass_family(opclass)) == BTEqualStrategyNumber;
}

/* Fills `ic` for the index `indexoid` of `heap`; false when it is neither unique nor exclusion. */
static bool
index_check_init(IndexCheck *ic, Relation heap, Oid indexoid, EState *estate, LOCKMODE lockmode)
{
	TupleDesc	desc = RelationGetDescr(heap);
	Bitmapset  *attrs = NULL;
	List	   *attnos = NIL;
	int			k;

	memset(ic, 0, sizeof(*ic));
	ic->index = index_open(indexoid, lockmode);
	if (!ic->index->rd_index->indisunique && !ic->index->rd_index->indisexclusion)
	{
		index_close(ic->index, lockmode);
		return false;
	}
	ic->ii = BuildIndexInfo(ic->index);
	ic->exclusion = ic->ii->ii_ExclusionOps != NULL;
	ic->deferrable = !ic->index->rd_index->indimmediate;
	ic->conoid = get_index_constraint(indexoid);
	if (ic->deferrable && OidIsValid(ic->conoid))
	{
		HeapTuple	tup = SearchSysCache1(CONSTROID, ObjectIdGetDatum(ic->conoid));

		if (HeapTupleIsValid(tup))
		{
			ic->initdeferred = ((Form_pg_constraint) GETSTRUCT(tup))->condeferred;
			ReleaseSysCache(tup);
		}
	}
	if (ic->ii->ii_Predicate != NIL)
		ic->pred = ExecPrepareQual(ic->ii->ii_Predicate, estate);
	ic->nkeys = ic->ii->ii_NumIndexKeyAttrs;
	ic->ops = palloc0(sizeof(FmgrInfo) * ic->nkeys);
	ic->colls = palloc0(sizeof(Oid) * ic->nkeys);
	ic->eqcol = palloc0(sizeof(bool) * ic->nkeys);
	ic->hash = palloc0(sizeof(FmgrInfo) * ic->nkeys);
	ic->keytype = palloc0(sizeof(Oid) * ic->nkeys);
	ic->keylen = palloc0(sizeof(int16) * ic->nkeys);
	ic->keybyval = palloc0(sizeof(bool) * ic->nkeys);
	{
		ListCell   *e = list_head(ic->ii->ii_Expressions);

		/* The index may store another type (btree_gist's keys): what FormIndexDatum gives. */
		for (k = 0; k < ic->nkeys; k++)
		{
			if (ic->ii->ii_IndexAttrNumbers[k] > 0)
				ic->keytype[k] = TupleDescAttr(desc, ic->ii->ii_IndexAttrNumbers[k] - 1)->atttypid;
			else
			{
				ic->keytype[k] = exprType(lfirst(e));
				e = lnext(ic->ii->ii_Expressions, e);
			}
			get_typlenbyval(ic->keytype[k], &ic->keylen[k], &ic->keybyval[k]);
		}
	}
	for (k = 0; k < ic->nkeys; k++)
	{
		Oid			keytype = ic->keytype[k];
		TypeCacheEntry *tc;

		ic->colls[k] = ic->index->rd_indcollation[k];
		if (ic->exclusion)
		{
			fmgr_info(ic->ii->ii_ExclusionProcs[k], &ic->ops[k]);
			ic->eqcol[k] = is_btree_equality(ic->ii->ii_ExclusionOps[k], keytype);
		}
		else
		{
			Oid			opcintype = ic->index->rd_opcintype[k];
			Oid			op = get_opfamily_member(ic->index->rd_opfamily[k], opcintype, opcintype, BTEqualStrategyNumber);

			if (!OidIsValid(op))
				elog(ERROR, "duckpg: no equality operator for column %d of index \"%s\"", k + 1,
					 RelationGetRelationName(ic->index));
			fmgr_info(get_opcode(op), &ic->ops[k]);
			ic->eqcol[k] = true;
		}
		if (ic->eqcol[k])
		{
			tc = lookup_type_cache(keytype, TYPECACHE_HASH_EXTENDED_PROC_FINFO);
			if (OidIsValid(tc->hash_extended_proc))
				ic->hash[k] = tc->hash_extended_proc_finfo;
		}
		if (ic->ii->ii_IndexAttrNumbers[k] > 0)
			attrs = bms_add_member(attrs, ic->ii->ii_IndexAttrNumbers[k] - FirstLowInvalidHeapAttributeNumber);
	}
	pull_varattnos((Node *) ic->ii->ii_Expressions, 1, &attrs);
	pull_varattnos((Node *) ic->ii->ii_Predicate, 1, &attrs);
	attrs = bms_union(attrs, RelationGetIndexAttrBitmap(heap, INDEX_ATTR_BITMAP_PRIMARY_KEY));
	if (bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, attrs))
		attnos = NIL;			/* a whole-row reference reads every column */
	else
	{
		k = -1;
		while ((k = bms_next_member(attrs, k)) >= 0)
			if (k + FirstLowInvalidHeapAttributeNumber > 0)
				attnos = lappend_int(attnos, k + FirstLowInvalidHeapAttributeNumber);
	}
	duckpg_reader_init(&ic->reader, desc, attnos, true);
	ic->scratch = MakeSingleTupleTableSlot(desc, &TTSOpsVirtual);
	return true;
}

/* The key of `slot` in `ic`; false when the row is not in the index (its predicate). */
static bool
index_key(IndexCheck *ic, EState *estate, TupleTableSlot *slot, Datum *key, bool *keynull)
{
	ExprContext *econtext = GetPerTupleExprContext(estate);

	econtext->ecxt_scantuple = slot;
	if (ic->pred && !ExecQual(ic->pred, econtext))
		return false;
	FormIndexDatum(ic->ii, slot, estate, key, keynull);
	return true;
}

/* Whether the key needs no check: a null in it (unless NULLS NOT DISTINCT). */
static bool
key_skips(IndexCheck *ic, bool *keynull)
{
	int			k;

	for (k = 0; k < ic->nkeys; k++)
		if (keynull[k] && (ic->exclusion || !ic->ii->ii_NullsNotDistinct))
			return true;
	return false;
}

/* The identity of the value lock of a key: equal keys get the same one. */
static uint64
key_hash(IndexCheck *ic, Datum *key, bool *keynull)
{
	uint64		h = UINT64CONST(0x6a09e667f3bcc909);
	int			k;

	for (k = 0; k < ic->nkeys; k++)
	{
		if (!ic->eqcol[k] || ic->hash[k].fn_oid == InvalidOid)
			continue;
		h = hash_combine64(h, keynull[k] ? 0 :
						   DatumGetUInt64(FunctionCall2Coll(&ic->hash[k], ic->colls[k], key[k], Int64GetDatum(0))));
	}
	h ^= h >> 33;
	h *= UINT64CONST(0xff51afd7ed558ccd);
	h ^= h >> 33;
	return h;
}

/* Whether `other` (a row's key) conflicts with `key`. */
static bool
keys_conflict(IndexCheck *ic, Datum *key, bool *keynull, Datum *other, bool *othernull)
{
	int			k;

	for (k = 0; k < ic->nkeys; k++)
	{
		if (keynull[k] || othernull[k])
		{
			if (ic->exclusion || !(keynull[k] && othernull[k]))
				return false;
			continue;
		}
		/* Postgres calls the exclusion operator as op(existing, new). */
		if (!DatumGetBool(FunctionCall2Coll(&ic->ops[k], ic->colls[k],
											ic->exclusion ? other[k] : key[k], ic->exclusion ? key[k] : other[k])))
			return false;
	}
	return true;
}

/* Types whose DuckDB equality is Postgres's (a key of one is looked for in the SQL). */
static bool
push_type(Oid t)
{
	switch (t)
	{
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case TEXTOID:
		case VARCHAROID:
		case BOOLOID:
		case UUIDOID:
		case DATEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		case NUMERICOID:
			return true;
	}
	return false;
}

/* A row found with a conflicting key. */
typedef struct Match
{
	int64		rowid;
	bool		fresh_only;		/* committed after this transaction's snapshot: not visible to it */
	Datum	   *key;
	bool	   *keynull;
} Match;


/*
 * The rows of `heap` whose key in `ic` conflicts with `key`, but the row `self`: those this
 * transaction sees and has written or that are still committed, and those committed since
 * its snapshot (fresh_only).
 */
static List *
search(Relation heap, IndexCheck *ic, EState *estate, Datum *key, bool *keynull, int64 self, bool first_only)
{
	TupleDesc	desc = RelationGetDescr(heap);
	Oid			relid = RelationGetRelid(heap);
	StringInfoData sql;
	DuckpgResult *r;
	ListCell   *lc;
	List	   *matches = NIL;
	List	   *committed = NIL;	/* rowids of committed rows found in the transaction */
	bool		reshaped = duckpg_table_reshaped(relid);
	int			k;
	int			pass;

	initStringInfo(&sql);
	appendStringInfo(&sql, "SELECT %s FROM \"r%u\" WHERE true", ic->reader.select_list, relid);
	for (k = 0; k < ic->nkeys; k++)
	{
		AttrNumber	attno = ic->ii->ii_IndexAttrNumbers[k];
		Form_pg_attribute att;

		if (attno <= 0 || !ic->eqcol[k])
			continue;
		att = TupleDescAttr(desc, attno - 1);
		if (keynull[k])
			appendStringInfo(&sql, " AND \"a%d\" IS NULL", attno);
		else if (push_type(att->atttypid) &&
				 (!OidIsValid(ic->colls[k]) || get_collation_isdeterministic(ic->colls[k])))
			appendStringInfo(&sql, " AND %s", duckpg_eq_sql(att, psprintf("\"a%d\"", attno), key[k]));
	}

	for (pass = 0; pass < 2; pass++)
	{
		if (pass == 1 && reshaped)
			break;
		r = duckpg_conn_exec(pass == 0 ? duckpg_session() : duckpg_fresh_conn(), sql.data);
		foreach(lc, r->rows)
		{
			Datum	   *other = palloc(sizeof(Datum) * INDEX_MAX_KEYS);
			bool	   *othernull = palloc(sizeof(bool) * INDEX_MAX_KEYS);
			TupleTableSlot *slot = ic->scratch;
			int64		rowid;
			bool		own;

			ExecClearTuple(slot);
			duckpg_reader_values(&ic->reader, lfirst(lc), slot->tts_values, slot->tts_isnull, desc->natts, &rowid);
			ExecStoreVirtualTuple(slot);
			if (rowid == self)
				continue;
			if (!index_key(ic, estate, slot, other, othernull))
				continue;
			if (!keys_conflict(ic, key, keynull, other, othernull))
				continue;
			own = rowid >= LOCAL_ROWID_START ||
				duckpg_row_written(relid, duckpg_row_key(heap, slot->tts_values, slot->tts_isnull, rowid));
			if (pass == 0 && !own && !reshaped)
			{
				/* Still there only if no one deleted or changed it since: the second pass says. */
				committed = lappend(committed, palloc(sizeof(int64)));
				*(int64 *) llast(committed) = rowid;
				continue;
			}
			if (pass == 1 && own)
				continue;		/* this transaction changed it: the first pass saw its version */
			{
				Match	   *m = palloc0(sizeof(Match));
				ListCell   *c;

				m->rowid = rowid;
				m->key = other;
				m->keynull = othernull;
				m->fresh_only = (pass == 1);
				foreach(c, committed)
					if (*(int64 *) lfirst(c) == rowid)
						m->fresh_only = false;
				matches = lappend(matches, m);
				if (first_only && !m->fresh_only)
					return matches;
			}
		}
		if (first_only && matches != NIL)
			return matches;
	}
	return matches;
}

static void
conflict_error(Relation heap, IndexCheck *ic, Datum *key, bool *keynull, Match *m)
{
	char	   *name = RelationGetRelationName(ic->index);
	char	   *desc = BuildIndexValueDescription(ic->index, key, keynull);

	if (ic->exclusion)
	{
		char	   *existing = BuildIndexValueDescription(ic->index, m->key, m->keynull);

		ereport(ERROR,
				(errcode(ERRCODE_EXCLUSION_VIOLATION),
				 errmsg("conflicting key value violates exclusion constraint \"%s\"", name),
				 desc && existing ? errdetail("Key %s conflicts with existing key %s.", desc, existing) :
				 errdetail("Key conflicts with existing key."),
				 errtableconstraint(heap, name)));
	}
	ereport(ERROR,
			(errcode(ERRCODE_UNIQUE_VIOLATION),
			 errmsg("duplicate key value violates unique constraint \"%s\"", name),
			 desc ? errdetail("Key %s already exists.", desc) : 0,
			 errtableconstraint(heap, name)));
}

static void
serialization_failure(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
			 errmsg("could not serialize access due to concurrent update")));
}

/* Whether two keys are the same bytes (an UPDATE that leaves a key as it was). */
static bool
keys_identical(IndexCheck *ic, Datum *a, bool *anull, Datum *b, bool *bnull)
{
	int			k;

	for (k = 0; k < ic->nkeys; k++)
	{
		if (anull[k] != bnull[k])
			return false;
		if (!anull[k] && !datum_image_eq(a[k], b[k], ic->keybyval[k], ic->keylen[k]))
			return false;
	}
	return true;
}

static bool
columns_identical(TupleDesc desc, int n, const AttrNumber *attnums, TupleTableSlot *a, TupleTableSlot *b)
{
	int			k;

	for (k = 0; k < n; k++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, attnums[k] - 1);
		int			i = attnums[k] - 1;

		if (a->tts_isnull[i] != b->tts_isnull[i])
			return false;
		if (!a->tts_isnull[i] && !datum_image_eq(a->tts_values[i], b->tts_values[i], att->attbyval, att->attlen))
			return false;
	}
	return true;
}

/* Sends the rows that the writes to `relid` (but `except`) hold back to DuckDB. */
static void
flush_writes(Oid relid, DuckpgChecks *except)
{
	ListCell   *lc;

	foreach(lc, active)
	{
		DuckpgChecks *c = lfirst(lc);

		if (c != except && c->relid == relid && c->any_pending && c->flush)
			c->flush(c->flush_arg);
	}
}

static void
pending_add(DuckpgChecks *c, int index, uint64 h)
{
	uint64		k = h ^ ((uint64) index << 56);

	(void) hash_search(c->pending, &k, HASH_ENTER, NULL);
	c->any_pending = true;
}

static bool
pending_has(DuckpgChecks *c, int index, uint64 h)
{
	uint64		k = h ^ ((uint64) index << 56);

	return c->any_pending && hash_search(c->pending, &k, HASH_FIND, NULL) != NULL;
}

void
duckpg_checks_flushed(DuckpgChecks *c)
{
	HASH_SEQ_STATUS st;
	void	   *e;

	if (c == NULL || !c->any_pending)
		return;
	hash_seq_init(&st, c->pending);
	while ((e = hash_seq_search(&st)) != NULL)
		(void) hash_search(c->pending, e, HASH_REMOVE, NULL);
	c->any_pending = false;
}

/* Whether a trigger Postgres made fires now (ALTER TABLE ... DISABLE TRIGGER, replication role). */
static bool
trigger_fires(Trigger *t)
{
	if (t->tgenabled == TRIGGER_DISABLED)
		return false;
	if (SessionReplicationRole == SESSION_REPLICATION_ROLE_REPLICA)
		return t->tgenabled == TRIGGER_FIRES_ON_REPLICA || t->tgenabled == TRIGGER_FIRES_ALWAYS;
	return t->tgenabled == TRIGGER_FIRES_ON_ORIGIN || t->tgenabled == TRIGGER_FIRES_ALWAYS;
}

static TrigRef *
trig_ref(List **list, Trigger *t)
{
	ListCell   *lc;
	TrigRef    *r;

	foreach(lc, *list)
	{
		r = lfirst(lc);
		if (r->conoid == t->tgconstraint)
			return r;
	}
	r = palloc0(sizeof(TrigRef));
	r->conoid = t->tgconstraint;
	r->deferrable = t->tgdeferrable;
	r->initdeferred = t->tginitdeferred;
	*list = lappend(*list, r);
	return r;
}

DuckpgChecks *
duckpg_checks_begin(Relation rel, EState *estate, void (*flush) (void *arg), void *arg)
{
	DuckpgChecks *c = palloc0(sizeof(DuckpgChecks));
	List	   *indexes = RelationGetIndexList(rel);
	TriggerDesc *td = rel->trigdesc;
	ListCell   *lc;
	HASHCTL		ctl;
	MemoryContext old;
	Frame	   *f;
	int			i;

	c->rel = rel;
	c->relid = RelationGetRelid(rel);
	c->estate = estate;
	c->subid = GetCurrentSubTransactionId();
	c->flush = flush;
	c->flush_arg = arg;
	c->ix = palloc0(sizeof(IndexCheck) * Max(list_length(indexes), 1));
	foreach(lc, indexes)
		if (index_check_init(&c->ix[c->nindex], rel, lfirst_oid(lc), estate, RowExclusiveLock))
			c->nindex++;
	for (i = 0; td != NULL && i < td->numtriggers; i++)
	{
		Trigger    *t = &td->triggers[i];
		TrigRef    *r;

		if (!t->tgisinternal || !OidIsValid(t->tgconstraint) || !trigger_fires(t))
			continue;
		switch (RI_FKey_trigger_type(t->tgfoid))
		{
			case RI_TRIGGER_FK:
				r = trig_ref(&c->child_trigs, t);
				break;
			case RI_TRIGGER_PK:
				r = trig_ref(&c->parent_trigs, t);
				break;
			default:
				continue;
		}
		r->ins |= TRIGGER_FOR_INSERT(t->tgtype);
		r->upd |= TRIGGER_FOR_UPDATE(t->tgtype);
		r->del |= TRIGGER_FOR_DELETE(t->tgtype);
	}
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(uint64);
	ctl.hcxt = CurrentMemoryContext;
	c->pending = hash_create("duckpg pending keys", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	old = MemoryContextSwitchTo(TopTransactionContext);
	active = lappend(active, c);
	MemoryContextSwitchTo(old);
	f = find_frame(estate, true);
	if (OidIsValid(spill_relid) && spill_relid == c->relid)
	{
		f->spill = true;
		spill_relid = InvalidOid;
	}
	return c;
}

void
duckpg_checks_end(DuckpgChecks *c)
{
	int			i;

	if (c == NULL)
		return;
	active = list_delete_ptr(active, c);
	for (i = 0; i < c->nindex; i++)
	{
		ExecDropSingleTupleTableSlot(c->ix[i].scratch);
		index_close(c->ix[i].index, NoLock);
	}
	c->nindex = 0;
}

static void
queue(DuckpgChecks *c, Event *e)
{
	Frame	   *f = find_frame(c->estate, true);
	MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

	f->events = lappend(f->events, e);
	MemoryContextSwitchTo(old);
}

/* Queues the check of a deferrable unique key, for the end of the statement or commit. */
static void
queue_unique(DuckpgChecks *c, IndexCheck *ic, Datum *key, bool *keynull)
{
	Frame	   *f = find_frame(c->estate, true);
	Event	   *e = new_event(f->cxt, EV_UNIQUE, ic->nkeys, false);
	int			k;

	e->conoid = ic->conoid;
	e->relid = c->relid;
	e->indexoid = RelationGetRelid(ic->index);
	e->deferrable = true;
	e->initdeferred = ic->initdeferred;
	for (k = 0; k < ic->nkeys; k++)
		set_value(e, k, key[k], keynull[k], ic->keytype[k], false, f->cxt);
	queue(c, e);
}

/* Queues an event of a foreign key with the values of `attnums` in `slot` (and `slot2`). */
static void
queue_fk(DuckpgChecks *c, TrigRef *r, EvKind kind, const AttrNumber *attnums, int n,
		 TupleTableSlot *slot, TupleTableSlot *slot2)
{
	Frame	   *f = find_frame(c->estate, true);
	TupleDesc	desc = RelationGetDescr(c->rel);
	Event	   *e = new_event(f->cxt, kind, n, slot2 != NULL);
	int			k;

	e->conoid = r->conoid;
	e->deferrable = r->deferrable;
	e->initdeferred = r->initdeferred;
	for (k = 0; k < n; k++)
	{
		Oid			type = TupleDescAttr(desc, attnums[k] - 1)->atttypid;

		set_value(e, k, slot->tts_values[attnums[k] - 1], slot->tts_isnull[attnums[k] - 1], type, false, f->cxt);
		if (slot2)
			set_value(e, k, slot2->tts_values[attnums[k] - 1], slot2->tts_isnull[attnums[k] - 1], type, true, f->cxt);
	}
	queue(c, e);
}

/*
 * Checks a row that is about to be written (INSERT, COPY, the new version of an UPDATE whose
 * old version is `old` and rowid `self`, -1 for a new row; `old_own`: this transaction made that
 * old version, before this statement changed it): its unique and exclusion keys now,
 * and its foreign keys when the statement ends. `batched`: the row goes to DuckDB later, with
 * others (duckpg_checks_flushed says when).
 */
void
duckpg_checks_new_row(DuckpgChecks *c, TupleTableSlot *slot, TupleTableSlot *old, int64 self, bool old_own,
					  bool batched)
{
	ListCell   *lc;
	int			i;

	if (c == NULL)
		return;
	slot_getallattrs(slot);
	if (old)
		slot_getallattrs(old);
	for (i = 0; i < c->nindex; i++)
	{
		IndexCheck *ic = &c->ix[i];
		Datum		key[INDEX_MAX_KEYS];
		bool		keynull[INDEX_MAX_KEYS];
		uint64		h;
		List	   *matches;

		if (!index_key(ic, c->estate, slot, key, keynull) || key_skips(ic, keynull))
			continue;
		if (old)
		{
			Datum		okey[INDEX_MAX_KEYS];
			bool		okeynull[INDEX_MAX_KEYS];

			if (index_key(ic, c->estate, old, okey, okeynull) &&
				keys_identical(ic, key, keynull, okey, okeynull))
				continue;
			/* index_key on `old` reset the scan tuple: compute the new key again. */
			(void) index_key(ic, c->estate, slot, key, keynull);
		}
		h = key_hash(ic, key, keynull);
		(void) duckpg_lock_row(ic->index, LockTupleExclusive, h, false, false);
		if (ic->deferrable)
		{
			queue_unique(c, ic, key, keynull);
			continue;
		}
		flush_writes(c->relid, c);
		if (pending_has(c, i, h) && c->flush)
			c->flush(c->flush_arg);
		matches = search(c->rel, ic, c->estate, key, keynull, self, true);
		if (matches != NIL)
		{
			Match	   *m = linitial(matches);

			if (m->fresh_only && IsolationIsSerializable())
				serialization_failure();
			conflict_error(c->rel, ic, key, keynull, m);
		}
		if (batched)
			pending_add(c, i, h);
	}

	foreach(lc, c->child_trigs)
	{
		TrigRef    *r = lfirst(lc);
		RiInfo	   *ri;
		bool		allnull = true;
		int			k;

		if (!(old ? r->upd : r->ins))
			continue;
		ri = ri_info(r->conoid);
		for (k = 0; k < ri->nkeys; k++)
			if (!slot->tts_isnull[ri->fk_attnums[k] - 1])
				allnull = false;
		if (allnull)
			continue;
		/* Postgres checks a key that did not change only when this transaction made the old row. */
		if (old && columns_identical(RelationGetDescr(c->rel), ri->nkeys, ri->fk_attnums, slot, old) && !old_own)
			continue;
		queue_fk(c, r, EV_FK_CHECK, ri->fk_attnums, ri->nkeys, slot, NULL);
	}
}

/*
 * A row that is about to be deleted, or changed to `new` (an UPDATE): the locks on its keys'
 * values, and the events of the foreign keys that reference it. `batched`: the delete goes to
 * DuckDB later.
 */
void
duckpg_checks_old_row(DuckpgChecks *c, TupleTableSlot *old, TupleTableSlot *new, bool batched)
{
	ListCell   *lc;
	int			i;

	if (c == NULL)
		return;
	/* A delete held back: other writes to the table send it before they look for keys. */
	if (batched)
		c->any_pending = true;
	slot_getallattrs(old);
	if (new)
		slot_getallattrs(new);
	for (i = 0; i < c->nindex; i++)
	{
		IndexCheck *ic = &c->ix[i];
		Datum		key[INDEX_MAX_KEYS];
		bool		keynull[INDEX_MAX_KEYS];

		if (!index_key(ic, c->estate, old, key, keynull) || key_skips(ic, keynull))
			continue;
		if (new)
		{
			Datum		nkey[INDEX_MAX_KEYS];
			bool		nkeynull[INDEX_MAX_KEYS];
			Datum		okey[INDEX_MAX_KEYS];
			bool		okeynull[INDEX_MAX_KEYS];

			memcpy(okey, key, sizeof(Datum) * ic->nkeys);
			memcpy(okeynull, keynull, sizeof(bool) * ic->nkeys);
			if (index_key(ic, c->estate, new, nkey, nkeynull) &&
				keys_identical(ic, nkey, nkeynull, okey, okeynull))
				continue;
			(void) index_key(ic, c->estate, old, key, keynull);
		}
		(void) duckpg_lock_row(ic->index, LockTupleExclusive, key_hash(ic, key, keynull), false, false);
	}

	foreach(lc, c->parent_trigs)
	{
		TrigRef    *r = lfirst(lc);
		RiInfo	   *ri;
		bool		anynull = false;
		int			k;

		if (!(new ? r->upd : r->del))
			continue;
		ri = ri_info(r->conoid);
		for (k = 0; k < ri->nkeys; k++)
			if (old->tts_isnull[ri->pk_attnums[k] - 1])
				anynull = true;
		if (anynull)
			continue;
		if (new && columns_identical(RelationGetDescr(c->rel), ri->nkeys, ri->pk_attnums, old, new))
			continue;
		queue_fk(c, r, new ? EV_FK_UPD : EV_FK_DEL, ri->pk_attnums, ri->nkeys, old, new);
	}
}

/*
 * INSERT ... ON CONFLICT: looks for a row that conflicts with `slot` in the indexes `arbiters`
 * (NIL: every unique and exclusion index checked at once). Returns 0 when there is none, 1
 * with its `rowid` when this transaction sees it, 2 when only a transaction that committed
 * since this one's snapshot does. Takes the locks on the key values first.
 */
int
duckpg_checks_conflict(DuckpgChecks *c, List *arbiters, TupleTableSlot *slot, int64 *rowid)
{
	int			i;
	int			result = 0;

	slot_getallattrs(slot);
	for (i = 0; i < c->nindex; i++)
	{
		IndexCheck *ic = &c->ix[i];
		Datum		key[INDEX_MAX_KEYS];
		bool		keynull[INDEX_MAX_KEYS];
		List	   *matches;
		ListCell   *lc;

		if (arbiters != NIL ? !list_member_oid(arbiters, RelationGetRelid(ic->index)) : ic->deferrable)
			continue;
		if (!index_key(ic, c->estate, slot, key, keynull) || key_skips(ic, keynull))
			continue;
		(void) duckpg_lock_row(ic->index, LockTupleExclusive, key_hash(ic, key, keynull), false, false);
		flush_writes(c->relid, NULL);
		matches = search(c->rel, ic, c->estate, key, keynull, -1, false);
		foreach(lc, matches)
		{
			Match	   *m = lfirst(lc);

			if (!m->fresh_only)
			{
				*rowid = m->rowid;
				return 1;
			}
			result = 2;
		}
	}
	return result;
}

/* ---------------------------------------------------------------- foreign key queries */

static char *
quote_always(const char *name)
{
	StringInfoData buf;
	const char *p;

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '"');
	for (p = name; *p; p++)
	{
		if (*p == '"')
			appendStringInfoChar(&buf, '"');
		appendStringInfoChar(&buf, *p);
	}
	appendStringInfoChar(&buf, '"');
	return buf.data;
}

/* "schema"."table", as ri_triggers.c writes it. */
static char *
quoted_rel(Relation rel)
{
	return psprintf("%s.%s", quote_always(get_namespace_name(RelationGetNamespace(rel))),
					quote_always(RelationGetRelationName(rel)));
}

static char *
att_name(Relation rel, AttrNumber attno)
{
	return NameStr(TupleDescAttr(RelationGetDescr(rel), attno - 1)->attname);
}

static Oid
att_type(Relation rel, AttrNumber attno)
{
	return TupleDescAttr(RelationGetDescr(rel), attno - 1)->atttypid;
}

static void
qual(StringInfo buf, const char *sep, const char *left, Oid ltype, Oid op, const char *right, Oid rtype)
{
	appendStringInfo(buf, " %s ", sep);
	generate_operator_clause(buf, left, ltype, op, right, rtype);
}

/* The query of plan `kind` of a foreign key, as Postgres's ri_triggers.c writes it. */
static char *
ri_query(RiInfo *ri, int kind, Relation fk, Relation pk, Oid *argtypes, int *nargs)
{
	StringInfoData q;
	char		param[16];
	int			i;
	const char *sep = "WHERE";

	initStringInfo(&q);
	*nargs = ri->nkeys;
	switch (kind)
	{
		case PLAN_CHECK:
		case PLAN_PKMATCH:
			appendStringInfo(&q, "SELECT 1 FROM ONLY %s x", quoted_rel(pk));
			for (i = 0; i < ri->nkeys; i++)
			{
				Oid			pktype = att_type(pk, ri->pk_attnums[i]);
				Oid			argtype = kind == PLAN_CHECK ? att_type(fk, ri->fk_attnums[i]) : pktype;

				snprintf(param, sizeof param, "$%d", i + 1);
				qual(&q, sep, quote_always(att_name(pk, ri->pk_attnums[i])), pktype,
					 kind == PLAN_CHECK ? ri->pf_eq_oprs[i] : ri->pp_eq_oprs[i], param, argtype);
				argtypes[i] = argtype;
				sep = "AND";
			}
			appendStringInfoString(&q, " FOR KEY SHARE OF x");
			break;
		case PLAN_LIVE:
			appendStringInfo(&q, "SELECT 1 FROM ONLY %s x", quoted_rel(fk));
			for (i = 0; i < ri->nkeys; i++)
			{
				Oid			fktype = att_type(fk, ri->fk_attnums[i]);

				snprintf(param, sizeof param, "$%d", i + 1);
				qual(&q, sep, quote_always(att_name(fk, ri->fk_attnums[i])), fktype, ri->ff_eq_oprs[i], param, fktype);
				argtypes[i] = fktype;
				sep = "AND";
			}
			break;
		case PLAN_RESTRICT:
		case PLAN_CASCADE_DEL:
			if (kind == PLAN_RESTRICT)
				appendStringInfo(&q, "SELECT 1 FROM ONLY %s x", quoted_rel(fk));
			else
				appendStringInfo(&q, "DELETE FROM ONLY %s", quoted_rel(fk));
			for (i = 0; i < ri->nkeys; i++)
			{
				Oid			pktype = att_type(pk, ri->pk_attnums[i]);

				snprintf(param, sizeof param, "$%d", i + 1);
				qual(&q, sep, param, pktype, ri->pf_eq_oprs[i], quote_always(att_name(fk, ri->fk_attnums[i])),
					 att_type(fk, ri->fk_attnums[i]));
				argtypes[i] = pktype;
				sep = "AND";
			}
			if (kind == PLAN_RESTRICT)
				appendStringInfoString(&q, " FOR KEY SHARE OF x");
			break;
		case PLAN_CASCADE_UPD:
			{
				StringInfoData where;
				const char *setsep = "";

				initStringInfo(&where);
				appendStringInfo(&q, "UPDATE ONLY %s SET", quoted_rel(fk));
				for (i = 0; i < ri->nkeys; i++)
				{
					Oid			pktype = att_type(pk, ri->pk_attnums[i]);
					char	   *attname = quote_always(att_name(fk, ri->fk_attnums[i]));

					appendStringInfo(&q, "%s %s = $%d", setsep, attname, i + 1);
					snprintf(param, sizeof param, "$%d", i + 1 + ri->nkeys);
					qual(&where, sep, param, pktype, ri->pf_eq_oprs[i], attname, att_type(fk, ri->fk_attnums[i]));
					argtypes[i] = pktype;
					argtypes[i + ri->nkeys] = pktype;
					setsep = ",";
					sep = "AND";
				}
				appendStringInfoString(&q, where.data);
				*nargs = 2 * ri->nkeys;
			}
			break;
		default:
			{
				bool		setnull = kind == PLAN_SETNULL_DEL || kind == PLAN_SETNULL_UPD;
				bool		del = kind == PLAN_SETNULL_DEL || kind == PLAN_SETDEFAULT_DEL;
				const AttrNumber *cols = ri->fk_attnums;
				int			ncols = ri->nkeys;
				const char *setsep = "";

				if (del && ri->ndelsetcols > 0)
				{
					cols = ri->delsetcols;
					ncols = ri->ndelsetcols;
				}
				appendStringInfo(&q, "UPDATE ONLY %s SET", quoted_rel(fk));
				for (i = 0; i < ncols; i++)
				{
					appendStringInfo(&q, "%s %s = %s", setsep, quote_always(att_name(fk, cols[i])),
									 setnull ? "NULL" : "DEFAULT");
					setsep = ",";
				}
				for (i = 0; i < ri->nkeys; i++)
				{
					Oid			pktype = att_type(pk, ri->pk_attnums[i]);

					snprintf(param, sizeof param, "$%d", i + 1);
					qual(&q, sep, param, pktype, ri->pf_eq_oprs[i], quote_always(att_name(fk, ri->fk_attnums[i])),
						 att_type(fk, ri->fk_attnums[i]));
					argtypes[i] = pktype;
					sep = "AND";
				}
			}
			break;
	}
	return q.data;
}

/*
 * Runs plan `kind` of `ri` with `vals` (and `vals2` after them), as the owner of the table
 * it reads or writes; returns the number of rows.
 */
static uint64
ri_run(RiInfo *ri, int kind, Relation fk, Relation pk, Datum *vals, bool *nulls, Datum *vals2, bool *nulls2)
{
	Datum		args[2 * INDEX_MAX_KEYS];
	char		argnulls[2 * INDEX_MAX_KEYS];
	Relation	owner_rel = (kind == PLAN_CHECK || kind == PLAN_PKMATCH) ? pk : fk;
	Oid			save_userid;
	int			save_sec;
	volatile int rc;
	int			i;

	if (ri->plans[kind] == NULL)
	{
		Oid			argtypes[2 * INDEX_MAX_KEYS];
		int			nargs;
		char	   *sql = ri_query(ri, kind, fk, pk, argtypes, &nargs);
		SPIPlanPtr	plan;

		GetUserIdAndSecContext(&save_userid, &save_sec);
		SetUserIdAndSecContext(RelationGetForm(owner_rel)->relowner,
							   save_sec | SECURITY_LOCAL_USERID_CHANGE | SECURITY_NOFORCE_RLS);
		plan = SPI_prepare(sql, nargs, argtypes);
		SetUserIdAndSecContext(save_userid, save_sec);
		if (plan == NULL)
			elog(ERROR, "duckpg: SPI_prepare of \"%s\" failed: %s", sql, SPI_result_code_string(SPI_result));
		if (SPI_keepplan(plan) != 0)
			elog(ERROR, "duckpg: SPI_keepplan failed");
		ri->plans[kind] = plan;
	}
	for (i = 0; i < ri->nkeys; i++)
	{
		args[i] = vals[i];
		argnulls[i] = nulls[i] ? 'n' : ' ';
		if (vals2)
		{
			args[i + ri->nkeys] = vals2[i];
			argnulls[i + ri->nkeys] = nulls2[i] ? 'n' : ' ';
		}
	}
	GetUserIdAndSecContext(&save_userid, &save_sec);
	SetUserIdAndSecContext(RelationGetForm(owner_rel)->relowner,
						   save_sec | SECURITY_LOCAL_USERID_CHANGE | SECURITY_NOFORCE_RLS);
	if (kind >= PLAN_CASCADE_DEL)
		spill_relid = ri->fk_relid;
	PG_TRY();
	{
		rc = SPI_execute_plan(ri->plans[kind], args, argnulls, false,
							  (kind == PLAN_CHECK || kind == PLAN_PKMATCH || kind == PLAN_RESTRICT || kind == PLAN_LIVE) ? 1 : 0);
	}
	PG_FINALLY();
	{
		spill_relid = InvalidOid;
	}
	PG_END_TRY();
	SetUserIdAndSecContext(save_userid, save_sec);
	if (rc < 0)
		elog(ERROR, "duckpg: SPI_execute_plan failed: %s", SPI_result_code_string(rc));
	return SPI_processed;
}

/* "(a, b)=(1, null)": the key of a foreign key error, as ri_ReportViolation writes it. */
static void
key_text(Relation rel, const AttrNumber *attnums, int n, Datum *vals, bool *nulls, char **names, char **values)
{
	StringInfoData nb,
				vb;
	int			i;

	initStringInfo(&nb);
	initStringInfo(&vb);
	for (i = 0; i < n; i++)
	{
		Oid			out;
		bool		varlena;

		appendStringInfoString(&nb, i ? ", " : "");
		appendStringInfoString(&nb, att_name(rel, attnums[i]));
		appendStringInfoString(&vb, i ? ", " : "");
		if (nulls[i])
			appendStringInfoString(&vb, "null");
		else
		{
			getTypeOutputInfo(att_type(rel, attnums[i]), &out, &varlena);
			appendStringInfoString(&vb, OidOutputFunctionCall(out, vals[i]));
		}
	}
	*names = nb.data;
	*values = vb.data;
}

static void
fk_missing_error(RiInfo *ri, Relation fk, Relation pk, Datum *vals, bool *nulls)
{
	char	   *names;
	char	   *values;

	key_text(fk, ri->fk_attnums, ri->nkeys, vals, nulls, &names, &values);
	ereport(ERROR,
			(errcode(ERRCODE_FOREIGN_KEY_VIOLATION),
			 errmsg("insert or update on table \"%s\" violates foreign key constraint \"%s\"",
					RelationGetRelationName(fk), NameStr(ri->conname)),
			 errdetail("Key (%s)=(%s) is not present in table \"%s\".", names, values, RelationGetRelationName(pk)),
			 errtableconstraint(fk, NameStr(ri->conname))));
}

static void
fk_referenced_error(RiInfo *ri, Relation fk, Relation pk, Datum *vals, bool *nulls)
{
	char	   *names;
	char	   *values;

	key_text(pk, ri->pk_attnums, ri->nkeys, vals, nulls, &names, &values);
	ereport(ERROR,
			(errcode(ERRCODE_FOREIGN_KEY_VIOLATION),
			 errmsg("update or delete on table \"%s\" violates foreign key constraint \"%s\" on table \"%s\"",
					RelationGetRelationName(pk), NameStr(ri->conname), RelationGetRelationName(fk)),
			 errdetail("Key (%s)=(%s) is still referenced from table \"%s\".", names, values, RelationGetRelationName(fk)),
			 errtableconstraint(fk, NameStr(ri->conname))));
}

/*
 * Whether a transaction that committed since this one's snapshot made a row of the
 * referencing table with the key `vals` of the referenced table, as Postgres finds with
 * its latest snapshot. Rows that this transaction changed are not looked at.
 */
static bool
referenced_since(RiInfo *ri, Relation fk, Relation pk, Datum *vals)
{
	TupleDesc	desc = RelationGetDescr(fk);
	List	   *attnos = NIL;
	DuckpgReader reader;
	StringInfoData sql;
	DuckpgResult *r;
	ListCell   *lc;
	FmgrInfo	eq[INDEX_MAX_KEYS];
	Datum	   *values = palloc(sizeof(Datum) * desc->natts);
	bool	   *isnull = palloc(sizeof(bool) * desc->natts);
	Bitmapset  *pkcols = RelationGetIndexAttrBitmap(fk, INDEX_ATTR_BITMAP_PRIMARY_KEY);
	int			i;

	if (!duckpg_is_compat_relation(RelationGetRelid(fk)) || duckpg_table_reshaped(RelationGetRelid(fk)))
		return false;
	for (i = 0; i < ri->nkeys; i++)
		attnos = list_append_unique_int(attnos, ri->fk_attnums[i]);
	i = -1;
	while ((i = bms_next_member(pkcols, i)) >= 0)
		attnos = list_append_unique_int(attnos, i + FirstLowInvalidHeapAttributeNumber);
	duckpg_reader_init(&reader, desc, attnos, true);
	initStringInfo(&sql);
	appendStringInfo(&sql, "SELECT %s FROM \"r%u\" WHERE true", reader.select_list, RelationGetRelid(fk));
	for (i = 0; i < ri->nkeys; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, ri->fk_attnums[i] - 1);
		Oid			coll = att->attcollation;

		fmgr_info(get_opcode(ri->pf_eq_oprs[i]), &eq[i]);
		if (att->atttypid == att_type(pk, ri->pk_attnums[i]) && push_type(att->atttypid) &&
			(!OidIsValid(coll) || get_collation_isdeterministic(coll)))
			appendStringInfo(&sql, " AND %s", duckpg_eq_sql(att, psprintf("\"a%d\"", ri->fk_attnums[i]), vals[i]));
		else
			appendStringInfo(&sql, " AND \"a%d\" IS NOT NULL", ri->fk_attnums[i]);
	}
	r = duckpg_conn_exec(duckpg_fresh_conn(), sql.data);
	foreach(lc, r->rows)
	{
		int64		rowid;
		bool		match = true;

		duckpg_reader_values(&reader, lfirst(lc), values, isnull, desc->natts, &rowid);
		for (i = 0; i < ri->nkeys && match; i++)
		{
			AttrNumber	a = ri->fk_attnums[i];

			match = !isnull[a - 1] &&
				DatumGetBool(FunctionCall2Coll(&eq[i], TupleDescAttr(desc, a - 1)->attcollation, vals[i], values[a - 1]));
		}
		if (match && !duckpg_row_written(RelationGetRelid(fk), duckpg_row_key(fk, values, isnull, rowid)))
			return true;
	}
	return false;
}

/* The NO ACTION and RESTRICT check of a referenced key that went away. */
static void
ri_restrict(RiInfo *ri, Relation fk, Relation pk, Event *e, bool no_action)
{
	if (no_action && ri_run(ri, PLAN_PKMATCH, fk, pk, e->vals, e->nulls, NULL, NULL) > 0)
		return;
	if (ri_run(ri, PLAN_RESTRICT, fk, pk, e->vals, e->nulls, NULL, NULL) > 0 ||
		referenced_since(ri, fk, pk, e->vals))
		fk_referenced_error(ri, fk, pk, e->vals, e->nulls);
}

/*
 * After an ON DELETE/UPDATE action: a referencing row that another transaction committed after
 * this one's snapshot was not reached by the action, which reads that snapshot. Postgres would
 * act on it (READ COMMITTED) or fail with 40001 (REPEATABLE READ); compat cannot read it in
 * the middle of the statement, so it fails with 40001 and leaves no referencing row behind.
 */
static void
ri_action_missed(RiInfo *ri, Relation fk, Relation pk, Event *e)
{
	if (referenced_since(ri, fk, pk, e->vals))
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("could not serialize access due to concurrent update")));
}

/* ---------------------------------------------------------------- firing events */

static void
fire_unique(Event *e, EState *estate)
{
	Relation	heap = table_open(e->relid, AccessShareLock);
	IndexCheck	ic;
	List	   *matches;
	ListCell   *lc;
	Match	   *other = NULL;
	bool		fresh = false;
	int			n = 0;

	if (!index_check_init(&ic, heap, e->indexoid, estate, AccessShareLock))
	{
		table_close(heap, AccessShareLock);
		return;
	}
	flush_writes(e->relid, NULL);
	matches = search(heap, &ic, estate, e->vals, e->nulls, -1, false);
	foreach(lc, matches)
	{
		Match	   *m = lfirst(lc);

		n++;
		if (m->fresh_only)
			fresh = true;
		other = m;
	}
	if (n > 1)
	{
		if (fresh && IsolationIsSerializable())
			serialization_failure();
		conflict_error(heap, &ic, e->vals, e->nulls, other);
	}
	ExecDropSingleTupleTableSlot(ic.scratch);
	index_close(ic.index, AccessShareLock);
	table_close(heap, AccessShareLock);
}

static void
fire_fk(Event *e, bool deferred_check)
{
	RiInfo	   *ri = ri_info(e->conoid);
	Relation	fk = table_open(ri->fk_relid, RowShareLock);
	Relation	pk = table_open(ri->pk_relid, RowShareLock);
	int			i;

	if (e->kind == EV_FK_CHECK)
	{
		bool		anynull = false;
		bool		allnull = true;

		for (i = 0; i < e->nvals; i++)
		{
			if (e->nulls[i])
				anynull = true;
			else
				allnull = false;
		}
		if (allnull)
			goto done;
		if (anynull)
		{
			if (ri->confmatchtype == FKCONSTR_MATCH_FULL)
				ereport(ERROR,
						(errcode(ERRCODE_FOREIGN_KEY_VIOLATION),
						 errmsg("insert or update on table \"%s\" violates foreign key constraint \"%s\"",
								RelationGetRelationName(fk), NameStr(ri->conname)),
						 errdetail("MATCH FULL does not allow mixing of null and nonnull key values."),
						 errtableconstraint(fk, NameStr(ri->conname))));
			goto done;
		}
		/* A row made and then changed or deleted before the check needs none. */
		if (deferred_check && ri_run(ri, PLAN_LIVE, fk, pk, e->vals, e->nulls, NULL, NULL) == 0)
			goto done;
		if (ri_run(ri, PLAN_CHECK, fk, pk, e->vals, e->nulls, NULL, NULL) == 0)
			fk_missing_error(ri, fk, pk, e->vals, e->nulls);
		goto done;
	}

	switch (e->kind == EV_FK_DEL ? ri->confdeltype : ri->confupdtype)
	{
		case FKCONSTR_ACTION_NOACTION:
			ri_restrict(ri, fk, pk, e, true);
			break;
		case FKCONSTR_ACTION_RESTRICT:
			ri_restrict(ri, fk, pk, e, false);
			break;
		case FKCONSTR_ACTION_CASCADE:
			if (e->kind == EV_FK_DEL)
				(void) ri_run(ri, PLAN_CASCADE_DEL, fk, pk, e->vals, e->nulls, NULL, NULL);
			else
				(void) ri_run(ri, PLAN_CASCADE_UPD, fk, pk, e->newvals, e->newnulls, e->vals, e->nulls);
			ri_action_missed(ri, fk, pk, e);
			break;
		case FKCONSTR_ACTION_SETNULL:
			(void) ri_run(ri, e->kind == EV_FK_DEL ? PLAN_SETNULL_DEL : PLAN_SETNULL_UPD, fk, pk,
						  e->vals, e->nulls, NULL, NULL);
			ri_action_missed(ri, fk, pk, e);
			break;
		case FKCONSTR_ACTION_SETDEFAULT:
			(void) ri_run(ri, e->kind == EV_FK_DEL ? PLAN_SETDEFAULT_DEL : PLAN_SETDEFAULT_UPD, fk, pk,
						  e->vals, e->nulls, NULL, NULL);
			ri_action_missed(ri, fk, pk, e);
			/* A referencing row whose default is the old key still references it. */
			ri_restrict(ri, fk, pk, e, true);
			break;
	}
done:
	table_close(pk, NoLock);
	table_close(fk, NoLock);
}

static void
fire_one(Event *e, bool deferred_check, EState *estate)
{
	if (e->kind == EV_UNIQUE)
		fire_unique(e, estate);
	else
		fire_fk(e, deferred_check);
}

/* Whether `e` waits for commit; then it joins `deferred`. */
static bool
defer_event(Event *e)
{
	MemoryContext old;

	if (!e->deferrable || !is_deferred(e->conoid, e->initdeferred))
		return false;
	old = MemoryContextSwitchTo(TopTransactionContext);
	deferred = lappend(deferred, copy_event(e, TopTransactionContext));
	MemoryContextSwitchTo(old);
	return true;
}

/*
 * Fires the events that foreign key actions' statements left after the first `from` of
 * `spilled` (those left before belong to an outer statement), with the ones they leave in turn.
 * A check finds its row gone when a later action changed it again.
 */
static void
fire_spilled(int from, EState *estate)
{
	while (list_length(spilled) > from)
	{
		Event	   *e = list_nth(spilled, from);

		spilled = list_delete_nth_cell(spilled, from);
		if (defer_event(e))
			continue;
		fire_one(e, true, estate);
		ResetPerTupleExprContext(estate);
	}
}

/* Fires `events`, but those of constraints deferred now, which wait for commit. */
static void
fire_events(List *events)
{
	EState	   *estate = NULL;
	ListCell   *lc;
	bool		connected = false;
	int			from = list_length(spilled);

	foreach(lc, events)
	{
		Event	   *e = lfirst(lc);

		if (e->deferrable && is_deferred(e->conoid, e->initdeferred))
		{
			MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

			deferred = lappend(deferred, copy_event(e, TopTransactionContext));
			MemoryContextSwitchTo(old);
			continue;
		}
		if (!connected)
		{
			if (SPI_connect() != SPI_OK_CONNECT)
				elog(ERROR, "duckpg: SPI_connect failed");
			connected = true;
			estate = CreateExecutorState();
		}
		fire_one(e, false, estate);
		ResetPerTupleExprContext(estate);
	}
	if (connected)
		fire_spilled(from, estate);
	if (connected)
	{
		FreeExecutorState(estate);
		if (SPI_finish() != SPI_OK_FINISH)
			elog(ERROR, "duckpg: SPI_finish failed");
	}
}

/* Fires the deferred events: all (commit), or those no longer deferred (SET CONSTRAINTS). */
static void
fire_deferred(bool all)
{
	EState	   *estate;
	int			from = list_length(spilled);

	if (deferred == NIL)
		return;
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "duckpg: SPI_connect failed");
	estate = CreateExecutorState();
	for (;;)
	{
		Event	   *pick = NULL;
		ListCell   *lc;

		foreach(lc, deferred)
		{
			Event	   *e = lfirst(lc);

			if (all || !is_deferred(e->conoid, e->initdeferred))
			{
				pick = e;
				break;
			}
		}
		if (pick == NULL)
			break;
		deferred = list_delete_ptr(deferred, pick);
		fire_one(pick, true, estate);
		if (!all && IsSubTransaction())
		{
			MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
			FiredEvent *f = palloc(sizeof(FiredEvent));

			f->ev = pick;
			f->subid = GetCurrentSubTransactionId();
			fired = lappend(fired, f);
			MemoryContextSwitchTo(old);
		}
		ResetPerTupleExprContext(estate);
		fire_spilled(from, estate);
	}
	FreeExecutorState(estate);
	if (SPI_finish() != SPI_OK_FINISH)
		elog(ERROR, "duckpg: SPI_finish failed");
}

/* Fires the events of the statement that ran with `estate` (its end). */
void
duckpg_checks_fire(void *estate)
{
	Frame	   *f = find_frame(estate, false);
	List	   *events;

	if (f == NULL)
		return;
	frames = list_delete_ptr(frames, f);
	events = f->events;
	if (f->spill)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
		ListCell   *lc;

		foreach(lc, events)
			spilled = lappend(spilled, copy_event(lfirst(lc), TopTransactionContext));
		MemoryContextSwitchTo(old);
	}
	else if (events != NIL)
		fire_events(events);
	MemoryContextDelete(f->cxt);
}

static void
constraint_executor_finish(QueryDesc *queryDesc)
{
	if (prev_executor_finish)
		prev_executor_finish(queryDesc);
	else
		standard_ExecutorFinish(queryDesc);
	duckpg_checks_fire(queryDesc->estate);
}

/* ---------------------------------------------------------------- SET CONSTRAINTS */

static void
push_set_state(Oid conoid, bool deferred_now)
{
	MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
	SetState   *st = palloc0(sizeof(SetState));

	st->conoid = conoid;
	st->deferred = deferred_now;
	st->subid = GetCurrentSubTransactionId();
	set_states = lcons(st, set_states);
	MemoryContextSwitchTo(old);
}

/* The constraints a name of SET CONSTRAINTS means, as AfterTriggerSetState finds them. */
static List *
constraints_named(RangeVar *rv)
{
	List	   *namespaces;
	List	   *result = NIL;
	Relation	conrel = table_open(ConstraintRelationId, AccessShareLock);
	ListCell   *lc;

	if (rv->schemaname)
		namespaces = list_make1_oid(LookupExplicitNamespace(rv->schemaname, false));
	else
		namespaces = fetch_search_path(true);
	foreach(lc, namespaces)
	{
		ScanKeyData skey[2];
		SysScanDesc scan;
		HeapTuple	tup;

		ScanKeyInit(&skey[0], Anum_pg_constraint_conname, BTEqualStrategyNumber, F_NAMEEQ,
					CStringGetDatum(rv->relname));
		ScanKeyInit(&skey[1], Anum_pg_constraint_connamespace, BTEqualStrategyNumber, F_OIDEQ,
					ObjectIdGetDatum(lfirst_oid(lc)));
		scan = systable_beginscan(conrel, ConstraintNameNspIndexId, true, NULL, 2, skey);
		while (HeapTupleIsValid(tup = systable_getnext(scan)))
			result = lappend_oid(result, ((Form_pg_constraint) GETSTRUCT(tup))->oid);
		systable_endscan(scan);
		if (result != NIL)
			break;
	}
	table_close(conrel, AccessShareLock);
	return result;
}

static void
set_constraints(ConstraintsSetStmt *stmt)
{
	ListCell   *lc;

	if (!IsTransactionBlock())
		return;
	if (stmt->constraints == NIL)
		push_set_state(InvalidOid, stmt->deferred);
	else
	{
		foreach(lc, stmt->constraints)
		{
			ListCell   *c;

			foreach(c, constraints_named(lfirst(lc)))
				push_set_state(lfirst_oid(c), stmt->deferred);
		}
	}
	if (!stmt->deferred && deferred != NIL)
		fire_deferred(false);
}

/* ---------------------------------------------------------------- constraints added to rows */

static void
note_int(List **list, int v)
{
	MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

	*list = lappend_int(*list, v);
	MemoryContextSwitchTo(old);
}

static void
constraint_object_access(ObjectAccessType access, Oid classId, Oid objectId, int subId, void *arg)
{
	if (prev_object_access_hook)
		prev_object_access_hook(access, classId, objectId, subId, arg);
	if (access != OAT_POST_CREATE && access != OAT_POST_ALTER)
		return;
	if (!IsTransactionState() || utility_depth == 0)
		return;
	if (classId == RelationRelationId && subId == 0 && access == OAT_POST_CREATE)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

		new_relids = list_append_unique_oid(new_relids, objectId);
		MemoryContextSwitchTo(old);
	}
	else if (classId == RelationRelationId && subId > 0)
	{
		note_int(&new_notnull, (int) objectId);
		note_int(&new_notnull, subId);
	}
	else if (classId == ConstraintRelationId)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

		new_cons = list_append_unique_oid(new_cons, objectId);
		MemoryContextSwitchTo(old);
	}
}

/* Whether `relid` is a compat table that this command did not make (it may have rows). */
static bool
had_rows(Oid relid)
{
	return OidIsValid(relid) && !list_member_oid(new_relids, relid) &&
		!list_member_oid(checking_relids, relid) && duckpg_is_compat_relation(relid);
}

static int
spi_exec(const char *sql, Oid owner, int limit)
{
	Oid			save_userid;
	int			save_sec;
	int			rc;

	GetUserIdAndSecContext(&save_userid, &save_sec);
	SetUserIdAndSecContext(owner, save_sec | SECURITY_LOCAL_USERID_CHANGE | SECURITY_NOFORCE_RLS);
	rc = SPI_execute(sql, true, limit);
	SetUserIdAndSecContext(save_userid, save_sec);
	if (rc < 0)
		elog(ERROR, "duckpg: \"%s\" failed: %s", sql, SPI_result_code_string(rc));
	return rc;
}

/* A unique index made on a table with rows: its key must not be there twice. */
static void
check_new_unique_index(Oid indexoid)
{
	Relation	index = index_open(indexoid, AccessShareLock);
	Relation	heap;
	IndexInfo  *ii;
	List	   *ctx;
	List	   *exprs;
	StringInfoData sql;
	StringInfoData keys;
	StringInfoData group;
	int			k;

	if (!index->rd_index->indisunique || !had_rows(index->rd_index->indrelid))
	{
		index_close(index, AccessShareLock);
		return;
	}
	heap = table_open(index->rd_index->indrelid, AccessShareLock);
	ii = BuildIndexInfo(index);
	ctx = deparse_context_for(RelationGetRelationName(heap), RelationGetRelid(heap));
	exprs = ii->ii_Expressions;
	initStringInfo(&keys);
	initStringInfo(&group);
	initStringInfo(&sql);
	appendStringInfo(&sql, "WHERE true");
	for (k = 0; k < ii->ii_NumIndexKeyAttrs; k++)
	{
		char	   *expr;

		if (ii->ii_IndexAttrNumbers[k] > 0)
			expr = quote_always(att_name(heap, ii->ii_IndexAttrNumbers[k]));
		else
		{
			expr = psprintf("(%s)", deparse_expression(linitial(exprs), ctx, false, false));
			exprs = list_delete_first(exprs);
		}
		appendStringInfo(&keys, "%s%s", k ? ", " : "", expr);
		appendStringInfo(&group, "%s%d", k ? ", " : "", k + 1);
		if (!ii->ii_NullsNotDistinct)
			appendStringInfo(&sql, " AND %s IS NOT NULL", expr);
	}
	if (ii->ii_Predicate != NIL)
		appendStringInfo(&sql, " AND (%s)",
						 deparse_expression((Node *) make_ands_explicit(ii->ii_Predicate), ctx, false, false));
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "duckpg: SPI_connect failed");
	(void) spi_exec(psprintf("SELECT %s FROM ONLY %s %s GROUP BY %s HAVING count(*) > 1", keys.data,
							 quoted_rel(heap), sql.data, group.data),
					RelationGetForm(heap)->relowner, 1);
	if (SPI_processed > 0)
	{
		Datum		values[INDEX_MAX_KEYS];
		bool		nulls[INDEX_MAX_KEYS];
		char	   *desc;

		for (k = 0; k < ii->ii_NumIndexKeyAttrs; k++)
			values[k] = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, k + 1, &nulls[k]);
		desc = BuildIndexValueDescription(index, values, nulls);
		ereport(ERROR,
				(errcode(ERRCODE_UNIQUE_VIOLATION),
				 errmsg("could not create unique index \"%s\"", RelationGetRelationName(index)),
				 desc ? errdetail("Key %s is duplicated.", desc) : errdetail("Duplicate keys exist."),
				 errtableconstraint(heap, RelationGetRelationName(index))));
	}
	SPI_finish();
	table_close(heap, AccessShareLock);
	index_close(index, AccessShareLock);
}

/* A column made NOT NULL on a table with rows. */
static void
check_not_null(Oid relid, int attnum)
{
	Relation	rel;
	Form_pg_attribute att;
	DuckpgResult *r;

	if (!had_rows(relid))
		return;
	rel = table_open(relid, AccessShareLock);
	att = TupleDescAttr(RelationGetDescr(rel), attnum - 1);
	if (attnum > RelationGetDescr(rel)->natts || att->attisdropped || !att->attnotnull)
	{
		table_close(rel, AccessShareLock);
		return;
	}
	r = duckpg_conn_exec(duckpg_session(),
						 psprintf("SELECT 1 FROM \"r%u\" WHERE \"a%d\" IS NULL LIMIT 1", relid, attnum));
	if (r->rows != NIL)
		ereport(ERROR,
				(errcode(ERRCODE_NOT_NULL_VIOLATION),
				 errmsg("column \"%s\" of relation \"%s\" contains null values",
						NameStr(att->attname), RelationGetRelationName(rel)),
				 errtablecol(rel, attnum)));
	table_close(rel, AccessShareLock);
}

/* A CHECK constraint added or validated on a table with rows. */
static void
check_check(Oid conoid)
{
	HeapTuple	tup = SearchSysCache1(CONSTROID, ObjectIdGetDatum(conoid));
	Form_pg_constraint con;
	Relation	rel;
	Datum		bin;
	bool		isnull;
	char	   *expr;

	if (!HeapTupleIsValid(tup))
		return;
	con = (Form_pg_constraint) GETSTRUCT(tup);
	if (con->contype != CONSTRAINT_CHECK || !con->convalidated || !had_rows(con->conrelid))
	{
		ReleaseSysCache(tup);
		return;
	}
	bin = SysCacheGetAttr(CONSTROID, tup, Anum_pg_constraint_conbin, &isnull);
	if (isnull)
	{
		ReleaseSysCache(tup);
		return;
	}
	rel = table_open(con->conrelid, AccessShareLock);
	expr = deparse_expression(stringToNode(TextDatumGetCString(bin)),
							  deparse_context_for(RelationGetRelationName(rel), RelationGetRelid(rel)), false, false);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "duckpg: SPI_connect failed");
	(void) spi_exec(psprintf("SELECT 1 FROM ONLY %s WHERE NOT (%s)", quoted_rel(rel), expr),
					RelationGetForm(rel)->relowner, 1);
	if (SPI_processed > 0)
		ereport(ERROR,
				(errcode(ERRCODE_CHECK_VIOLATION),
				 errmsg("check constraint \"%s\" of relation \"%s\" is violated by some row",
						NameStr(con->conname), RelationGetRelationName(rel)),
				 errtableconstraint(rel, NameStr(con->conname))));
	SPI_finish();
	table_close(rel, AccessShareLock);
	ReleaseSysCache(tup);
}

static void
check_added(List *relids, List *cons, List *notnull)
{
	ListCell   *lc;

	if (relids == NIL && cons == NIL && notnull == NIL)
		return;
	checking_relids = relids;
	CommandCounterIncrement();
	foreach(lc, relids)
		if (get_rel_relkind(lfirst_oid(lc)) == RELKIND_INDEX)
			check_new_unique_index(lfirst_oid(lc));
	for (lc = list_head(notnull); lc != NULL; lc = lnext(notnull, lnext(notnull, lc)))
		check_not_null((Oid) lfirst_int(lc), lfirst_int(lnext(notnull, lc)));
	foreach(lc, cons)
		check_check(lfirst_oid(lc));
	checking_relids = NIL;
}

/* ---------------------------------------------------------------- utility commands */

void
duckpg_constraint_before_utility(Node *parsetree, bool subcommand)
{
	utility_depth++;
	if (!subcommand || utility_frames == NIL)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
		UtilityFrame *f = palloc(sizeof(UtilityFrame));

		f->depth = utility_depth;
		f->relids = new_relids;
		f->cons = new_cons;
		f->notnull = new_notnull;
		utility_frames = lcons(f, utility_frames);
		MemoryContextSwitchTo(old);
		new_relids = NIL;
		new_cons = NIL;
		new_notnull = NIL;
	}
}

/* Ends the utility statement now ending: gives back what it added when it had a frame. */
static bool
pop_frame(List **relids, List **cons, List **notnull)
{
	UtilityFrame *f;
	bool		own = false;

	if (utility_frames != NIL && (f = linitial(utility_frames))->depth == utility_depth)
	{
		*relids = new_relids;
		*cons = new_cons;
		*notnull = new_notnull;
		new_relids = f->relids;
		new_cons = f->cons;
		new_notnull = f->notnull;
		utility_frames = list_delete_first(utility_frames);
		own = true;
	}
	if (utility_depth > 0)
		utility_depth--;
	return own;
}

void
duckpg_constraint_after_utility(Node *parsetree)
{
	List	   *relids = NIL,
			   *cons = NIL,
			   *notnull = NIL;
	bool		own = pop_frame(&relids, &cons, &notnull);

	if (IsA(parsetree, ConstraintsSetStmt))
		set_constraints((ConstraintsSetStmt *) parsetree);
	if (own && IsTransactionState())
		check_added(relids, cons, notnull);
}

void
duckpg_constraint_utility_failed(void)
{
	List	   *relids,
			   *cons,
			   *notnull;

	(void) pop_frame(&relids, &cons, &notnull);
	checking_relids = NIL;
}

void
duckpg_constraint_init(void)
{
	RegisterXactCallback(constraint_xact_callback, NULL);
	RegisterSubXactCallback(constraint_subxact_callback, NULL);
	callbacks_registered = true;
	prev_executor_finish = ExecutorFinish_hook;
	ExecutorFinish_hook = constraint_executor_finish;
	prev_object_access_hook = object_access_hook;
	object_access_hook = constraint_object_access;
}
