/*
 * Writes to compat tables go to DuckDB.
 *
 * Postgres plans INSERT, UPDATE and DELETE as usual: the plan under the ModifyTable node
 * computes each new row (defaults, nextval(), casts, the SET expressions) and, for UPDATE and
 * DELETE, reads the rows to change through a DuckScan (query.c), whose row identity names a
 * row of DuckDB. The planner hook then puts a "DuckModify" custom scan where the ModifyTable
 * was. For each row of the plan under it, DuckModify
 *   - builds the whole new row in Postgres: stored generated columns, NOT NULL and CHECK
 *     constraints are computed and checked there, with Postgres's own code and messages;
 *   - sends the row to DuckDB, on the connection and in the DuckDB transaction of this
 *     Postgres transaction (schema.c): INSERT in batches, UPDATE by rowid, DELETE by rowid in
 *     batches;
 *   - computes RETURNING from the new row (the old row for DELETE), as Postgres does.
 * A row that a join gives twice is changed once, as in Postgres. ON CONFLICT looks for a row
 * with the same key in each arbiter index before inserting, comparing keys with the index's
 * own equality operators.
 *
 * COPY FROM goes the same way (duckpg_copy_from), and so does TRUNCATE. A new column with a
 * default gives every row its value (duckpg_fill_new_column).
 *
 * Each row that UPDATE or DELETE changes is locked first (lock.c), and so is the existing row
 * of ON CONFLICT DO UPDATE.
 *
 * Not done here yet (later parts of the plan): unique and foreign key checks,
 * triggers (a write that would fire a trigger of the user's own fails instead), undo for
 * savepoints.
 */
#include "compat.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "access/tupdesc_details.h"
#include "access/xact.h"
#include "catalog/heap.h"
#include "catalog/index.h"
#include "catalog/namespace.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_type.h"
#include "commands/copy.h"
#include "commands/explain.h"
#include "commands/trigger.h"
#include "catalog/pg_trigger.h"
#include "executor/executor.h"
#include "executor/nodeModifyTable.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/lockoptions.h"
#include "utils/datum.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "parser/parse_relation.h"
#include "parser/parsetree.h"
#include "rewrite/rewriteHandler.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/reltrigger.h"

/* Rows per INSERT or DELETE sent to DuckDB, and the largest statement text before sending. */
#define BATCH_ROWS 1000
#define BATCH_BYTES (4 * 1024 * 1024)

/* ---------------------------------------------------------------- values */

static char *
quote_text(const char *s)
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

/* A DuckDB expression for a non-null value of Postgres type `type` (not an array). */
static char *
scalar_sql(Oid type, int32 typmod, Datum v)
{
	char	   *lit = duckpg_literal(type, typmod, v, false);
	Oid			out;
	bool		varlena;

	if (lit != NULL)
		return lit;
	getTypeOutputInfo(type, &out, &varlena);
	return quote_text(OidOutputFunctionCall(out, v));
}

/* The DuckDB expression that stores `v` in the column `att`. */
char *
duckpg_value_sql(Form_pg_attribute att, Datum v, bool isnull)
{
	const char *dt = duckpg_duck_type(att->atttypid, att->atttypmod);
	int32		typmod = att->atttypmod;
	Oid			base = getBaseTypeAndTypmod(att->atttypid, &typmod);
	Oid			elem = get_element_type(base);

	if (isnull)
		return "NULL";
	if (OidIsValid(elem))
	{
		ArrayType  *arr = DatumGetArrayTypeP(v);
		int16		typlen;
		bool		typbyval;
		char		typalign;
		Datum	   *values;
		bool	   *nulls;
		int			n,
					i;
		StringInfoData buf;

		if (ARR_NDIM(arr) > 1)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("duckpg: arrays of more than one dimension cannot be stored in compat tables")));
		get_typlenbyvalalign(elem, &typlen, &typbyval, &typalign);
		deconstruct_array(arr, elem, typlen, typbyval, typalign, &values, &nulls, &n);
		initStringInfo(&buf);
		appendStringInfoString(&buf, "CAST([");
		for (i = 0; i < n; i++)
			appendStringInfo(&buf, "%s%s", i ? ", " : "", nulls[i] ? "NULL" : scalar_sql(elem, -1, values[i]));
		appendStringInfo(&buf, "] AS %s)", dt);
		return buf.data;
	}
	return psprintf("CAST(%s AS %s)", scalar_sql(base, typmod, v), dt);
}

static void
check_triggers(Relation rel, CmdType op)
{
	TriggerDesc *td = rel->trigdesc;
	int			i;

	if (td == NULL)
		return;
	for (i = 0; i < td->numtriggers; i++)
	{
		Trigger    *t = &td->triggers[i];
		bool		fires;

		/* Foreign keys are checked by triggers that Postgres made: a later part checks them. */
		if (t->tgisinternal || t->tgenabled == TRIGGER_DISABLED)
			continue;
		fires = (op == CMD_INSERT && TRIGGER_FOR_INSERT(t->tgtype)) ||
			(op == CMD_UPDATE && TRIGGER_FOR_UPDATE(t->tgtype)) ||
			(op == CMD_DELETE && TRIGGER_FOR_DELETE(t->tgtype));
		if (fires)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("duckpg: trigger \"%s\" on compat table \"%s\" cannot run yet",
							t->tgname, RelationGetRelationName(rel))));
	}
}

/* ---------------------------------------------------------------- batches */

typedef struct Batch
{
	StringInfoData sql;
	int			prefix;			/* length of the text before the first row */
	int			rows;
	bool		delete;
} Batch;

static void
batch_init_insert(Batch *b, Relation rel)
{
	TupleDesc	desc = RelationGetDescr(rel);
	bool		first = true;
	int			i;

	initStringInfo(&b->sql);
	appendStringInfo(&b->sql, "INSERT INTO \"r%u\" (", RelationGetRelid(rel));
	for (i = 0; i < desc->natts; i++)
	{
		if (TupleDescAttr(desc, i)->attisdropped)
			continue;
		appendStringInfo(&b->sql, "%s\"a%d\"", first ? "" : ", ", i + 1);
		first = false;
	}
	if (first)
		appendStringInfoString(&b->sql, "_duckpg_empty");
	appendStringInfoString(&b->sql, ") VALUES ");
	b->prefix = b->sql.len;
	b->rows = 0;
	b->delete = false;
}

static void
batch_init_delete(Batch *b, Relation rel)
{
	initStringInfo(&b->sql);
	appendStringInfo(&b->sql, "DELETE FROM \"r%u\" WHERE rowid IN (", RelationGetRelid(rel));
	b->prefix = b->sql.len;
	b->rows = 0;
	b->delete = true;
}

static void
batch_flush(Batch *b)
{
	if (b->rows == 0)
		return;
	if (b->delete)
		appendStringInfoChar(&b->sql, ')');
	(void) duckpg_conn_exec(duckpg_session(), b->sql.data);
	b->sql.len = b->prefix;
	b->sql.data[b->prefix] = '\0';
	b->rows = 0;
}

static void
batch_add_row(Batch *b, TupleDesc desc, Datum *values, bool *isnull)
{
	bool		first = true;
	int			i;

	appendStringInfoString(&b->sql, b->rows ? ", (" : "(");
	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);

		if (att->attisdropped)
			continue;
		appendStringInfo(&b->sql, "%s%s", first ? "" : ", ", duckpg_value_sql(att, values[i], isnull[i]));
		first = false;
	}
	if (first)
		appendStringInfoString(&b->sql, "NULL");
	appendStringInfoChar(&b->sql, ')');
	if (++b->rows >= BATCH_ROWS || b->sql.len >= BATCH_BYTES)
		batch_flush(b);
}

static void
batch_add_rowid(Batch *b, int64 rowid)
{
	appendStringInfo(&b->sql, "%s" INT64_FORMAT, b->rows ? ", " : "", rowid);
	if (++b->rows >= BATCH_ROWS)
		batch_flush(b);
}

/* ---------------------------------------------------------------- rowid sets */

static HTAB *
rowid_set(MemoryContext cxt)
{
	HASHCTL		ctl;

	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(int64);
	ctl.hcxt = cxt;
	return hash_create("duckpg rowids", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

/* Adds `rowid`; false when it was there already. */
static bool
rowid_add(HTAB *set, int64 rowid)
{
	bool		found;

	(void) hash_search(set, &rowid, HASH_ENTER, &found);
	return !found;
}

static bool
rowid_has(HTAB *set, int64 rowid)
{
	return hash_search(set, &rowid, HASH_FIND, NULL) != NULL;
}

/* ---------------------------------------------------------------- the DuckModify node */

typedef struct Arbiter
{
	Relation	index;
	IndexInfo  *info;
	ExprState  *pred;
	FmgrInfo   *eq;				/* equality of each key column */
} Arbiter;

typedef struct DuckModifyState
{
	CustomScanState css;
	ModifyTable *mt;
	CmdType		op;
	Index		rti;
	Relation	rel;
	ResultRelInfo *rri;
	PlanState  *child;
	PlanState  *target;			/* the DuckScan of the rows to change (UPDATE, DELETE) */
	Bitmapset  *keycols;		/* columns a foreign key may point to (offset as in pull_varattnos) */
	AttrNumber	ctid_attno;
	List	   *update_cols;
	Bitmapset  *generated;		/* stored generated columns */
	ProjectionInfo *returning;
	TupleTableSlot *ret_slot;
	TupleTableSlot *new_slot;
	TupleTableSlot *old_slot;
	Batch		batch;
	bool		batching;
	HTAB	   *changed;		/* rowids changed by this statement */
	bool		done;
	/* ON CONFLICT */
	List	   *arbiters;
	DuckpgReader reader;		/* every column and the rowid */
	TupleTableSlot *existing;
	ProjectionInfo *oc_proj;
	TupleTableSlot *oc_slot;
	ExprState  *oc_where;
	int64		first_new_rowid;	/* rowids from here on were inserted by this statement */
	char	  **existing_raw;	/* the row in s->existing as DuckDB gave it */
} DuckModifyState;

static Node *dmod_create_state(CustomScan *cscan);
static void dmod_begin(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *dmod_exec(CustomScanState *node);
static void dmod_end(CustomScanState *node);
static void dmod_rescan(CustomScanState *node);
static void dmod_explain(CustomScanState *node, List *ancestors, ExplainState *es);

static const CustomScanMethods dmod_plan_methods = {
	.CustomName = "DuckModify",
	.CreateCustomScanState = dmod_create_state,
};

static const CustomExecMethods dmod_exec_methods = {
	.CustomName = "DuckModify",
	.BeginCustomScan = dmod_begin,
	.ExecCustomScan = dmod_exec,
	.EndCustomScan = dmod_end,
	.ReScanCustomScan = dmod_rescan,
	.ExplainCustomScan = dmod_explain,
};

static Plan *
rewrite(Plan *plan, List *rtable)
{
	ModifyTable *mt;
	CustomScan *cs;
	RangeTblEntry *rte;
	List	   *scan_tlist = NIL;
	List	   *tlist = NIL;
	ListCell   *lc;
	bool		any = false;
	int			i = 0;

	if (plan == NULL || !IsA(plan, ModifyTable))
		return plan;
	mt = (ModifyTable *) plan;
	foreach(lc, mt->resultRelations)
	{
		rte = rt_fetch(lfirst_int(lc), rtable);
		if (rte->rtekind == RTE_RELATION && duckpg_is_compat_relation(rte->relid))
			any = true;
	}
	if (!any)
		return plan;
	rte = rt_fetch(linitial_int(mt->resultRelations), rtable);
	if (list_length(mt->resultRelations) != 1 || mt->operation == CMD_MERGE)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("duckpg: %s on compat table \"%s\" is not supported",
						mt->operation == CMD_MERGE ? "MERGE" : "a write through table inheritance",
						get_rel_name(rte->relid))));
	if (mt->withCheckOptionLists != NIL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("duckpg: WITH CHECK OPTION and row level security on compat table \"%s\" are not supported",
						get_rel_name(rte->relid))));

	/* The node's output is what RETURNING computes; DuckModify computes it itself. */
	foreach(lc, mt->plan.targetlist)
	{
		TargetEntry *te = lfirst(lc);
		Oid			type = exprType((Node *) te->expr);
		int32		typmod = exprTypmod((Node *) te->expr);
		Oid			coll = exprCollation((Node *) te->expr);

		i++;
		scan_tlist = lappend(scan_tlist,
							 makeTargetEntry((Expr *) makeNullConst(type, typmod, coll), i, te->resname, false));
		tlist = lappend(tlist,
						makeTargetEntry((Expr *) makeVar(INDEX_VAR, i, type, typmod, coll, 0), i, te->resname, false));
	}

	cs = makeNode(CustomScan);
	cs->scan.scanrelid = 0;
	cs->scan.plan.targetlist = tlist;
	cs->scan.plan.lefttree = mt->plan.lefttree;
	cs->scan.plan.startup_cost = mt->plan.startup_cost;
	cs->scan.plan.total_cost = mt->plan.total_cost;
	cs->scan.plan.plan_rows = mt->plan.plan_rows;
	cs->scan.plan.plan_width = mt->plan.plan_width;
	cs->scan.plan.parallel_safe = mt->plan.parallel_safe;
	/* Subqueries computed once (InitPlans) hang on the node that the write was. */
	cs->scan.plan.initPlan = mt->plan.initPlan;
	cs->scan.plan.extParam = mt->plan.extParam;
	cs->scan.plan.allParam = mt->plan.allParam;
	mt->plan.initPlan = NIL;
	cs->custom_scan_tlist = scan_tlist;
	mt->plan.lefttree = NULL;
	cs->custom_private = list_make1(mt);
	cs->methods = &dmod_plan_methods;
	return (Plan *) cs;
}

void
duckpg_modify_plan(PlannedStmt *stmt)
{
	ListCell   *lc;

	stmt->planTree = rewrite(stmt->planTree, stmt->rtable);
	foreach(lc, stmt->subplans)
		lfirst(lc) = rewrite(lfirst(lc), stmt->rtable);
}

static Node *
dmod_create_state(CustomScan *cscan)
{
	DuckModifyState *s = (DuckModifyState *) newNode(sizeof(DuckModifyState), T_CustomScanState);

	s->css.methods = &dmod_exec_methods;
	s->mt = linitial(cscan->custom_private);
	return (Node *) s;
}

static void
init_arbiters(DuckModifyState *s, EState *estate)
{
	List	   *oids = s->mt->arbiterIndexes;
	ListCell   *lc;

	/* Without a conflict target, DO NOTHING checks every unique index. */
	if (oids == NIL)
	{
		List	   *all = RelationGetIndexList(s->rel);

		foreach(lc, all)
		{
			Relation	ind = index_open(lfirst_oid(lc), AccessShareLock);

			if (ind->rd_index->indisunique && ind->rd_index->indimmediate)
				oids = lappend_oid(oids, lfirst_oid(lc));
			index_close(ind, AccessShareLock);
		}
	}
	foreach(lc, oids)
	{
		Arbiter    *a = palloc0(sizeof(Arbiter));
		int			k;

		a->index = index_open(lfirst_oid(lc), RowExclusiveLock);
		a->info = BuildIndexInfo(a->index);
		if (a->info->ii_ExclusionOps != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("duckpg: ON CONFLICT on exclusion constraint \"%s\" is not supported",
							RelationGetRelationName(a->index))));
		if (a->info->ii_Predicate != NIL)
			a->pred = ExecPrepareQual(a->info->ii_Predicate, estate);
		a->eq = palloc0(sizeof(FmgrInfo) * a->info->ii_NumIndexKeyAttrs);
		for (k = 0; k < a->info->ii_NumIndexKeyAttrs; k++)
		{
			Oid			opcintype = a->index->rd_opcintype[k];
			Oid			op = get_opfamily_member(a->index->rd_opfamily[k], opcintype, opcintype, BTEqualStrategyNumber);

			if (!OidIsValid(op))
				elog(ERROR, "duckpg: no equality operator for column %d of index \"%s\"", k + 1,
					 RelationGetRelationName(a->index));
			fmgr_info(get_opcode(op), &a->eq[k]);
		}
		s->arbiters = lappend(s->arbiters, a);
	}
}

static void
dmod_begin(CustomScanState *node, EState *estate, int eflags)
{
	DuckModifyState *s = (DuckModifyState *) node;
	ModifyTable *mt = s->mt;
	Plan	   *subplan = node->ss.ps.plan->lefttree;
	TupleDesc	desc;
	int			i;

	s->op = mt->operation;
	s->rti = linitial_int(mt->resultRelations);
	s->rel = ExecGetRangeTableRelation(estate, s->rti);
	desc = RelationGetDescr(s->rel);
	check_triggers(s->rel, s->op);
	if (!(eflags & EXEC_FLAG_EXPLAIN_ONLY))
		duckpg_note_write(RelationGetRelid(s->rel));
	s->rri = makeNode(ResultRelInfo);
	InitResultRelInfo(s->rri, s->rel, s->rti, NULL, estate->es_instrument);

	s->child = ExecInitNode(subplan, estate, eflags);
	node->ss.ps.lefttree = s->child;

	s->new_slot = ExecInitExtraTupleSlot(estate, desc, &TTSOpsVirtual);
	s->old_slot = ExecInitExtraTupleSlot(estate, desc, &TTSOpsVirtual);
	if (desc->constr && desc->constr->has_generated_stored)
		for (i = 0; i < desc->natts; i++)
			if (TupleDescAttr(desc, i)->attgenerated == ATTRIBUTE_GENERATED_STORED)
				s->generated = bms_add_member(s->generated, i + 1);

	if (s->op == CMD_UPDATE || s->op == CMD_DELETE)
	{
		s->ctid_attno = ExecFindJunkAttributeInTlist(subplan->targetlist, "ctid");
		if (!AttributeNumberIsValid(s->ctid_attno))
			elog(ERROR, "duckpg: the plan of a write to a compat table has no row identity");
		s->target = duckpg_find_target_scan(s->child);
	}
	if (s->op == CMD_UPDATE)
		s->update_cols = linitial(mt->updateColnosLists);
	if (s->op == CMD_UPDATE || s->op == CMD_INSERT)
		s->keycols = RelationGetIndexAttrBitmap(s->rel, INDEX_ATTR_BITMAP_KEY);
	s->changed = rowid_set(CurrentMemoryContext);

	if (mt->returningLists != NIL)
	{
		List	   *rlist = linitial(mt->returningLists);

		s->ret_slot = ExecInitExtraTupleSlot(estate, ExecTypeFromTL(rlist), &TTSOpsVirtual);
		s->returning = ExecBuildProjectionInfo(rlist, node->ss.ps.ps_ExprContext, s->ret_slot, &node->ss.ps, desc);
	}

	if (s->op == CMD_INSERT && mt->onConflictAction != ONCONFLICT_NONE)
	{
		init_arbiters(s, estate);
		duckpg_reader_init(&s->reader, desc, NIL, true);
		s->existing = ExecInitExtraTupleSlot(estate, desc, &TTSOpsVirtual);
		if (mt->onConflictAction == ONCONFLICT_UPDATE)
		{
			DuckpgResult *r;

			s->oc_slot = ExecInitExtraTupleSlot(estate, desc, &TTSOpsVirtual);
			s->oc_proj = ExecBuildUpdateProjection(mt->onConflictSet, true, mt->onConflictCols, desc,
												   node->ss.ps.ps_ExprContext, s->oc_slot, &node->ss.ps);
			if (mt->onConflictWhere)
				s->oc_where = ExecInitQual((List *) mt->onConflictWhere, &node->ss.ps);
			/* Rows that this statement inserts get rowids above every rowid there is now. */
			if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
				goto done;
			r = duckpg_conn_exec(duckpg_session(), psprintf("SELECT max(rowid) FROM \"r%u\"", RelationGetRelid(s->rel)));
			s->first_new_rowid = (r->rows && ((char **) linitial(r->rows))[0])
				? strtoll(((char **) linitial(r->rows))[0], NULL, 10) + 1 : 0;
		}
	}
	else if (s->op == CMD_INSERT)
	{
		batch_init_insert(&s->batch, s->rel);
		s->batching = true;
	}
	if (s->op == CMD_DELETE)
	{
		batch_init_delete(&s->batch, s->rel);
		s->batching = true;
	}

done:
	/* A write in WITH that nobody reads to the end still runs to the end, as in Postgres. */
	if (!mt->canSetTag)
		estate->es_auxmodifytables = lcons(node, estate->es_auxmodifytables);
}

/* The new row of an INSERT: the plan's columns are the table's, in order. */
static void
insert_row(DuckModifyState *s, TupleTableSlot *plan_slot)
{
	TupleDesc	desc = RelationGetDescr(s->rel);
	int			i;

	slot_getallattrs(plan_slot);
	ExecClearTuple(s->new_slot);
	for (i = 0; i < desc->natts; i++)
	{
		s->new_slot->tts_values[i] = plan_slot->tts_values[i];
		s->new_slot->tts_isnull[i] = plan_slot->tts_isnull[i];
	}
	ExecStoreVirtualTuple(s->new_slot);
}

static void
complete_and_check(DuckModifyState *s, EState *estate, TupleTableSlot *slot, CmdType op)
{
	TupleDesc	desc = RelationGetDescr(s->rel);

	if (s->generated)
		ExecComputeStoredGenerated(s->rri, estate, slot, op);
	if (desc->constr)
		ExecConstraints(s->rri, slot, estate);
	slot_getallattrs(slot);
}

static bool
pushable_key_type(Oid t)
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

/* Fills s->existing with a row that conflicts with s->new_slot in an arbiter index. */
static bool
find_conflict(DuckModifyState *s, EState *estate, int64 *rowid)
{
	TupleDesc	desc = RelationGetDescr(s->rel);
	ExprContext *econtext = GetPerTupleExprContext(estate);
	ListCell   *lc;

	foreach(lc, s->arbiters)
	{
		Arbiter    *a = lfirst(lc);
		IndexInfo  *ii = a->info;
		Datum		key[INDEX_MAX_KEYS];
		bool		keynull[INDEX_MAX_KEYS];
		Datum		other[INDEX_MAX_KEYS];
		bool		othernull[INDEX_MAX_KEYS];
		StringInfoData where;
		DuckpgResult *r;
		ListCell   *rc;
		bool		skip = false;
		int			k;

		econtext->ecxt_scantuple = s->new_slot;
		if (a->pred && !ExecQual(a->pred, econtext))
			continue;
		FormIndexDatum(ii, s->new_slot, estate, key, keynull);
		initStringInfo(&where);
		appendStringInfoString(&where, "true");
		for (k = 0; k < ii->ii_NumIndexKeyAttrs; k++)
		{
			AttrNumber	attno = ii->ii_IndexAttrNumbers[k];

			if (keynull[k] && !ii->ii_NullsNotDistinct)
				skip = true;
			if (attno <= 0)
				continue;
			if (keynull[k])
				appendStringInfo(&where, " AND \"a%d\" IS NULL", attno);
			else if (pushable_key_type(TupleDescAttr(desc, attno - 1)->atttypid))
				appendStringInfo(&where, " AND \"a%d\" = %s", attno,
								 duckpg_value_sql(TupleDescAttr(desc, attno - 1), key[k], false));
		}
		if (skip)
			continue;
		r = duckpg_conn_exec(duckpg_session(), psprintf("SELECT %s FROM \"r%u\" WHERE %s", s->reader.select_list,
														RelationGetRelid(s->rel), where.data));
		foreach(rc, r->rows)
		{
			bool		same = true;

			ExecClearTuple(s->existing);
			duckpg_reader_values(&s->reader, lfirst(rc), s->existing->tts_values, s->existing->tts_isnull,
								 desc->natts, rowid);
			ExecStoreVirtualTuple(s->existing);
			econtext->ecxt_scantuple = s->existing;
			if (a->pred && !ExecQual(a->pred, econtext))
				continue;
			FormIndexDatum(ii, s->existing, estate, other, othernull);
			for (k = 0; k < ii->ii_NumIndexKeyAttrs && same; k++)
			{
				if (keynull[k] || othernull[k])
					same = keynull[k] && othernull[k];
				else
					same = DatumGetBool(FunctionCall2Coll(&a->eq[k], a->index->rd_indcollation[k], key[k], other[k]));
			}
			if (same)
			{
				s->existing_raw = lfirst(rc);
				return true;
			}
		}
	}
	return false;
}

/* UPDATE of the row `rowid` to s->new_slot: the columns in `cols` and the generated ones. */
static void
update_row(DuckModifyState *s, int64 rowid, List *cols)
{
	TupleDesc	desc = RelationGetDescr(s->rel);
	StringInfoData sql;
	Bitmapset  *set = bms_copy(s->generated);
	ListCell   *lc;
	int			attno = -1;
	bool		first = true;

	foreach(lc, cols)
		set = bms_add_member(set, lfirst_int(lc));
	if (bms_is_empty(set))
		return;
	initStringInfo(&sql);
	appendStringInfo(&sql, "UPDATE \"r%u\" SET ", RelationGetRelid(s->rel));
	while ((attno = bms_next_member(set, attno)) >= 0)
	{
		appendStringInfo(&sql, "%s\"a%d\" = %s", first ? "" : ", ", attno,
						 duckpg_value_sql(TupleDescAttr(desc, attno - 1), s->new_slot->tts_values[attno - 1],
								   s->new_slot->tts_isnull[attno - 1]));
		first = false;
	}
	appendStringInfo(&sql, " WHERE rowid = " INT64_FORMAT, rowid);
	(void) duckpg_conn_exec(duckpg_session(), sql.data);
}

/*
 * Locks the row an UPDATE changes: FOR UPDATE when a column that a foreign key may point to
 * gets another value, FOR NO KEY UPDATE otherwise (as heap_update decides).
 */
static void
lock_updated_row(DuckModifyState *s, char **raw, int64 rowid)
{
	TupleDesc	desc = RelationGetDescr(s->rel);
	int			mode = LockTupleNoKeyExclusive;
	int			k = -1;

	while ((k = bms_next_member(s->keycols, k)) >= 0)
	{
		AttrNumber	attno = k + FirstLowInvalidHeapAttributeNumber;
		Form_pg_attribute att;

		if (attno <= 0)
			continue;
		att = TupleDescAttr(desc, attno - 1);
		if (s->old_slot->tts_isnull[attno - 1] != s->new_slot->tts_isnull[attno - 1] ||
			(!s->new_slot->tts_isnull[attno - 1] &&
			 !datum_image_eq(s->old_slot->tts_values[attno - 1], s->new_slot->tts_values[attno - 1],
							 att->attbyval, att->attlen)))
			mode = LockTupleExclusive;
	}
	duckpg_lock_changed_row(s->rel, mode, duckpg_target_reader(s->target), raw, s->old_slot->tts_values,
							s->old_slot->tts_isnull, rowid);
	if (mode == LockTupleExclusive)
		duckpg_note_row_written(RelationGetRelid(s->rel),
								duckpg_row_key(s->rel, s->new_slot->tts_values, s->new_slot->tts_isnull, rowid));
}

/* Handles one INSERT row with ON CONFLICT; false when nothing was written. */
static bool
insert_on_conflict(DuckModifyState *s, EState *estate, TupleTableSlot *plan_slot)
{
	ExprContext *econtext = s->css.ss.ps.ps_ExprContext;
	TupleDesc	desc = RelationGetDescr(s->rel);
	int64		rowid;

	if (!find_conflict(s, estate, &rowid))
	{
		Batch		one;

		batch_init_insert(&one, s->rel);
		batch_add_row(&one, desc, s->new_slot->tts_values, s->new_slot->tts_isnull);
		batch_flush(&one);
		return true;
	}
	if (s->mt->onConflictAction == ONCONFLICT_NOTHING)
		return false;

	if (rowid >= s->first_new_rowid || rowid_has(s->changed, rowid))
		ereport(ERROR,
				(errcode(ERRCODE_CARDINALITY_VIOLATION),
				 errmsg("ON CONFLICT DO UPDATE command cannot affect row a second time"),
				 errhint("Ensure that no rows proposed for insertion within the same command have duplicate constrained values.")));
	/* The existing row is locked before anything is computed from it, as in Postgres. */
	{
		ListCell   *lc;
		int			mode = LockTupleNoKeyExclusive;

		foreach(lc, s->mt->onConflictCols)
			if (bms_is_member(lfirst_int(lc) - FirstLowInvalidHeapAttributeNumber, s->keycols))
				mode = LockTupleExclusive;
		duckpg_lock_changed_row(s->rel, mode, &s->reader, s->existing_raw, s->existing->tts_values,
								s->existing->tts_isnull, rowid);
	}
	econtext->ecxt_scantuple = s->existing;
	econtext->ecxt_innertuple = s->new_slot;
	econtext->ecxt_outertuple = NULL;
	if (s->oc_where && !ExecQual(s->oc_where, econtext))
		return false;
	ExecProject(s->oc_proj);
	slot_getallattrs(s->oc_slot);
	ExecClearTuple(s->new_slot);
	memcpy(s->new_slot->tts_values, s->oc_slot->tts_values, sizeof(Datum) * desc->natts);
	memcpy(s->new_slot->tts_isnull, s->oc_slot->tts_isnull, sizeof(bool) * desc->natts);
	ExecStoreVirtualTuple(s->new_slot);
	complete_and_check(s, estate, s->new_slot, CMD_UPDATE);
	(void) rowid_add(s->changed, rowid);
	update_row(s, rowid, s->mt->onConflictCols);
	return true;
}

static TupleTableSlot *
dmod_exec(CustomScanState *node)
{
	DuckModifyState *s = (DuckModifyState *) node;
	EState	   *estate = node->ss.ps.state;
	TupleDesc	desc = RelationGetDescr(s->rel);

	if (s->done)
		return NULL;
	for (;;)
	{
		TupleTableSlot *plan_slot;
		TupleTableSlot *ret_row = NULL;
		bool		written = false;

		CHECK_FOR_INTERRUPTS();
		ResetPerTupleExprContext(estate);
		ResetExprContext(node->ss.ps.ps_ExprContext);
		plan_slot = ExecProcNode(s->child);
		if (TupIsNull(plan_slot))
		{
			if (s->batching)
				batch_flush(&s->batch);
			s->done = true;
			return NULL;
		}

		if (s->op == CMD_INSERT)
		{
			insert_row(s, plan_slot);
			complete_and_check(s, estate, s->new_slot, CMD_INSERT);
			if (s->arbiters != NIL || s->mt->onConflictAction != ONCONFLICT_NONE)
				written = insert_on_conflict(s, estate, plan_slot);
			else
			{
				batch_add_row(&s->batch, desc, s->new_slot->tts_values, s->new_slot->tts_isnull);
				written = true;
			}
			ret_row = s->new_slot;
		}
		else
		{
			bool		isnull;
			Datum		d = ExecGetJunkAttribute(plan_slot, s->ctid_attno, &isnull);
			int64		rowid;
			char	  **raw;

			if (isnull)
				elog(ERROR, "duckpg: a row to change has no row identity");
			if (s->target == NULL)
				elog(ERROR, "duckpg: the rows to change were not read from DuckDB");
			ExecClearTuple(s->old_slot);
			raw = duckpg_target_row(s->target, DatumGetItemPointer(d), s->old_slot->tts_values,
									s->old_slot->tts_isnull, desc->natts, &rowid);
			ExecStoreVirtualTuple(s->old_slot);
			/* A row that the plan gives twice (a join with two matches) changes once. */
			if (rowid_add(s->changed, rowid))
			{
				if (s->op == CMD_DELETE)
				{
					duckpg_lock_changed_row(s->rel, LockTupleExclusive, duckpg_target_reader(s->target), raw,
											s->old_slot->tts_values, s->old_slot->tts_isnull, rowid);
					batch_add_rowid(&s->batch, rowid);
					ret_row = s->old_slot;
				}
				else
				{
					ListCell   *lc;
					int			i = 0;

					slot_getallattrs(plan_slot);
					ExecClearTuple(s->new_slot);
					memcpy(s->new_slot->tts_values, s->old_slot->tts_values, sizeof(Datum) * desc->natts);
					memcpy(s->new_slot->tts_isnull, s->old_slot->tts_isnull, sizeof(bool) * desc->natts);
					foreach(lc, s->update_cols)
					{
						AttrNumber	attno = lfirst_int(lc);

						s->new_slot->tts_values[attno - 1] = plan_slot->tts_values[i];
						s->new_slot->tts_isnull[attno - 1] = plan_slot->tts_isnull[i];
						i++;
					}
					ExecStoreVirtualTuple(s->new_slot);
					complete_and_check(s, estate, s->new_slot, CMD_UPDATE);
					lock_updated_row(s, raw, rowid);
					update_row(s, rowid, s->update_cols);
					ret_row = s->new_slot;
				}
				written = true;
			}
		}

		if (!written)
			continue;
		if (s->mt->canSetTag)
			estate->es_processed++;
		if (s->returning)
		{
			ExprContext *econtext = s->returning->pi_exprContext;

			econtext->ecxt_scantuple = ret_row;
			econtext->ecxt_outertuple = plan_slot;
			econtext->ecxt_innertuple = NULL;
			return ExecProject(s->returning);
		}
	}
}

static void
dmod_end(CustomScanState *node)
{
	DuckModifyState *s = (DuckModifyState *) node;
	ListCell   *lc;

	foreach(lc, s->arbiters)
		index_close(((Arbiter *) lfirst(lc))->index, NoLock);
	ExecEndNode(s->child);
}

static void
dmod_rescan(CustomScanState *node)
{
	elog(ERROR, "duckpg: a write to a compat table cannot be run again");
}

static void
dmod_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	DuckModifyState *s = (DuckModifyState *) node;
	const char *op = s->mt->operation == CMD_INSERT ? "INSERT" : s->mt->operation == CMD_UPDATE ? "UPDATE" : "DELETE";

	ExplainPropertyText("Operation", op, es);
	if (s->rel)
		ExplainPropertyText("Table", RelationGetRelationName(s->rel), es);
}

/* ---------------------------------------------------------------- COPY FROM */

bool
duckpg_copy_from(ParseState *pstate, CopyStmt *stmt, uint64 *processed)
{
	Relation	rel;
	ParseNamespaceItem *nsitem;
	RTEPermissionInfo *perminfo;
	TupleDesc	desc;
	List	   *attnums;
	ListCell   *lc;
	EState	   *estate;
	ResultRelInfo *rri;
	CopyFromState cstate;
	TupleTableSlot *slot;
	ExprContext *econtext;
	Batch		batch;
	ErrorContextCallback errcallback;
	Bitmapset  *generated = NULL;
	uint64		n = 0;
	Oid			relid;
	int			i;

	if (!stmt->is_from || stmt->relation == NULL)
		return false;
	relid = RangeVarGetRelid(stmt->relation, NoLock, true);
	if (!OidIsValid(relid) || !duckpg_is_compat_relation(relid))
		return false;
	if (stmt->filename != NULL || stmt->is_program)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("duckpg: COPY FROM a file or a program into compat table \"%s\" is not supported; use COPY FROM STDIN",
						stmt->relation->relname)));
	if (stmt->whereClause != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("duckpg: COPY FROM ... WHERE into compat table \"%s\" is not supported",
						stmt->relation->relname)));

	rel = table_openrv(stmt->relation, RowExclusiveLock);
	desc = RelationGetDescr(rel);
	check_triggers(rel, CMD_INSERT);
	duckpg_note_write(RelationGetRelid(rel));
	nsitem = addRangeTableEntryForRelation(pstate, rel, RowExclusiveLock, NULL, false, false);
	perminfo = nsitem->p_perminfo;
	perminfo->requiredPerms = ACL_INSERT;
	attnums = CopyGetAttnums(desc, rel, stmt->attlist);
	foreach(lc, attnums)
		perminfo->insertedCols = bms_add_member(perminfo->insertedCols,
												lfirst_int(lc) - FirstLowInvalidHeapAttributeNumber);
	ExecCheckPermissions(pstate->p_rtable, list_make1(perminfo), true);

	estate = CreateExecutorState();
	ExecInitRangeTable(estate, pstate->p_rtable, pstate->p_rteperminfos);
	rri = makeNode(ResultRelInfo);
	InitResultRelInfo(rri, rel, 1, NULL, 0);
	slot = ExecInitExtraTupleSlot(estate, desc, &TTSOpsVirtual);
	econtext = GetPerTupleExprContext(estate);
	if (desc->constr && desc->constr->has_generated_stored)
		for (i = 0; i < desc->natts; i++)
			if (TupleDescAttr(desc, i)->attgenerated == ATTRIBUTE_GENERATED_STORED)
				generated = bms_add_member(generated, i + 1);

	cstate = BeginCopyFrom(pstate, rel, NULL, NULL, false, NULL, stmt->attlist, stmt->options);
	batch_init_insert(&batch, rel);
	/* Errors name the line of the input, as in Postgres. */
	errcallback.callback = CopyFromErrorCallback;
	errcallback.arg = (void *) cstate;
	errcallback.previous = error_context_stack;
	error_context_stack = &errcallback;
	for (;;)
	{
		CHECK_FOR_INTERRUPTS();
		ResetPerTupleExprContext(estate);
		ExecClearTuple(slot);
		if (!NextCopyFrom(cstate, econtext, slot->tts_values, slot->tts_isnull))
			break;
		ExecStoreVirtualTuple(slot);
		if (generated)
			ExecComputeStoredGenerated(rri, estate, slot, CMD_INSERT);
		if (desc->constr)
			ExecConstraints(rri, slot, estate);
		slot_getallattrs(slot);
		batch_add_row(&batch, desc, slot->tts_values, slot->tts_isnull);
		n++;
	}
	error_context_stack = errcallback.previous;
	batch_flush(&batch);
	EndCopyFrom(cstate);
	ExecResetTupleTable(estate->es_tupleTable, false);
	FreeExecutorState(estate);
	table_close(rel, NoLock);
	*processed = n;
	return true;
}

/* ---------------------------------------------------------------- TRUNCATE */

List *
duckpg_truncate_targets(TruncateStmt *stmt)
{
	List	   *relids = NIL;
	List	   *result = NIL;
	ListCell   *lc;

	foreach(lc, stmt->relations)
	{
		RangeVar   *rv = lfirst(lc);
		Oid			relid = RangeVarGetRelid(rv, NoLock, true);

		if (!OidIsValid(relid))
			continue;
		if (rv->inh)
			relids = list_concat_unique_oid(relids, find_all_inheritors(relid, NoLock, NULL));
		else
			relids = list_append_unique_oid(relids, relid);
	}
	if (stmt->behavior == DROP_CASCADE)
	{
		for (;;)
		{
			List	   *more = heap_truncate_find_FKs(relids);
			int			before = list_length(relids);

			relids = list_concat_unique_oid(relids, more);
			if (list_length(relids) == before)
				break;
		}
	}
	foreach(lc, relids)
		if (duckpg_is_compat_relation(lfirst_oid(lc)))
			result = lappend_oid(result, lfirst_oid(lc));
	return result;
}

void
duckpg_truncate(List *relids)
{
	ListCell   *lc;

	foreach(lc, relids)
	{
		(void) duckpg_conn_exec(duckpg_session(), psprintf("DELETE FROM \"r%u\"", lfirst_oid(lc)));
		duckpg_note_write(lfirst_oid(lc));
	}
}

/* ---------------------------------------------------------------- ADD COLUMN */

/*
 * After ALTER TABLE ... ADD COLUMN, Postgres gives the rows it has the column's default. A
 * value computed once (the column's "missing" value) is given when the column is added
 * (schema.c); this gives the rows a volatile default, computed for each row, or the value
 * of a stored generated column.
 */
void
duckpg_fill_new_column(Relation rel, Form_pg_attribute att)
{
	TupleDesc	desc = RelationGetDescr(rel);
	DuckpgConn *conn = duckpg_session();
	Oid			relid = RelationGetRelid(rel);
	int			attno = att->attnum;

	if (att->atthasdef && att->attgenerated == '\0')
	{
		Node	   *def = build_column_default(rel, attno);
		DuckpgResult *r;
		EState	   *estate;
		ExprState  *es;
		ListCell   *lc;

		if (def == NULL || (desc->constr && desc->constr->missing && desc->constr->missing[attno - 1].am_present))
			return;
		r = duckpg_conn_exec(conn, psprintf("SELECT rowid FROM \"r%u\"", relid));
		if (r->rows == NIL)
			return;
		duckpg_note_write(relid);
		estate = CreateExecutorState();
		es = ExecPrepareExpr((Expr *) def, estate);
		foreach(lc, r->rows)
		{
			char	  **row = lfirst(lc);
			bool		isnull;
			Datum		v = ExecEvalExprSwitchContext(es, GetPerTupleExprContext(estate), &isnull);

			(void) duckpg_conn_exec(conn, psprintf("UPDATE \"r%u\" SET \"a%d\" = %s WHERE rowid = %s", relid, attno,
												   duckpg_value_sql(att, v, isnull), row[0]));
			ResetPerTupleExprContext(estate);
		}
		FreeExecutorState(estate);
	}
	/* A stored generated column is computed from the other columns of each row. */
	if (att->attgenerated == ATTRIBUTE_GENERATED_STORED)
	{
		DuckpgReader reader;
		DuckpgResult *r;
		EState	   *estate = CreateExecutorState();
		ResultRelInfo *rri = makeNode(ResultRelInfo);
		TupleTableSlot *slot = ExecInitExtraTupleSlot(estate, desc, &TTSOpsVirtual);
		ListCell   *lc;

		InitResultRelInfo(rri, rel, 0, NULL, 0);
		duckpg_reader_init(&reader, desc, NIL, true);
		r = duckpg_conn_exec(conn, psprintf("SELECT %s FROM \"r%u\"", reader.select_list, relid));
		if (r->rows != NIL)
			duckpg_note_write(relid);
		foreach(lc, r->rows)
		{
			int64		rowid;

			ExecClearTuple(slot);
			duckpg_reader_values(&reader, lfirst(lc), slot->tts_values, slot->tts_isnull, desc->natts, &rowid);
			ExecStoreVirtualTuple(slot);
			ExecComputeStoredGenerated(rri, estate, slot, CMD_INSERT);
			slot_getallattrs(slot);
			(void) duckpg_conn_exec(conn, psprintf("UPDATE \"r%u\" SET \"a%d\" = %s WHERE rowid = " INT64_FORMAT,
												   relid, attno,
												   duckpg_value_sql(att, slot->tts_values[attno - 1], slot->tts_isnull[attno - 1]),
												   rowid));
			ResetPerTupleExprContext(estate);
		}
		ExecResetTupleTable(estate->es_tupleTable, false);
		FreeExecutorState(estate);
	}
}

/* ---------------------------------------------------------------- setup */

void
duckpg_modify_init(void)
{
	RegisterCustomScanMethods(&dmod_plan_methods);
}
