/*
 * Reads of compat tables run in DuckDB.
 *
 * With duckpg.query on, the planner hook gives each SELECT to deparse.c. When every table
 * it reads is a compat table and everything in it has a translation, the plan becomes one
 * custom scan, "DuckQuery", that sends the DuckDB SQL to the worker of the database, on the
 * connection and in the DuckDB transaction of this Postgres transaction (schema.c), and
 * turns each value back into the Postgres type with that type's input function. Anything
 * else is planned by Postgres as usual.
 *
 * The rest of the plan Postgres made is kept where the executor and plan cache use it: the
 * range table and its permission info (privileges are checked as usual), and the relation
 * oids that invalidate a cached plan when a table changes.
 *
 * A query that DuckDB cannot run whole (a function with no translation, a table of
 * Postgres's catalog) is planned by Postgres, and each compat table it reads becomes a
 * "DuckScan": a scan that reads the columns the query needs from DuckDB, on the same
 * connection and transaction, so it sees this transaction's own rows. Postgres evaluates
 * the conditions and everything above the scan.
 *
 * Writes go to DuckDB too (modify.c), so every read of a compat table is a DuckScan or a
 * DuckQuery, whatever duckpg.query says: the Postgres table itself stays empty.
 */
#include "compat.h"

#include "commands/explain.h"
#include "executor/executor.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/planner.h"
#include "optimizer/prep.h"
#include "optimizer/restrictinfo.h"
#include "access/stratnum.h"
#include "catalog/heap.h"
#include "catalog/pg_am.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "parser/parsetree.h"
#include "access/table.h"
#include "utils/rel.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"

bool		duckpg_query_enabled = true;

static planner_hook_type prev_planner_hook = NULL;
static set_rel_pathlist_hook_type prev_set_rel_pathlist_hook = NULL;

typedef struct DuckScanState
{
	CustomScanState css;
	char	   *sql;			/* with markers for the values Postgres computes */
	int			nout;
	DuckpgColumn *cols;
	List	   *exprs;
	List	   *expr_states;
	FmgrInfo   *in_funcs;
	Oid		   *in_ioparams;
	DuckpgResult *result;
	ListCell   *next;
	bool		fetched;
	int			eflags;
	PlanState  *pg_ps;			/* Postgres's own plan, when DuckDB could not give the rows */
	int		   *pg_cols;		/* its column of each output column */
} DuckScanState;

static Node *duckq_create_state(CustomScan *cscan);
static void duckq_begin(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *duckq_exec(CustomScanState *node);
static void duckq_end(CustomScanState *node);
static void duckq_rescan(CustomScanState *node);
static void duckq_explain(CustomScanState *node, List *ancestors, ExplainState *es);

static const CustomScanMethods duckq_plan_methods = {
	.CustomName = "DuckQuery",
	.CreateCustomScanState = duckq_create_state,
};

static const CustomExecMethods duckq_exec_methods = {
	.CustomName = "DuckQuery",
	.BeginCustomScan = duckq_begin,
	.ExecCustomScan = duckq_exec,
	.EndCustomScan = duckq_end,
	.ReScanCustomScan = duckq_rescan,
	.ExplainCustomScan = duckq_explain,
};

/* ---------------------------------------------------------------- planning */

static Plan *
make_duck_plan(Plan *orig, List *tlist, char *sql, List *columns, List *exprs)
{
	CustomScan *cs = makeNode(CustomScan);
	List	   *scan_tlist = NIL;
	List	   *plan_tlist = NIL;
	List	   *colinfo = NIL;
	ListCell   *lc;
	int			i = 0;

	foreach(lc, tlist)
	{
		TargetEntry *te = lfirst(lc);
		Oid			type = exprType((Node *) te->expr);
		int32		typmod = exprTypmod((Node *) te->expr);
		Oid			coll = exprCollation((Node *) te->expr);

		if (te->resjunk)
			continue;
		i++;
		scan_tlist = lappend(scan_tlist,
							 makeTargetEntry((Expr *) makeNullConst(type, typmod, coll), i, te->resname, false));
		plan_tlist = lappend(plan_tlist,
							 makeTargetEntry((Expr *) makeVar(INDEX_VAR, i, type, typmod, coll, 0), i, te->resname, false));
	}
	foreach(lc, columns)
	{
		DuckpgColumn *c = lfirst(lc);

		colinfo = lappend_int(colinfo, (int) c->type);
		colinfo = lappend_int(colinfo, c->scale);
		colinfo = lappend_int(colinfo, c->scale_col);
	}
	cs->scan.scanrelid = 0;
	cs->scan.plan.targetlist = plan_tlist;
	cs->scan.plan.startup_cost = orig->startup_cost;
	cs->scan.plan.total_cost = orig->total_cost;
	cs->scan.plan.plan_rows = orig->plan_rows;
	cs->scan.plan.plan_width = orig->plan_width;
	cs->custom_scan_tlist = scan_tlist;
	cs->custom_private = list_make3(makeString(sql), colinfo, exprs);
	/* The plan Postgres would run: EXPLAIN shows it under DuckQuery, nothing runs it. */
	cs->custom_plans = list_make1(orig);
	cs->methods = &duckq_plan_methods;
	return (Plan *) cs;
}

static PlannedStmt *
duckpg_planner(Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams)
{
	char	   *sql = NULL;
	List	   *columns = NIL;
	List	   *exprs = NIL;
	char	   *why = NULL;
	PlannedStmt *stmt;

	if (duckpg_query_enabled && parse->commandType == CMD_SELECT && parse->utilityStmt == NULL &&
		parse->rowMarks == NIL && (cursorOptions & CURSOR_OPT_SCROLL) == 0 && !IsParallelWorker())
	{
		/* Translate before planning: the planner changes the query tree in place. */
		sql = duckpg_deparse(parse, &columns, &exprs, &why);
		if (sql == NULL && why != NULL)
			elog(DEBUG1, "duckpg: the query stays in Postgres: %s", why);
	}
	if (prev_planner_hook)
		stmt = prev_planner_hook(parse, query_string, cursorOptions, boundParams);
	else
		stmt = standard_planner(parse, query_string, cursorOptions, boundParams);
	if (sql == NULL)
	{
		ListCell   *lc;

		duckpg_modify_plan(stmt);
		duckpg_lock_plan(stmt);
		/*
		 * JIT-compiled tuple deforming trusts attnotnull, and DuckScan leaves NULL in the columns
		 * it does not read, NOT NULL ones too: a plan that reads compat tables runs without JIT.
		 */
		foreach(lc, stmt->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if (rte->rtekind == RTE_RELATION && duckpg_is_compat_relation(rte->relid))
			{
				stmt->jitFlags = 0;
				break;
			}
		}
		return stmt;
	}

	stmt->planTree = make_duck_plan(stmt->planTree, parse->targetList, sql, columns, exprs);
	stmt->parallelModeNeeded = false;
	stmt->jitFlags = 0;
	return stmt;
}

/* ---------------------------------------------------------------- execution */

static Node *
duckq_create_state(CustomScan *cscan)
{
	DuckScanState *s = (DuckScanState *) newNode(sizeof(DuckScanState), T_CustomScanState);
	List	   *colinfo = lsecond(cscan->custom_private);
	int			i;

	s->css.methods = &duckq_exec_methods;
	s->sql = strVal(linitial(cscan->custom_private));
	s->exprs = lthird(cscan->custom_private);
	s->nout = list_length(colinfo) / 3;
	s->cols = palloc0(sizeof(DuckpgColumn) * Max(s->nout, 1));
	for (i = 0; i < s->nout; i++)
	{
		s->cols[i].type = (Oid) list_nth_int(colinfo, i * 3);
		s->cols[i].scale = list_nth_int(colinfo, i * 3 + 1);
		s->cols[i].scale_col = list_nth_int(colinfo, i * 3 + 2);
	}
	return (Node *) s;
}

static void
duckq_begin(CustomScanState *node, EState *estate, int eflags)
{
	DuckScanState *s = (DuckScanState *) node;
	ListCell   *lc;
	int			i;

	s->eflags = eflags;
	/* EXPLAIN without ANALYZE shows the Postgres plan too (its subplans stay in the statement). */
	if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
		node->custom_ps = list_make1(ExecInitNode(linitial(((CustomScan *) node->ss.ps.plan)->custom_plans),
												  estate, eflags));
	s->expr_states = NIL;
	foreach(lc, s->exprs)
		s->expr_states = lappend(s->expr_states, ExecInitExpr((Expr *) lfirst(lc), &node->ss.ps));
	s->in_funcs = palloc0(sizeof(FmgrInfo) * Max(s->nout, 1));
	s->in_ioparams = palloc0(sizeof(Oid) * Max(s->nout, 1));
	for (i = 0; i < s->nout; i++)
	{
		Oid			func;

		getTypeInputInfo(s->cols[i].type, &func, &s->in_ioparams[i]);
		fmgr_info(func, &s->in_funcs[i]);
	}
}

/* The SQL with each marker replaced by the value Postgres computes now. */
static char *
bind_sql(DuckScanState *s)
{
	ExprContext *econtext = s->css.ss.ps.ps_ExprContext;
	int			n = list_length(s->exprs);
	char	  **values = palloc0(sizeof(char *) * Max(n, 1));
	char	  **scales = palloc0(sizeof(char *) * Max(n, 1));
	StringInfoData buf;
	const char *p;
	int			i;

	for (i = 0; i < n; i++)
	{
		Node	   *e = list_nth(s->exprs, i);
		bool		isnull;
		Datum		v = ExecEvalExprSwitchContext(list_nth(s->expr_states, i), econtext, &isnull);

		values[i] = duckpg_literal(exprType(e), exprTypmod(e), v, isnull);
		if (values[i] == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("duckpg: a value of type %s cannot be passed to DuckDB", format_type_be(exprType(e))),
					 errhint("SET duckpg.query = off runs the query in Postgres.")));
		scales[i] = psprintf("%d", duckpg_value_scale(exprType(e), v, isnull));
	}
	if (n == 0)
		return s->sql;
	initStringInfo(&buf);
	for (p = s->sql; *p; p++)
	{
		if (*p == '\x01' || *p == '\x02')
		{
			char		mark = *p;
			int			k = (int) strtol(p + 1, (char **) &p, 10);

			appendStringInfoString(&buf, mark == '\x01' ? values[k] : scales[k]);
			continue;			/* p is on the closing marker */
		}
		appendStringInfoChar(&buf, *p);
	}
	return buf.data;
}

/* `text` with exactly `scale` digits after the point. */
static char *
with_scale(const char *text, int scale)
{
	const char *dot = strchr(text, '.');
	size_t		intlen = dot ? (size_t) (dot - text) : strlen(text);
	const char *frac = dot ? dot + 1 : "";
	size_t		fraclen = strlen(frac);
	StringInfoData buf;
	int			i;

	if (strpbrk(text, "eE") != NULL)
		return (char *) text;
	initStringInfo(&buf);
	appendBinaryStringInfo(&buf, text, intlen);
	if (scale > 0)
	{
		appendStringInfoChar(&buf, '.');
		for (i = 0; i < scale; i++)
			appendStringInfoChar(&buf, (size_t) i < fraclen ? frac[i] : '0');
	}
	return buf.data;
}

/*
 * Whether DuckDB's error is one where Postgres gives an answer: a value that DuckDB's types
 * cannot hold, such as a numeric without a typmod with more than 18 decimals or 20 integer
 * digits (read as DECIMAL(38,18)), or a sum past DECIMAL's range. Postgres then runs its own
 * plan of the query, which reads the stored values as they are.
 */
static bool
pg_answers(const char *error)
{
	return strstr(error, "duckpg: numeric value does not fit") != NULL ||
		strncmp(error, "Conversion Error", 16) == 0 ||
		strncmp(error, "Out of Range Error", 18) == 0;
}

/* Starts Postgres's own plan of the query (the one EXPLAIN shows under DuckQuery). */
static void
start_pg_plan(DuckScanState *s)
{
	CustomScan *cs = (CustomScan *) s->css.ss.ps.plan;
	Plan	   *orig = linitial(cs->custom_plans);
	EState	   *estate = s->css.ss.ps.state;
	MemoryContext old = MemoryContextSwitchTo(estate->es_query_cxt);
	ListCell   *lc;
	int			i = 0;

	s->pg_cols = palloc0(sizeof(int) * Max(s->nout, 1));
	foreach(lc, orig->targetlist)
	{
		TargetEntry *te = lfirst(lc);

		if (!te->resjunk && i < s->nout)
			s->pg_cols[i++] = foreach_current_index(lc);
	}
	s->pg_ps = ExecInitNode(orig, estate, s->eflags & ~EXEC_FLAG_EXPLAIN_ONLY);
	s->css.custom_ps = lappend(s->css.custom_ps, s->pg_ps);
	MemoryContextSwitchTo(old);
}

static TupleTableSlot *
pg_next(DuckScanState *s, TupleTableSlot *slot)
{
	TupleTableSlot *src = ExecProcNode(s->pg_ps);
	int			i;

	ExecClearTuple(slot);
	if (TupIsNull(src))
		return slot;
	slot_getallattrs(src);
	for (i = 0; i < s->nout; i++)
	{
		slot->tts_values[i] = src->tts_values[s->pg_cols[i]];
		slot->tts_isnull[i] = src->tts_isnull[s->pg_cols[i]];
	}
	ExecStoreVirtualTuple(slot);
	ExecMaterializeSlot(slot);
	return slot;
}

static TupleTableSlot *
duckq_next(ScanState *ss)
{
	DuckScanState *s = (DuckScanState *) ss;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;
	char	  **row;
	int			i;

	if (!s->fetched)
	{
		MemoryContext old = MemoryContextSwitchTo(s->css.ss.ps.state->es_query_cxt);
		char	   *sql = bind_sql(s);
		DuckpgResult *r = duckpg_conn_query(duckpg_session(), sql);

		s->fetched = true;
		MemoryContextSwitchTo(old);
		if (r->error != NULL && pg_answers(r->error))
		{
			elog(DEBUG1, "duckpg: Postgres runs the query, DuckDB could not: %s", r->error);
			duckpg_duck_error_handled();
			start_pg_plan(s);
		}
		else
		{
			duckpg_raise_result_error(sql, r);
			s->result = r;
			s->next = list_head(r->rows);
		}
	}
	if (s->pg_ps != NULL)
		return pg_next(s, slot);
	ExecClearTuple(slot);
	if (s->next == NULL)
		return slot;
	row = lfirst(s->next);
	s->next = lnext(s->result->rows, s->next);
	for (i = 0; i < s->nout; i++)
	{
		char	   *text = row[i];

		if (text == NULL)
		{
			slot->tts_isnull[i] = true;
			slot->tts_values[i] = (Datum) 0;
			continue;
		}
		if (s->cols[i].type == NUMERICOID)
		{
			int			scale = s->cols[i].scale;

			if (s->cols[i].scale_col >= 0)
				scale = row[s->cols[i].scale_col] ? atoi(row[s->cols[i].scale_col]) : 0;
			text = with_scale(text, scale);
		}
		slot->tts_values[i] = InputFunctionCall(&s->in_funcs[i], text, s->in_ioparams[i], -1);
		slot->tts_isnull[i] = false;
	}
	return ExecStoreVirtualTuple(slot);
}

static bool
duckq_recheck(ScanState *ss, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
duckq_exec(CustomScanState *node)
{
	return ExecScan(&node->ss, duckq_next, duckq_recheck);
}

static void
duckq_end(CustomScanState *node)
{
	ListCell   *lc;

	foreach(lc, node->custom_ps)
		ExecEndNode((PlanState *) lfirst(lc));
}

static void
duckq_rescan(CustomScanState *node)
{
	DuckScanState *s = (DuckScanState *) node;

	if (s->pg_ps != NULL)
	{
		/* Once Postgres runs the query, it keeps running it. */
		if (node->ss.ps.chgParam != NULL)
			UpdateChangedParamSet(s->pg_ps, node->ss.ps.chgParam);
		ExecReScan(s->pg_ps);
		return;
	}
	s->fetched = false;
	s->result = NULL;
	s->next = NULL;
}

static void
duckq_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	DuckScanState *s = (DuckScanState *) node;
	StringInfoData buf;
	const char *p;

	initStringInfo(&buf);
	for (p = s->sql; *p; p++)
		appendStringInfoChar(&buf, *p == '\x01' ? '$' : (*p == '\x02' ? '#' : *p));
	ExplainPropertyText("DuckDB", buf.data, es);
}

/* ---------------------------------------------------------------- reading rows */

void
duckpg_reader_init(DuckpgReader *r, TupleDesc desc, List *attnos, bool rowid)
{
	StringInfoData buf;
	int			n = 0;
	int			max = attnos == NIL ? desc->natts : list_length(attnos);
	int			i;

	r->attnos = palloc0(sizeof(AttrNumber) * Max(max, 1));
	r->in_funcs = palloc0(sizeof(FmgrInfo) * Max(max, 1));
	r->ioparams = palloc0(sizeof(Oid) * Max(max, 1));
	r->typmods = palloc0(sizeof(int32) * Max(max, 1));
	r->rowid = rowid;
	initStringInfo(&buf);
	for (i = 0; i < max; i++)
	{
		AttrNumber	attno = attnos == NIL ? (AttrNumber) (i + 1) : (AttrNumber) list_nth_int(attnos, i);
		Form_pg_attribute att = TupleDescAttr(desc, attno - 1);
		Oid			func;

		if (att->attisdropped)
			continue;
		r->attnos[n] = attno;
		r->typmods[n] = att->atttypmod;
		getTypeInputInfo(att->atttypid, &func, &r->ioparams[n]);
		fmgr_info(func, &r->in_funcs[n]);
		appendStringInfo(&buf, "%s%s", n ? ", " : "",
						 duckpg_scan_column(att->atttypid, att->atttypmod, psprintf("\"a%d\"", attno)));
		n++;
	}
	if (rowid)
		appendStringInfo(&buf, "%srowid", n ? ", " : "");
	else if (n == 0)
		appendStringInfoString(&buf, "1");
	r->ncols = n;
	r->select_list = buf.data;
}

void
duckpg_reader_values(DuckpgReader *r, char **row, Datum *values, bool *isnull, int natts, int64 *rowid)
{
	int			i;

	for (i = 0; i < natts; i++)
	{
		values[i] = (Datum) 0;
		isnull[i] = true;
	}
	for (i = 0; i < r->ncols; i++)
	{
		int			k = r->attnos[i] - 1;

		if (row[i] == NULL)
			continue;
		values[k] = InputFunctionCall(&r->in_funcs[i], row[i], r->ioparams[i], r->typmods[i]);
		isnull[k] = false;
	}
	if (r->rowid && rowid != NULL)
		*rowid = row[r->ncols] ? strtoll(row[r->ncols], NULL, 10) : -1;
}

/* ---------------------------------------------------------------- DuckScan */

/* What a DuckScan reads besides the columns. */
#define DUCKS_TARGET	1		/* rows an UPDATE or DELETE changes, or FOR UPDATE locks: every column and the rowid */

typedef struct DuckRelScanState
{
	CustomScanState css;
	Oid			relid;
	int			flags;
	char	   *sql;
	DuckpgReader reader;
	DuckpgResult *result;
	ListCell   *next;
	int64		pos;			/* index of the next row in result->rows */
	List	   *push_attnos;	/* columns compared for equality with the values below */
	List	   *push_states;	/* the values (constants and query parameters) */
	DuckpgResult *snapshot;		/* the rows when the statement began (see ducks_begin) */
} DuckRelScanState;

static Plan *ducks_plan_path(PlannerInfo *root, RelOptInfo *rel, struct CustomPath *best_path,
							 List *tlist, List *clauses, List *custom_plans);
static Node *ducks_create_state(CustomScan *cscan);
static void ducks_begin(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *ducks_exec(CustomScanState *node);
static void ducks_end(CustomScanState *node);
static void ducks_rescan(CustomScanState *node);
static void ducks_explain(CustomScanState *node, List *ancestors, ExplainState *es);

static const CustomPathMethods ducks_path_methods = {
	.CustomName = "DuckScan",
	.PlanCustomPath = ducks_plan_path,
};

static const CustomScanMethods ducks_plan_methods = {
	.CustomName = "DuckScan",
	.CreateCustomScanState = ducks_create_state,
};

static const CustomExecMethods ducks_exec_methods = {
	.CustomName = "DuckScan",
	.BeginCustomScan = ducks_begin,
	.ExecCustomScan = ducks_exec,
	.EndCustomScan = ducks_end,
	.ReScanCustomScan = ducks_rescan,
	.ExplainCustomScan = ducks_explain,
};

/*
 * The rows of a compat table are in DuckDB only, so every scan of one is a DuckScan. Its row
 * identity (ctid) is the place of the row in what the scan read, which DuckModify (modify.c)
 * turns back into the DuckDB rowid of the row; tableoid is the table's oid. Other system
 * columns have no meaning there.
 */
static void
duckpg_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Index rti, RangeTblEntry *rte)
{
	CustomPath *cp;
	Path	   *seq;
	int			i;

	if (prev_set_rel_pathlist_hook)
		prev_set_rel_pathlist_hook(root, rel, rti, rte);
	if ((rel->reloptkind != RELOPT_BASEREL && rel->reloptkind != RELOPT_OTHER_MEMBER_REL) ||
		rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_RELATION || rte->inh ||
		!duckpg_is_compat_relation(rte->relid))
		return;
	if (rte->tablesample != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("duckpg: TABLESAMPLE on compat table \"%s\" is not supported", get_rel_name(rte->relid))));
	for (i = rel->min_attr; i < 0; i++)
		if (i != SelfItemPointerAttributeNumber && i != TableOidAttributeNumber &&
			!bms_is_empty(rel->attr_needed[i - rel->min_attr]))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("duckpg: system column \"%s\" of compat table \"%s\" is not supported",
							NameStr(SystemAttributeDefinition(i)->attname), get_rel_name(rte->relid))));

	seq = create_seqscan_path(root, rel, NULL, 0);
	cp = makeNode(CustomPath);
	cp->path.pathtype = T_CustomScan;
	cp->path.parent = rel;
	cp->path.pathtarget = rel->reltarget;
	cp->path.param_info = NULL;
	cp->path.parallel_aware = false;
	cp->path.parallel_safe = false;
	cp->path.parallel_workers = 0;
	cp->path.rows = rel->rows;
	cp->path.startup_cost = seq->startup_cost;
	cp->path.total_cost = seq->total_cost;
	cp->path.pathkeys = NIL;
	cp->flags = 0;
	cp->methods = &ducks_path_methods;

	rel->pathlist = NIL;
	rel->partial_pathlist = NIL;
	rel->consider_parallel = false;
	add_path(rel, &cp->path);
}

/* Types whose equality in DuckDB is the same as in Postgres (for deterministic collations). */
static int
push_family(Oid t)
{
	switch (t)
	{
		case INT2OID:
		case INT4OID:
		case INT8OID:
			return 1;
		case TEXTOID:
		case VARCHAROID:
			return 2;
		case BOOLOID:
		case UUIDOID:
		case DATEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		case NUMERICOID:
			return (int) t;
	}
	return 0;
}

/*
 * Whether `qual` is "column = value" where DuckDB can find the rows with that value: the
 * column of `relid` and the value (a constant or a parameter of the query) of types that
 * compare the same way in DuckDB, with the equality of the column type's btree family. The
 * condition still runs in Postgres; DuckDB only leaves out rows that cannot pass it.
 */
static bool
pushable_equality(Node *qual, Index relid, AttrNumber *attno, Expr **value)
{
	OpExpr	   *op;
	Node	   *l,
			   *r;
	Var		   *var;
	Oid			opclass;

	if (!IsA(qual, OpExpr) || list_length(((OpExpr *) qual)->args) != 2)
		return false;
	op = (OpExpr *) qual;
	l = linitial(op->args);
	r = lsecond(op->args);
	while (IsA(l, RelabelType))
		l = (Node *) ((RelabelType *) l)->arg;
	while (IsA(r, RelabelType))
		r = (Node *) ((RelabelType *) r)->arg;
	if (!IsA(l, Var))
	{
		Node	   *t = l;

		l = r;
		r = t;
	}
	if (!IsA(l, Var))
		return false;
	var = (Var *) l;
	if (var->varno != relid || var->varlevelsup != 0 || var->varattno <= 0)
		return false;
	if (!(IsA(r, Const) || (IsA(r, Param) && ((Param *) r)->paramkind == PARAM_EXTERN)))
		return false;
	if (push_family(var->vartype) == 0 || push_family(var->vartype) != push_family(exprType(r)))
		return false;
	/* A numeric kept as text (no typmod) would compare as text. */
	if (var->vartype == NUMERICOID && strcmp(duckpg_duck_type(var->vartype, var->vartypmod), "VARCHAR") == 0)
		return false;
	if (OidIsValid(op->inputcollid) && !get_collation_isdeterministic(op->inputcollid))
		return false;
	opclass = GetDefaultOpClass(var->vartype, BTREE_AM_OID);
	if (!OidIsValid(opclass) ||
		get_op_opfamily_strategy(op->opno, get_opclass_family(opclass)) != BTEqualStrategyNumber)
		return false;
	*attno = var->varattno;
	*value = (Expr *) r;
	return true;
}

static Plan *
ducks_plan_path(PlannerInfo *root, RelOptInfo *rel, struct CustomPath *best_path,
				List *tlist, List *clauses, List *custom_plans)
{
	CustomScan *cs = makeNode(CustomScan);
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	Bitmapset  *attrs = NULL;
	List	   *quals = extract_actual_clauses(clauses, false);
	List	   *cols = NIL;
	bool		all;
	int			flags = 0;
	int			k;

	if (rel->relid == (Index) root->parse->resultRelation &&
		(root->parse->commandType == CMD_UPDATE || root->parse->commandType == CMD_DELETE))
		flags |= DUCKS_TARGET;
	else
	{
		PlanRowMark *rc = get_plan_rowmark(root->rowMarks, rel->relid);

		/* FOR UPDATE and the like (lock.c) look at the whole row they lock. */
		if (rc != NULL && RowMarkRequiresRowShareLock(rc->markType))
			flags |= DUCKS_TARGET;
	}
	pull_varattnos((Node *) rel->reltarget->exprs, rel->relid, &attrs);
	pull_varattnos((Node *) quals, rel->relid, &attrs);
	pull_varattnos((Node *) tlist, rel->relid, &attrs);
	all = (flags & DUCKS_TARGET) || bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, attrs);
	for (k = 1; k <= rel->max_attr; k++)
		if (all || bms_is_member(k - FirstLowInvalidHeapAttributeNumber, attrs))
			cols = lappend_int(cols, k);

	cs->scan.scanrelid = rel->relid;
	cs->scan.plan.targetlist = tlist;
	cs->scan.plan.qual = quals;
	cs->custom_scan_tlist = NIL;
	{
		List	   *push_attnos = NIL;
		List	   *push_exprs = NIL;
		ListCell   *lc;

		foreach(lc, quals)
		{
			AttrNumber	attno;
			Expr	   *value;

			if (pushable_equality(lfirst(lc), rel->relid, &attno, &value))
			{
				push_attnos = lappend_int(push_attnos, attno);
				push_exprs = lappend(push_exprs, value);
			}
		}
		cs->custom_exprs = push_exprs;
		cs->custom_private = list_make4(makeInteger((int) rte->relid), cols, makeInteger(flags), push_attnos);
	}
	cs->methods = &ducks_plan_methods;
	return &cs->scan.plan;
}

static Node *
ducks_create_state(CustomScan *cscan)
{
	DuckRelScanState *s = (DuckRelScanState *) newNode(sizeof(DuckRelScanState), T_CustomScanState);

	s->css.methods = &ducks_exec_methods;
	/* A heap tuple carries the row identity (ctid) and tableoid. */
	s->css.slotOps = &TTSOpsHeapTuple;
	return (Node *) s;
}

static void
ducks_begin(CustomScanState *node, EState *estate, int eflags)
{
	DuckRelScanState *s = (DuckRelScanState *) node;
	CustomScan *cs = (CustomScan *) node->ss.ps.plan;

	s->relid = (Oid) intVal(linitial(cs->custom_private));
	s->flags = intVal(lthird(cs->custom_private));
	duckpg_reader_init(&s->reader, RelationGetDescr(node->ss.ss_currentRelation),
					   lsecond(cs->custom_private), (s->flags & DUCKS_TARGET) != 0);
	s->sql = psprintf("SELECT %s FROM \"r%u\"", s->reader.select_list, s->relid);
	s->push_attnos = list_length(cs->custom_private) > 3 ? lfourth(cs->custom_private) : NIL;
	s->push_states = ExecInitExprList(cs->custom_exprs, &node->ss.ps);
	s->snapshot = NULL;
	if (estate->es_plannedstmt != NULL && estate->es_plannedstmt->hasModifyingCTE &&
		(eflags & EXEC_FLAG_EXPLAIN_ONLY) == 0)
	{
		ListCell   *lc;

		/*
		 * A statement with a data-modifying WITH: every part of it sees the rows as they were
		 * when it began, not what the other parts write (DuckDB shows its own writes at once).
		 * Every plan node starts before any runs, so a table the statement writes is read
		 * whole now, and the scan's equality conditions, which Postgres checks too, are
		 * left to Postgres.
		 */
		foreach(lc, estate->es_plannedstmt->resultRelations)
		{
			RangeTblEntry *rte = exec_rt_fetch(lfirst_int(lc), estate);

			if (rte->relid == s->relid)
			{
				MemoryContext old = MemoryContextSwitchTo(estate->es_query_cxt);

				s->snapshot = duckpg_conn_exec(duckpg_session(), s->sql);
				MemoryContextSwitchTo(old);
				break;
			}
		}
	}
}

/* The statement that reads the rows, with the conditions DuckDB can check (see pushable_equality). */
static char *
ducks_sql(DuckRelScanState *s)
{
	ExprContext *econtext = s->css.ss.ps.ps_ExprContext;
	CustomScan *cs = (CustomScan *) s->css.ss.ps.plan;
	StringInfoData buf;
	ListCell   *la,
			   *le,
			   *lx;
	bool		first = true;

	if (s->push_attnos == NIL)
		return s->sql;
	initStringInfo(&buf);
	appendStringInfoString(&buf, s->sql);
	forthree(la, s->push_attnos, le, s->push_states, lx, cs->custom_exprs)
	{
		Expr	   *e = lfirst(lx);
		bool		isnull;
		Datum		v = ExecEvalExprSwitchContext(lfirst(le), econtext, &isnull);
		char	   *lit;

		/* Equality with NULL is never true. */
		if (isnull)
			lit = "NULL";
		else if (exprType((Node *) e) == NUMERICOID && duckpg_value_scale(NUMERICOID, v, false) > 18)
			continue;
		else if ((lit = duckpg_literal(exprType((Node *) e), exprTypmod((Node *) e), v, false)) == NULL)
			continue;
		appendStringInfo(&buf, " %s \"a%d\" = %s", first ? "WHERE" : "AND", lfirst_int(la), lit);
		first = false;
	}
	return buf.data;
}

static void
tid_of(int64 pos, ItemPointer tid)
{
	ItemPointerSet(tid, (BlockNumber) (pos >> 15), (OffsetNumber) ((pos & 0x7fff) + 1));
}

static TupleTableSlot *
ducks_next(ScanState *ss)
{
	DuckRelScanState *s = (DuckRelScanState *) ss;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;
	TupleDesc	desc = slot->tts_tupleDescriptor;
	MemoryContext old;
	Datum	   *values;
	bool	   *isnull;
	HeapTuple	tup;

	if (s->result == NULL && s->snapshot != NULL)
	{
		s->result = s->snapshot;
		s->next = list_head(s->result->rows);
		s->pos = 0;
	}
	if (s->result == NULL)
	{
		old = MemoryContextSwitchTo(s->css.ss.ps.state->es_query_cxt);
		s->result = duckpg_conn_exec(duckpg_session(), ducks_sql(s));
		s->next = list_head(s->result->rows);
		s->pos = 0;
		MemoryContextSwitchTo(old);
	}
	ExecClearTuple(slot);
	if (s->next == NULL)
		return slot;
	/* The tuple lives until the scan's next row: ExecScan resets this context before each row. */
	old = MemoryContextSwitchTo(s->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);
	values = palloc(sizeof(Datum) * Max(desc->natts, 1));
	isnull = palloc(sizeof(bool) * Max(desc->natts, 1));
	duckpg_reader_values(&s->reader, lfirst(s->next), values, isnull, desc->natts, NULL);
	tup = heap_form_tuple(desc, values, isnull);
	tid_of(s->pos, &tup->t_self);
	tup->t_tableOid = s->relid;
	MemoryContextSwitchTo(old);
	s->next = lnext(s->result->rows, s->next);
	s->pos++;
	ExecStoreHeapTuple(tup, slot, false);
	slot->tts_tableOid = s->relid;
	return slot;
}

static TupleTableSlot *
ducks_exec(CustomScanState *node)
{
	return ExecScan(&node->ss, ducks_next, duckq_recheck);
}

static void
ducks_end(CustomScanState *node)
{
}

/* The rows of this statement do not change under it, so a rescan reads them again from memory. */
static void
ducks_rescan(CustomScanState *node)
{
	DuckRelScanState *s = (DuckRelScanState *) node;

	if (s->result)
	{
		s->next = list_head(s->result->rows);
		s->pos = 0;
	}
}

static void
ducks_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	ExplainPropertyText("DuckDB", ((DuckRelScanState *) node)->sql, es);
}

typedef struct FindScan
{
	Index		rti;			/* 0: the scan of the rows an UPDATE or DELETE changes */
	PlanState  *found;
} FindScan;

static bool
find_target_walker(PlanState *ps, void *context)
{
	FindScan   *f = context;

	if (ps == NULL)
		return false;
	if (IsA(ps, CustomScanState) && ((CustomScanState *) ps)->methods == &ducks_exec_methods &&
		(((DuckRelScanState *) ps)->flags & DUCKS_TARGET) &&
		(f->rti == 0 || ((Scan *) ps->plan)->scanrelid == f->rti))
	{
		f->found = ps;
		return true;
	}
	return planstate_tree_walker(ps, find_target_walker, context);
}

PlanState *
duckpg_find_target_scan(PlanState *ps)
{
	FindScan	f = {0, NULL};

	(void) find_target_walker(ps, &f);
	return f.found;
}

PlanState *
duckpg_find_locked_scan(PlanState *ps, Index rti)
{
	FindScan	f = {rti, NULL};

	(void) find_target_walker(ps, &f);
	return f.found;
}

char	  **
duckpg_target_row(PlanState *scan, ItemPointer tid, Datum *values, bool *isnull, int natts, int64 *rowid)
{
	DuckRelScanState *s = (DuckRelScanState *) scan;
	int64		pos = ((int64) ItemPointerGetBlockNumberNoCheck(tid) << 15) + ItemPointerGetOffsetNumberNoCheck(tid) - 1;
	char	  **row;

	if (s->result == NULL || pos < 0 || pos >= list_length(s->result->rows))
		elog(ERROR, "duckpg: no row %lld in the scan of the table being changed", (long long) pos);
	row = list_nth(s->result->rows, (int) pos);
	duckpg_reader_values(&s->reader, row, values, isnull, natts, rowid);
	return row;
}

DuckpgReader *
duckpg_target_reader(PlanState *scan)
{
	return &((DuckRelScanState *) scan)->reader;
}

/* ---------------------------------------------------------------- setup */

void
duckpg_query_init(void)
{
	DefineCustomBoolVariable("duckpg.query",
							 "Runs SELECTs that read only compat tables in DuckDB",
							 NULL, &duckpg_query_enabled, true, PGC_USERSET, 0, NULL, NULL, NULL);
	RegisterCustomScanMethods(&duckq_plan_methods);
	RegisterCustomScanMethods(&ducks_plan_methods);
	prev_set_rel_pathlist_hook = set_rel_pathlist_hook;
	set_rel_pathlist_hook = duckpg_set_rel_pathlist;
	prev_planner_hook = planner_hook;
	planner_hook = duckpg_planner;
	duckpg_modify_init();
	duckpg_lock_init();
}
