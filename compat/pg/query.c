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
#include "parser/parsetree.h"
#include "access/table.h"
#include "utils/rel.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"

bool		duckpg_query_enabled = false;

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
		return stmt;

	stmt->planTree = make_duck_plan(stmt->planTree, parse->targetList, sql, columns, exprs);
	stmt->subplans = NIL;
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

		s->result = duckpg_conn_exec(duckpg_session(), bind_sql(s));
		s->next = list_head(s->result->rows);
		s->fetched = true;
		MemoryContextSwitchTo(old);
	}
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
}

static void
duckq_rescan(CustomScanState *node)
{
	DuckScanState *s = (DuckScanState *) node;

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

/* ---------------------------------------------------------------- DuckScan */

typedef struct DuckRelScanState
{
	CustomScanState css;
	char	   *sql;
	int			ncols;
	AttrNumber *attnos;			/* the table column of each result column */
	FmgrInfo   *in_funcs;
	Oid		   *in_ioparams;
	int32	   *typmods;
	DuckpgResult *result;
	ListCell   *next;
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
 * Every path of a compat table read by a query becomes one DuckScan, unless the query needs
 * something only the Postgres table has: a system column (ctid, xmin), or a row lock or
 * row identity (the target of UPDATE or DELETE, FOR UPDATE), which later parts handle.
 */
static void
duckpg_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Index rti, RangeTblEntry *rte)
{
	CustomPath *cp;
	Path	   *seq;

	if (prev_set_rel_pathlist_hook)
		prev_set_rel_pathlist_hook(root, rel, rti, rte);
	if (!duckpg_query_enabled || rel->reloptkind != RELOPT_BASEREL || rte->rtekind != RTE_RELATION ||
		rte->relkind != RELKIND_RELATION || rte->tablesample != NULL || rte->inh ||
		rti == (Index) root->parse->resultRelation || root->parse->rowMarks != NIL ||
		get_plan_rowmark(root->rowMarks, rti) != NULL || !duckpg_is_compat_relation(rte->relid))
		return;
	for (int i = rel->min_attr; i < 0; i++)
		if (!bms_is_empty(rel->attr_needed[i - rel->min_attr]))
			return;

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

static Plan *
ducks_plan_path(PlannerInfo *root, RelOptInfo *rel, struct CustomPath *best_path,
				List *tlist, List *clauses, List *custom_plans)
{
	CustomScan *cs = makeNode(CustomScan);
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	Bitmapset  *attrs = NULL;
	List	   *quals = extract_actual_clauses(clauses, false);
	List	   *cols = NIL;
	bool		whole_row;
	int			k;

	pull_varattnos((Node *) rel->reltarget->exprs, rel->relid, &attrs);
	pull_varattnos((Node *) quals, rel->relid, &attrs);
	pull_varattnos((Node *) tlist, rel->relid, &attrs);
	whole_row = bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, attrs);
	for (k = 1; k <= rel->max_attr; k++)
		if (whole_row || bms_is_member(k - FirstLowInvalidHeapAttributeNumber, attrs))
			cols = lappend_int(cols, k);

	cs->scan.scanrelid = rel->relid;
	cs->scan.plan.targetlist = tlist;
	cs->scan.plan.qual = quals;
	cs->custom_scan_tlist = NIL;
	cs->custom_private = list_make2(makeInteger((int) rte->relid), cols);
	cs->methods = &ducks_plan_methods;
	return &cs->scan.plan;
}

static Node *
ducks_create_state(CustomScan *cscan)
{
	DuckRelScanState *s = (DuckRelScanState *) newNode(sizeof(DuckRelScanState), T_CustomScanState);

	s->css.methods = &ducks_exec_methods;
	return (Node *) s;
}

static void
ducks_begin(CustomScanState *node, EState *estate, int eflags)
{
	DuckRelScanState *s = (DuckRelScanState *) node;
	CustomScan *cs = (CustomScan *) node->ss.ps.plan;
	Oid			relid = (Oid) intVal(linitial(cs->custom_private));
	List	   *cols = lsecond(cs->custom_private);
	TupleDesc	desc = RelationGetDescr(node->ss.ss_currentRelation);
	StringInfoData buf;
	ListCell   *lc;
	int			n = 0;

	s->ncols = list_length(cols);
	s->attnos = palloc0(sizeof(AttrNumber) * Max(s->ncols, 1));
	s->in_funcs = palloc0(sizeof(FmgrInfo) * Max(s->ncols, 1));
	s->in_ioparams = palloc0(sizeof(Oid) * Max(s->ncols, 1));
	s->typmods = palloc0(sizeof(int32) * Max(s->ncols, 1));
	initStringInfo(&buf);
	appendStringInfoString(&buf, "SELECT ");
	foreach(lc, cols)
	{
		AttrNumber	attno = (AttrNumber) lfirst_int(lc);
		Form_pg_attribute att = TupleDescAttr(desc, attno - 1);
		Oid			func;

		if (att->attisdropped)
			continue;
		s->attnos[n] = attno;
		s->typmods[n] = att->atttypmod;
		getTypeInputInfo(att->atttypid, &func, &s->in_ioparams[n]);
		fmgr_info(func, &s->in_funcs[n]);
		appendStringInfo(&buf, "%s%s", n ? ", " : "",
						 duckpg_scan_column(att->atttypid, att->atttypmod, psprintf("a%d", attno)));
		n++;
	}
	s->ncols = n;
	if (n == 0)
		appendStringInfoString(&buf, "1");
	appendStringInfo(&buf, " FROM r%u", relid);
	s->sql = buf.data;
}

static TupleTableSlot *
ducks_next(ScanState *ss)
{
	DuckRelScanState *s = (DuckRelScanState *) ss;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;
	char	  **row;
	int			i;

	if (s->result == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(s->css.ss.ps.state->es_query_cxt);

		s->result = duckpg_conn_exec(duckpg_session(), s->sql);
		s->next = list_head(s->result->rows);
		MemoryContextSwitchTo(old);
	}
	ExecClearTuple(slot);
	if (s->next == NULL)
		return slot;
	row = lfirst(s->next);
	s->next = lnext(s->result->rows, s->next);
	memset(slot->tts_isnull, true, sizeof(bool) * slot->tts_tupleDescriptor->natts);
	for (i = 0; i < s->ncols; i++)
	{
		int			k = s->attnos[i] - 1;

		slot->tts_values[k] = (Datum) 0;
		if (row[i] == NULL)
			continue;
		slot->tts_values[k] = InputFunctionCall(&s->in_funcs[i], row[i], s->in_ioparams[i], s->typmods[i]);
		slot->tts_isnull[k] = false;
	}
	return ExecStoreVirtualTuple(slot);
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
		s->next = list_head(s->result->rows);
}

static void
ducks_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	ExplainPropertyText("DuckDB", ((DuckRelScanState *) node)->sql, es);
}

/* ---------------------------------------------------------------- setup */

void
duckpg_query_init(void)
{
	DefineCustomBoolVariable("duckpg.query",
							 "Runs SELECTs that read only compat tables in DuckDB",
							 NULL, &duckpg_query_enabled, false, PGC_USERSET, 0, NULL, NULL, NULL);
	RegisterCustomScanMethods(&duckq_plan_methods);
	RegisterCustomScanMethods(&ducks_plan_methods);
	prev_set_rel_pathlist_hook = set_rel_pathlist_hook;
	set_rel_pathlist_hook = duckpg_set_rel_pathlist;
	prev_planner_hook = planner_hook;
	planner_hook = duckpg_planner;
}
