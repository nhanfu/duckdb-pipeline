/*
 * Translates a Postgres SELECT (its query tree after rewriting) into DuckDB SQL over the
 * compat tables, so that query.c can run it in the database's DuckDB file.
 *
 * The translation is meant to give the rows, and the text of every value, that Postgres 16
 * gives. Anything without a translation known to do that (a function, an operator, a type,
 * a clause) makes the whole query stay with Postgres: duckpg_deparse returns NULL.
 *
 * Names: no identifier of the user ever reaches DuckDB. A table is "r<oid>" and a column
 * "a<attnum>"; each query level gets a number n, its range table entries are aliased
 * q<n>_<rtindex>, its CTEs w<n>_<i>, and its output columns c<resno> (gap 6.16).
 *
 * Values: constants become typed DuckDB literals. Parameters and other values that do not
 * depend on any row (now(), a stable function of constants) are computed by Postgres when
 * the query runs: the SQL holds a marker that query.c replaces with the literal.
 *
 * Numeric scale: Postgres keeps the scale of every numeric value (1.50 prints as 1.50) and
 * DuckDB does not, so beside each numeric expression the translator builds the SQL of its
 * scale, following Postgres's rules (max for + and -, the sum for *, n for round(x, n)).
 * When that scale is a constant, query.c formats the value with it; otherwise the scale is
 * one more output column.
 *
 * Semantics that differ and how they are handled:
 *   - integer / and % truncate toward zero in Postgres: DuckDB's // and % do the same;
 *     division by zero raises an error as in Postgres (gap 6.2);
 *   - NULLS FIRST/LAST is always written out (gap 6.3);
 *   - char(n) compares without trailing spaces: both sides are rtrimmed;
 *   - text ordering is the same only under the C collation; ILIKE, lower() and upper() are
 *     the same only when LC_CTYPE is not C (DuckDB changes the case of every letter);
 *   - float to integer rounds half to even in Postgres (round_even).
 */
#include "compat.h"

#include <float.h>
#include <setjmp.h>
#include <stdarg.h>

#include "access/htup_details.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_type.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parsetree.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/formatting.h"
#include "utils/datetime.h"
#include "utils/float.h"
#include "utils/lsyscache.h"
#include "utils/numeric.h"
#include "utils/pg_locale.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

/* ---------------------------------------------------------------- state */

/* An output column of a query level, as the level above sees it. */
typedef struct ColOut
{
	Oid			type;
	char	   *scale;			/* numeric: constant scale, or NULL when column c<n>_s holds it */
} ColOut;

typedef struct OutInfo
{
	int			n;
	ColOut	   *cols;
} OutInfo;

typedef struct CteInfo
{
	char	   *name;
	char	   *sqlname;
	OutInfo    *out;
} CteInfo;

typedef struct Level
{
	Query	   *q;
	int			id;
	OutInfo   **rte_out;		/* by rtindex: subquery, CTE, VALUES and set operation entries */
	List	   *ctes;			/* CteInfo, in the order of q->cteList */
} Level;

typedef struct Ctx
{
	sigjmp_buf	jmp;
	char	   *why;
	List	   *levels;			/* Level, innermost first */
	int			next_id;
	List	   *exec_exprs;		/* values Postgres computes when the query runs */
	int			nrels;			/* compat tables read */
	struct DExpr *case_test;	/* value of the CASE being translated */
	bool		numtext_ok;		/* the caller of expr() takes a numeric held as text */
} Ctx;

typedef struct DExpr
{
	char	   *sql;
	char	   *scale;			/* numeric only: SQL of the scale (digits when constant) */
	bool		numtext;		/* numeric held as Postgres's exact text (VARCHAR), see expr() */
} DExpr;

static void fail(Ctx *ctx, const char *fmt,...) pg_attribute_printf(2, 3) pg_attribute_noreturn();

static void
fail(Ctx *ctx, const char *fmt,...)
{
	char		buf[512];
	va_list		args;

	va_start(args, fmt);
	vsnprintf(buf, sizeof(buf), fmt, args);
	va_end(args);
	ctx->why = pstrdup(buf);
	siglongjmp(ctx->jmp, 1);
}

static DExpr expr(Ctx *ctx, Node *node);
static DExpr expr_numtext(Ctx *ctx, Node *node);
static char *deparse_query(Ctx *ctx, Query *q, List *force_types, bool scale_cols, bool top,
						   OutInfo **outp);

static DExpr
dexpr(char *sql, char *scale)
{
	DExpr		e;

	e.sql = sql;
	e.scale = scale;
	e.numtext = false;
	return e;
}

/* ---------------------------------------------------------------- types */

static bool
is_int(Oid t)
{
	return t == INT2OID || t == INT4OID || t == INT8OID;
}

static bool
is_float(Oid t)
{
	return t == FLOAT4OID || t == FLOAT8OID;
}

static bool
is_str(Oid t)
{
	return t == TEXTOID || t == VARCHAROID || t == BPCHAROID || t == UNKNOWNOID;
}

static bool
is_num(Oid t)
{
	return t == NUMERICOID;
}

static bool
scalar_ok(Oid t)
{
	switch (t)
	{
		case BOOLOID:
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case FLOAT4OID:
		case FLOAT8OID:
		case NUMERICOID:
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
		case UNKNOWNOID:
		case DATEOID:
		case TIMEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		case INTERVALOID:
		case UUIDOID:
		case BYTEAOID:
		case JSONBOID:
			return true;
		default:
			return false;
	}
}

static bool
array_elem_ok(Oid e)
{
	return e == BOOLOID || is_int(e) || e == TEXTOID || e == VARCHAROID;
}

static bool
type_ok(Oid t)
{
	Oid			e;

	if (scalar_ok(t))
		return true;
	e = get_element_type(t);
	return OidIsValid(e) && array_elem_ok(e);
}

static const char *
ducktype(Oid t, int32 typmod)
{
	if (t == UNKNOWNOID)
		return "VARCHAR";
	return duckpg_duck_type(t, typmod);
}

/* Comparison families: values of one family compare the same way in both databases. */
enum
{
	FAM_NONE, FAM_NUM, FAM_STR, FAM_DT, FAM_TSTZ, FAM_TIME, FAM_INTERVAL, FAM_BOOL, FAM_UUID, FAM_BYTEA
};

static int
family(Oid t)
{
	if (is_int(t) || is_float(t) || is_num(t))
		return FAM_NUM;
	if (is_str(t))
		return FAM_STR;
	switch (t)
	{
		case DATEOID:
		case TIMESTAMPOID:
			return FAM_DT;
		case TIMESTAMPTZOID:
			return FAM_TSTZ;
		case TIMEOID:
			return FAM_TIME;
		case INTERVALOID:
			return FAM_INTERVAL;
		case BOOLOID:
			return FAM_BOOL;
		case UUIDOID:
			return FAM_UUID;
		case BYTEAOID:
			return FAM_BYTEA;
	}
	return FAM_NONE;
}

static bool
collation_is_c(Oid coll)
{
	return !OidIsValid(coll) || lc_collate_is_c(coll);
}

static bool
collation_deterministic(Oid coll)
{
	return !OidIsValid(coll) || get_collation_isdeterministic(coll);
}

/* ---------------------------------------------------------------- numeric scale */

static bool
const_scale(const char *s)
{
	if (s == NULL || *s == '\0')
		return false;
	for (; *s; s++)
		if (*s < '0' || *s > '9')
			return false;
	return true;
}

static char *
scale_of_value(const char *sql)
{
	return psprintf("length(regexp_extract(CAST(%s AS VARCHAR), '\\.([0-9]*[1-9])', 1))", sql);
}

/* The scale of numeric text that keeps Postgres's trailing zeros (a numtext DExpr). */
static char *
scale_of_text(const char *sql)
{
	return psprintf("length(regexp_extract(%s, '\\.([0-9]*)', 1))", sql);
}

static char *
scale_max(const char *a, const char *b)
{
	if (const_scale(a) && const_scale(b))
		return psprintf("%d", Max(atoi(a), atoi(b)));
	return psprintf("greatest(%s, %s)", a, b);
}

static char *
scale_sum(const char *a, const char *b)
{
	if (const_scale(a) && const_scale(b))
		return psprintf("%d", atoi(a) + atoi(b));
	return psprintf("(%s + %s)", a, b);
}

/* The scale of a numeric(p,s) typmod, or -1 when it has none DuckDB keeps (see duck_type). */
static int
typmod_scale(int32 typmod)
{
	int			p,
				s;

	if (typmod < (int32) VARHDRSZ)
		return -1;
	p = ((typmod - VARHDRSZ) >> 16) & 0xffff;
	s = (((typmod - VARHDRSZ) & 0x7ff) ^ 1024) - 1024;
	if (p < 1 || p > 38 || s < 0 || s > p)
		return -2;
	return s;
}

static int
text_scale(const char *s)
{
	const char *dot = strchr(s, '.');

	return dot ? (int) strlen(dot + 1) : 0;
}

int
duckpg_value_scale(Oid type, Datum value, bool isnull)
{
	if (isnull || type != NUMERICOID)
		return 0;
	return text_scale(DatumGetCString(DirectFunctionCall1(numeric_out, value)));
}

/* ---------------------------------------------------------------- literals */

static void
append_quoted(StringInfo buf, const char *s)
{
	appendStringInfoChar(buf, '\'');
	for (; *s; s++)
	{
		if (*s == '\'')
			appendStringInfoString(buf, "''");
		else if (*s >= 1 && *s <= 3)	/* the bytes query.c's markers use */
			appendStringInfo(buf, "' || chr(%d) || '", *s);
		else
			appendStringInfoChar(buf, *s);
	}
	appendStringInfoChar(buf, '\'');
}

static char *
quoted(const char *s)
{
	StringInfoData buf;

	initStringInfo(&buf);
	append_quoted(&buf, s);
	return buf.data;
}

static char *
timestamp_literal(Timestamp ts, bool tz)
{
	struct pg_tm tm;
	fsec_t		fsec;

	if (TIMESTAMP_IS_NOBEGIN(ts))
		return psprintf("CAST('-infinity' AS %s)", tz ? "TIMESTAMPTZ" : "TIMESTAMP");
	if (TIMESTAMP_IS_NOEND(ts))
		return psprintf("CAST('infinity' AS %s)", tz ? "TIMESTAMPTZ" : "TIMESTAMP");
	if (timestamp2tm(ts, NULL, &tm, &fsec, NULL, NULL) != 0 || tm.tm_year <= 0)
		return NULL;
	return psprintf("CAST('%04d-%02d-%02d %02d:%02d:%02d.%06d%s' AS %s)", tm.tm_year, tm.tm_mon,
					tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, (int) fsec, tz ? "+00" : "",
					tz ? "TIMESTAMPTZ" : "TIMESTAMP");
}

static char *
scalar_literal(Oid type, int32 typmod, Datum value)
{
	switch (type)
	{
		case BOOLOID:
			return DatumGetBool(value) ? "true" : "false";
		case INT2OID:
			return psprintf("CAST(%d AS SMALLINT)", (int) DatumGetInt16(value));
		case INT4OID:
			return psprintf("CAST(%d AS INTEGER)", DatumGetInt32(value));
		case INT8OID:
			return psprintf("CAST(" INT64_FORMAT " AS BIGINT)", DatumGetInt64(value));
		case FLOAT4OID:
		case FLOAT8OID:
			{
				/*
				 * The shortest text that reads back as the same value, whatever the session's
				 * extra_float_digits: with 0 or less, float8out rounds to 15 digits.
				 */
				int			saved = extra_float_digits;
				char	   *s;

				extra_float_digits = 1;
				s = DatumGetCString(DirectFunctionCall1(type == FLOAT4OID ? float4out : float8out, value));
				extra_float_digits = saved;
				return psprintf("CAST('%s' AS %s)", s, type == FLOAT4OID ? "FLOAT" : "DOUBLE");
			}
		case NUMERICOID:
			{
				char	   *s = DatumGetCString(DirectFunctionCall1(numeric_out, value));
				int			scale;
				int			digits;

				if (strpbrk(s, "NnIi") != NULL)	/* NaN, Infinity */
					return NULL;
				scale = text_scale(s);
				digits = (int) strcspn(s[0] == '-' ? s + 1 : s, ".");
				if (scale > 38 || digits + scale > 38)
					return NULL;
				/* The narrowest type that holds it, so DuckDB's common type of two decimals keeps every digit. */
				return psprintf("CAST('%s' AS DECIMAL(%d,%d))", s, Max(digits + scale, 1), scale);
			}
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
			return quoted(TextDatumGetCString(value));
		case UNKNOWNOID:
			return quoted(DatumGetCString(value));
		case DATEOID:
			{
				DateADT		d = DatumGetDateADT(value);
				int			y,
							m,
							dd;

				if (DATE_IS_NOBEGIN(d))
					return "CAST('-infinity' AS DATE)";
				if (DATE_IS_NOEND(d))
					return "CAST('infinity' AS DATE)";
				j2date(d + POSTGRES_EPOCH_JDATE, &y, &m, &dd);
				if (y <= 0)
					return NULL;
				return psprintf("CAST('%04d-%02d-%02d' AS DATE)", y, m, dd);
			}
		case TIMESTAMPOID:
			return timestamp_literal(DatumGetTimestamp(value), false);
		case TIMESTAMPTZOID:
			return timestamp_literal(DatumGetTimestampTz(value), true);
		case TIMEOID:
			{
				TimeADT		t = DatumGetTimeADT(value);

				return psprintf("CAST('%02d:%02d:%02d.%06d' AS TIME)", (int) (t / USECS_PER_HOUR),
								(int) ((t / USECS_PER_MINUTE) % 60), (int) ((t / USECS_PER_SEC) % 60),
								(int) (t % USECS_PER_SEC));
			}
		case INTERVALOID:
			{
				Interval   *i = DatumGetIntervalP(value);

				return psprintf("(to_months(%d) + to_days(%d) + to_microseconds(" INT64_FORMAT "))",
								i->month, i->day, i->time);
			}
		case UUIDOID:
			return psprintf("CAST('%s' AS UUID)", DatumGetCString(DirectFunctionCall1(uuid_out, value)));
		case JSONBOID:
			return quoted(DatumGetCString(DirectFunctionCall1(jsonb_out, value)));
		case BYTEAOID:
			{
				bytea	   *b = DatumGetByteaPP(value);
				int			len = VARSIZE_ANY_EXHDR(b);
				char	   *hex = palloc(len * 2 + 1);

				hex[hex_encode(VARDATA_ANY(b), len, hex)] = '\0';
				return psprintf("from_hex('%s')", hex);
			}
	}
	return NULL;
}

char *
duckpg_literal(Oid type, int32 typmod, Datum value, bool isnull)
{
	Oid			elem;

	if (!type_ok(type))
		return NULL;
	if (isnull)
		return psprintf("CAST(NULL AS %s)", ducktype(type, typmod));
	elem = get_element_type(type);
	if (OidIsValid(elem))
	{
		ArrayType  *arr = DatumGetArrayTypeP(value);
		int16		typlen;
		bool		typbyval;
		char		typalign;
		Datum	   *values;
		bool	   *nulls;
		int			n,
					i;
		StringInfoData buf;

		if (ARR_NDIM(arr) > 1)
			return NULL;
		get_typlenbyvalalign(elem, &typlen, &typbyval, &typalign);
		deconstruct_array(arr, elem, typlen, typbyval, typalign, &values, &nulls, &n);
		initStringInfo(&buf);
		appendStringInfoString(&buf, "CAST([");
		for (i = 0; i < n; i++)
		{
			char	   *e = nulls[i] ? "NULL" : scalar_literal(elem, -1, values[i]);

			if (e == NULL)
				return NULL;
			appendStringInfo(&buf, "%s%s", i ? ", " : "", e);
		}
		appendStringInfo(&buf, "] AS %s)", ducktype(type, typmod));
		return buf.data;
	}
	return scalar_literal(type, typmod, value);
}

/* ---------------------------------------------------------------- values Postgres computes */

static bool
not_evaluable_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	switch (nodeTag(node))
	{
		case T_Var:
		case T_Aggref:
		case T_WindowFunc:
		case T_GroupingFunc:
		case T_SubLink:
		case T_CaseTestExpr:
		case T_PlaceHolderVar:
		case T_CurrentOfExpr:
		case T_NextValueExpr:
		case T_CoerceToDomainValue:
		case T_SetToDefault:
			return true;
		case T_Param:
			if (((Param *) node)->paramkind != PARAM_EXTERN)
				return true;
			break;
		default:
			break;
	}
	return expression_tree_walker(node, not_evaluable_walker, context);
}

/* True when Postgres can compute `node` once, before the query runs. */
static bool
pg_evaluable(Node *node)
{
	return !not_evaluable_walker(node, NULL) && !contain_volatile_functions(node) &&
		!expression_returns_set(node);
}

static bool
has_params_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Param))
		return true;
	return expression_tree_walker(node, has_params_walker, context);
}

static DExpr
const_expr(Ctx *ctx, Const *c)
{
	char	   *lit = duckpg_literal(c->consttype, c->consttypmod, c->constvalue, c->constisnull);

	if (lit == NULL)
		fail(ctx, "no DuckDB literal for a value of type %s", format_type_be(c->consttype));
	if (!is_num(c->consttype))
		return dexpr(lit, NULL);
	return dexpr(lit, psprintf("%d", duckpg_value_scale(c->consttype, c->constvalue, c->constisnull)));
}

/* A value that does not depend on any row: a literal now, or a marker for query.c. */
static DExpr
evaluated(Ctx *ctx, Node *node)
{
	Oid			type = exprType(node);
	int			k;

	if (!has_params_walker(node, NULL) && !contain_mutable_functions(node))
		return const_expr(ctx, (Const *) evaluate_expr((Expr *) node, type, exprTypmod(node),
													   exprCollation(node)));
	k = list_length(ctx->exec_exprs);
	ctx->exec_exprs = lappend(ctx->exec_exprs, node);
	return dexpr(psprintf("\x01%d\x01", k), is_num(type) ? psprintf("\x02%d\x02", k) : NULL);
}

/* ---------------------------------------------------------------- operators */

static char *
rtrim_if_bpchar(Oid t, const char *sql)
{
	return t == BPCHAROID ? psprintf("rtrim(%s, ' ')", sql) : (char *) sql;
}

static bool
is_comparison(const char *op)
{
	return strcmp(op, "=") == 0 || strcmp(op, "<>") == 0 || strcmp(op, "<") == 0 ||
		strcmp(op, "<=") == 0 || strcmp(op, ">") == 0 || strcmp(op, ">=") == 0;
}

/* Checks that a comparison `op` between `lt` and `rt` means the same in DuckDB. */
static void
check_comparison(Ctx *ctx, const char *op, Oid lt, Oid rt, Oid collid)
{
	int			lf = family(lt),
				rf = family(rt);

	if (lf == FAM_NONE || lf != rf)
		fail(ctx, "comparison of %s and %s", format_type_be(lt), format_type_be(rt));
	if ((lt == BPCHAROID) != (rt == BPCHAROID) && lt != UNKNOWNOID && rt != UNKNOWNOID)
		fail(ctx, "comparison of char(n) with another string type");
	if (lf == FAM_STR)
	{
		bool		eq = strcmp(op, "=") == 0 || strcmp(op, "<>") == 0;

		if (eq ? !collation_deterministic(collid) : !collation_is_c(collid))
			fail(ctx, "string comparison under a collation DuckDB does not have");
	}
}

static DExpr
div_or_mod(const char *l, const char *r, const char *op, const char *cast)
{
	return dexpr(psprintf("CAST((CASE WHEN %s = 0 THEN error('division by zero') ELSE %s %s %s END) AS %s)",
						  r, l, op, r, cast), NULL);
}

/* Binary operator `op` (a Postgres operator name) on translated operands. */
static DExpr
binop(Ctx *ctx, const char *op, Oid lt, DExpr L, Oid rt, DExpr R, Oid collid, Oid restype)
{
	if (lt == JSONBOID)
	{
		char	   *j = psprintf("CAST(%s AS VARCHAR)", L.sql);
		bool		get = strcmp(op, "->") == 0,
					get_text = strcmp(op, "->>") == 0;

		if ((get || get_text) && is_str(rt))
			return dexpr(psprintf("duckpg_jsonb_get%s(%s, %s)", get_text ? "_text" : "", j, R.sql), NULL);
		if ((get || get_text) && is_int(rt))
			return dexpr(psprintf("duckpg_jsonb_get%s_idx(%s, CAST(%s AS BIGINT))", get_text ? "_text" : "", j, R.sql), NULL);
		if (strcmp(op, "?") == 0 && is_str(rt))
			return dexpr(psprintf("duckpg_jsonb_exists(%s, %s)", j, R.sql), NULL);
		if (strcmp(op, "||") == 0 && rt == JSONBOID)
			return dexpr(psprintf("duckpg_jsonb_concat(%s, CAST(%s AS VARCHAR))", j, R.sql), NULL);
		fail(ctx, "jsonb operator %s", op);
	}
	if (is_comparison(op))
	{
		check_comparison(ctx, op, lt, rt, collid);
		return dexpr(psprintf("(%s %s %s)", rtrim_if_bpchar(lt, L.sql), op, rtrim_if_bpchar(rt, R.sql)), NULL);
	}
	if (strcmp(op, "~~") == 0 || strcmp(op, "!~~") == 0 || strcmp(op, "~~*") == 0 || strcmp(op, "!~~*") == 0)
	{
		bool		ci = op[strlen(op) - 1] == '*';

		if (!is_str(lt) || !is_str(rt))
			fail(ctx, "LIKE on %s", format_type_be(lt));
		if (ci && lc_ctype_is_c(collid))
			fail(ctx, "ILIKE where LC_CTYPE is C");
		return dexpr(psprintf("(%s %s%s %s ESCAPE '\\')", L.sql, op[0] == '!' ? "NOT " : "",
							  ci ? "ILIKE" : "LIKE", R.sql), NULL);
	}
	if (strcmp(op, "||") == 0)
	{
		if (!(is_str(lt) || is_int(lt)) || !(is_str(rt) || is_int(rt)) || restype != TEXTOID)
			fail(ctx, "|| on %s and %s", format_type_be(lt), format_type_be(rt));
		return dexpr(psprintf("(%s || %s)", is_int(lt) ? psprintf("CAST(%s AS VARCHAR)", L.sql) : L.sql,
							  is_int(rt) ? psprintf("CAST(%s AS VARCHAR)", R.sql) : R.sql), NULL);
	}
	if (strcmp(op, "+") == 0 || strcmp(op, "-") == 0 || strcmp(op, "*") == 0 ||
		strcmp(op, "/") == 0 || strcmp(op, "%") == 0)
	{
		char		o = op[0];
		const char *rt_duck = ducktype(restype, -1);

		if (is_int(restype) && is_int(lt) && is_int(rt))
		{
			if (o == '/')
				return div_or_mod(L.sql, R.sql, "//", rt_duck);
			if (o == '%')
				return div_or_mod(L.sql, R.sql, "%", rt_duck);
			return dexpr(psprintf("CAST((%s %c %s) AS %s)", L.sql, o, R.sql, rt_duck), NULL);
		}
		if (is_float(restype) && (is_float(lt) || is_int(lt)) && (is_float(rt) || is_int(rt)) && o != '%')
		{
			if (o == '/')
				return div_or_mod(L.sql, R.sql, "/", rt_duck);
			return dexpr(psprintf("CAST((%s %c %s) AS %s)", L.sql, o, R.sql, rt_duck), NULL);
		}
		if (is_num(restype) && is_num(lt) && is_num(rt))
		{
			if (o == '+' || o == '-')
				return dexpr(psprintf("(%s %c %s)", L.sql, o, R.sql), scale_max(L.scale, R.scale));
			if (o == '/')
			{
				DExpr		q = dexpr(psprintf("duckpg_numeric_div(CAST(%s AS VARCHAR), %s, CAST(%s AS VARCHAR), %s)",
											   L.sql, L.scale, R.sql, R.scale), NULL);

				q.scale = scale_of_text(q.sql);
				q.numtext = true;
				return q;
			}
			if (o == '%')
				return dexpr(psprintf("(CASE WHEN %s = 0 THEN error('division by zero') ELSE %s %% %s END)",
									  R.sql, L.sql, R.sql), scale_max(L.scale, R.scale));
			if (o == '*')
			{
				int			ka;
				int			kb;

				/*
				 * A scale that differs from row to row: such a value is read as DECIMAL(38,18)
				 * (duckpg_scan_column), so times a value of a known scale of at most 18 the
				 * product is exact as DECIMAL(38, 18 + that scale). Two of them have no DECIMAL
				 * type that holds every product: it is computed on the text (a numtext DExpr).
				 */
				if (const_scale(L.scale) != const_scale(R.scale) &&
					atoi(const_scale(L.scale) ? L.scale : R.scale) <= 18)
				{
					ka = const_scale(L.scale) ? atoi(L.scale) : 18;
					kb = const_scale(R.scale) ? atoi(R.scale) : 18;
					return dexpr(psprintf("(CAST(%s AS DECIMAL(38,%d)) * CAST(%s AS DECIMAL(38,%d)))",
										  L.sql, ka, R.sql, kb), scale_sum(L.scale, R.scale));
				}
				if (!const_scale(L.scale) || !const_scale(R.scale))
				{
					DExpr		q = dexpr(psprintf("duckpg_numeric_mul(CAST(%s AS VARCHAR), %s, CAST(%s AS VARCHAR), %s)",
												   L.sql, L.scale, R.sql, R.scale), NULL);

					q.scale = scale_of_text(q.sql);
					q.numtext = true;
					return q;
				}
				ka = atoi(L.scale);
				kb = atoi(R.scale);
				if (ka + kb > 36)
					fail(ctx, "numeric product with scale %d", ka + kb);
				return dexpr(psprintf("(CAST(%s AS DECIMAL(38,%d)) * CAST(%s AS DECIMAL(38,%d)))",
									  L.sql, ka, R.sql, kb), scale_sum(L.scale, R.scale));
			}
			fail(ctx, "numeric %c", o);
		}
		/* Dates and times. */
		if (o == '+' || o == '-')
		{
			bool		ok = false;

			if (restype == DATEOID && ((lt == DATEOID && rt == INT4OID) || (o == '+' && lt == INT4OID && rt == DATEOID)))
				ok = true;
			else if (restype == INT4OID && o == '-' && lt == DATEOID && rt == DATEOID)
				ok = true;
			else if (restype == TIMESTAMPOID && (lt == TIMESTAMPOID || lt == DATEOID) && rt == INTERVALOID)
				ok = true;
			else if (restype == TIMESTAMPOID && o == '+' && lt == INTERVALOID && (rt == TIMESTAMPOID || rt == DATEOID))
				ok = true;
			else if (restype == INTERVALOID && lt == INTERVALOID && rt == INTERVALOID)
				ok = true;
			if (ok)
				return dexpr(psprintf("CAST((%s %c %s) AS %s)", L.sql, o, R.sql, rt_duck), NULL);
		}
	}
	fail(ctx, "operator %s on %s and %s", op, format_type_be(lt), format_type_be(rt));
}

typedef struct OpInfo
{
	char		name[NAMEDATALEN];
	bool		builtin;
} OpInfo;

static OpInfo
op_info(Oid opno)
{
	OpInfo		info = {{0}, false};
	HeapTuple	tup = SearchSysCache1(OPEROID, ObjectIdGetDatum(opno));

	if (HeapTupleIsValid(tup))
	{
		Form_pg_operator op = (Form_pg_operator) GETSTRUCT(tup);

		strlcpy(info.name, NameStr(op->oprname), NAMEDATALEN);
		info.builtin = op->oprnamespace == PG_CATALOG_NAMESPACE;
		ReleaseSysCache(tup);
	}
	return info;
}

static DExpr
op_expr(Ctx *ctx, Oid opno, List *args, Oid collid, Oid restype)
{
	OpInfo		op = op_info(opno);
	Node	   *l,
			   *r;

	if (!op.builtin)
		fail(ctx, "operator %u is not built in", opno);
	if (list_length(args) == 1)
	{
		Node	   *a = linitial(args);
		Oid			t = exprType(a);
		DExpr		A;

		if (strcmp(op.name, "-") != 0 || !(is_int(t) || is_float(t) || is_num(t) || t == INTERVALOID))
			fail(ctx, "prefix operator %s", op.name);
		A = expr(ctx, a);
		return dexpr(psprintf("(- %s)", A.sql), A.scale);
	}
	l = linitial(args);
	r = lsecond(args);
	return binop(ctx, op.name, exprType(l), expr(ctx, l), exprType(r), expr(ctx, r), collid, restype);
}

/* ---------------------------------------------------------------- functions */

static char *
func_name(Ctx *ctx, Oid funcid)
{
	char	   *name = get_func_name(funcid);

	if (name == NULL || get_func_namespace(funcid) != PG_CATALOG_NAMESPACE)
		fail(ctx, "function %u is not built in", funcid);
	return name;
}

static int
const_int(Node *n, bool *ok)
{
	Const	   *c = (Const *) n;

	*ok = false;
	if (!IsA(n, Const) || c->constisnull)
		return 0;
	if (c->consttype == INT4OID)
	{
		*ok = true;
		return DatumGetInt32(c->constvalue);
	}
	if (c->consttype == INT8OID && DatumGetInt64(c->constvalue) == (int32) DatumGetInt64(c->constvalue))
	{
		*ok = true;
		return (int) DatumGetInt64(c->constvalue);
	}
	return 0;
}

static char *
const_text(Node *n)
{
	Const	   *c = (Const *) n;

	if (!IsA(n, Const) || c->constisnull || !is_str(c->consttype))
		return NULL;
	return c->consttype == UNKNOWNOID ? DatumGetCString(c->constvalue) : TextDatumGetCString(c->constvalue);
}

/*
 * The strftime format of a to_char format, for the fields whose text is the same in both:
 * YYYY MM DD HH24 HH12 HH MI SS MS US, and characters that are not letters. Any other
 * pattern (month names, FM, TH, ...) keeps the query in Postgres.
 */
static char *
to_char_format(Ctx *ctx, const char *f)
{
	static const struct
	{
		const char *pg;
		const char *duck;
	}			fields[] = {
		{"YYYY", "%Y"}, {"HH24", "%H"}, {"HH12", "%I"}, {"HH", "%I"}, {"MI", "%M"}, {"MM", "%m"},
		{"DD", "%d"}, {"SSSS", NULL}, {"SS", "%S"}, {"MS", "%g"}, {"US", "%f"}, {NULL, NULL}
	};
	StringInfoData buf;

	initStringInfo(&buf);
	while (*f)
	{
		bool		found = false;

		for (int i = 0; fields[i].pg; i++)
			if (strncmp(f, fields[i].pg, strlen(fields[i].pg)) == 0)
			{
				if (fields[i].duck == NULL)
					break;
				appendStringInfoString(&buf, fields[i].duck);
				f += strlen(fields[i].pg);
				found = true;
				break;
			}
		if (found)
			continue;
		if ((*f >= 'A' && *f <= 'Z') || (*f >= 'a' && *f <= 'z') || *f == '"' || *f == '\\')
			fail(ctx, "to_char pattern at \"%s\"", f);
		if (*f == '%')
			appendStringInfoString(&buf, "%%");
		else
			appendStringInfoChar(&buf, *f);
		f++;
	}
	return buf.data;
}

static DExpr
func_expr(Ctx *ctx, FuncExpr *f)
{
	char	   *fn = func_name(ctx, f->funcid);
	int			nargs = list_length(f->args);
	Node	   *a0 = nargs > 0 ? linitial(f->args) : NULL;
	Node	   *a1 = nargs > 1 ? lsecond(f->args) : NULL;
	Oid			t0 = a0 ? exprType(a0) : InvalidOid;
	Oid			rt = f->funcresulttype;
	DExpr		A;
	bool		ok;
	int			n;

	if (f->funcretset || f->funcvariadic)
		fail(ctx, "function %s returns a set or is variadic", fn);

	/* Casts. */
	if (nargs == 1 && (strcmp(fn, "int2") == 0 || strcmp(fn, "int4") == 0 || strcmp(fn, "int8") == 0) && is_int(rt))
	{
		A = expr(ctx, a0);
		if (is_int(t0) || is_num(t0) || t0 == BOOLOID)
			return dexpr(psprintf("CAST(%s AS %s)", A.sql, ducktype(rt, -1)), NULL);
		if (is_float(t0))
			return dexpr(psprintf("CAST(round_even(%s, 0) AS %s)", A.sql, ducktype(rt, -1)), NULL);
	}
	if (nargs == 1 && (strcmp(fn, "float4") == 0 || strcmp(fn, "float8") == 0) && is_float(rt))
	{
		A = expr(ctx, a0);
		if (is_int(t0) || is_float(t0))
			return dexpr(psprintf("CAST(%s AS %s)", A.sql, ducktype(rt, -1)), NULL);
		if (is_num(t0))
			return dexpr(psprintf("CAST(CAST(%s AS VARCHAR) AS %s)", A.sql, ducktype(rt, -1)), NULL);
	}
	if (strcmp(fn, "numeric") == 0 && rt == NUMERICOID)
	{
		A = expr(ctx, a0);
		if (nargs == 1 && is_int(t0))
			return dexpr(psprintf("CAST(%s AS DECIMAL(%d,0))", A.sql, t0 == INT2OID ? 5 : t0 == INT4OID ? 10 : 19), "0");
		if (nargs == 1 && is_float(t0))
		{
			/*
			 * float8_numeric: the %g text read by numeric_in, so 1e-05 is 0.00001 with scale 5.
			 * A value DECIMAL(38,18) cannot hold exactly (NaN, 1e-20) makes Postgres run the
			 * query (duckpg_numeric_fit, see query.c).
			 */
			char	   *s = psprintf("duckpg_numeric_from_g(printf('%%.%dg', %s))", t0 == FLOAT8OID ? DBL_DIG : FLT_DIG, A.sql);

			return dexpr(psprintf("CAST(duckpg_numeric_fit(%s) AS DECIMAL(38,18))", s), scale_of_text(s));
		}
		if (nargs == 2 && is_num(t0) && (n = const_int(a1, &ok), ok))
		{
			int			s = typmod_scale(n);

			if (n == -1)
				return A;
			if (s >= 0)
			{
				int			p = ((n - VARHDRSZ) >> 16) & 0xffff;

				return dexpr(psprintf("CAST(round(%s, %d) AS DECIMAL(%d,%d))", A.sql, s, p, s), psprintf("%d", s));
			}
		}
	}
	if (nargs == 1 && strcmp(fn, "text") == 0 && rt == TEXTOID)
	{
		A = expr(ctx, a0);
		if (t0 == BPCHAROID)
			return dexpr(psprintf("rtrim(%s, ' ')", A.sql), NULL);
		if (t0 == BOOLOID)
			return dexpr(psprintf("CAST(%s AS VARCHAR)", A.sql), NULL);
	}
	if (nargs == 1 && strcmp(fn, "date") == 0 && rt == DATEOID && t0 == TIMESTAMPOID)
		return dexpr(psprintf("CAST(%s AS DATE)", expr(ctx, a0).sql), NULL);
	if (strcmp(fn, "timestamp") == 0 && rt == TIMESTAMPOID)
	{
		if (nargs == 1 && t0 == DATEOID)
			return dexpr(psprintf("CAST(%s AS TIMESTAMP)", expr(ctx, a0).sql), NULL);
		if (nargs == 2 && t0 == TIMESTAMPOID && (n = const_int(a1, &ok), ok) && (n == -1 || n == 6))
			return expr(ctx, a0);
	}
	if (nargs == 3 && strcmp(fn, "varchar") == 0 && (n = const_int(a1, &ok), ok) && n == -1)
		return expr(ctx, a0);

	/* Strings. */
	if (nargs == 1 && (strcmp(fn, "lower") == 0 || strcmp(fn, "upper") == 0) && is_str(t0))
	{
		if (lc_ctype_is_c(f->inputcollid))
			fail(ctx, "%s() where LC_CTYPE is C", fn);
		return dexpr(psprintf("%s(%s)", fn, expr(ctx, a0).sql), NULL);
	}
	if (nargs == 1 && (strcmp(fn, "length") == 0 || strcmp(fn, "char_length") == 0 ||
					   strcmp(fn, "character_length") == 0) && is_str(t0))
		return dexpr(psprintf("CAST(length(%s) AS INTEGER)", rtrim_if_bpchar(t0, expr(ctx, a0).sql)), NULL);
	if (nargs == 1 && strcmp(fn, "octet_length") == 0 && t0 != BPCHAROID && is_str(t0))
		return dexpr(psprintf("CAST(strlen(%s) AS INTEGER)", expr(ctx, a0).sql), NULL);
	if ((strcmp(fn, "btrim") == 0 || strcmp(fn, "ltrim") == 0 || strcmp(fn, "rtrim") == 0) &&
		nargs <= 2 && t0 == TEXTOID)
	{
		const char *f2 = strcmp(fn, "btrim") == 0 ? "trim" : fn;

		return dexpr(psprintf("%s(%s, %s)", f2, expr(ctx, a0).sql, nargs == 2 ? expr(ctx, a1).sql : "' '"), NULL);
	}
	if ((strcmp(fn, "substr") == 0 || strcmp(fn, "substring") == 0) && t0 == TEXTOID && nargs >= 2 &&
		exprType(a1) == INT4OID)
	{
		int			start = const_int(a1, &ok);

		if (ok && start >= 1)
		{
			if (nargs == 2)
				return dexpr(psprintf("substring(%s, %d)", expr(ctx, a0).sql, start), NULL);
			if (nargs == 3 && (n = const_int(lthird(f->args), &ok), ok) && n >= 0)
				return dexpr(psprintf("substring(%s, %d, %d)", expr(ctx, a0).sql, start, n), NULL);
		}
	}
	if (nargs == 2 && (strcmp(fn, "strpos") == 0 || strcmp(fn, "position") == 0) && t0 == TEXTOID &&
		exprType(a1) == TEXTOID)
		return dexpr(psprintf("CAST(strpos(%s, %s) AS INTEGER)", expr(ctx, a0).sql, expr(ctx, a1).sql), NULL);
	if (nargs == 3 && strcmp(fn, "replace") == 0 && t0 == TEXTOID)
		return dexpr(psprintf("replace(%s, %s, %s)", expr(ctx, a0).sql, expr(ctx, a1).sql,
							  expr(ctx, lthird(f->args)).sql), NULL);
	if (nargs == 2 && (strcmp(fn, "left") == 0 || strcmp(fn, "right") == 0) && t0 == TEXTOID &&
		(n = const_int(a1, &ok), ok) && n >= 0)
		return dexpr(psprintf("%s(%s, %d)", fn, expr(ctx, a0).sql, n), NULL);
	if (strcmp(fn, "concat") == 0 && nargs >= 1)
	{
		StringInfoData buf;
		ListCell   *lc;

		initStringInfo(&buf);
		appendStringInfoString(&buf, "concat(");
		foreach(lc, f->args)
		{
			Node	   *a = lfirst(lc);
			Oid			t = exprType(a);
			char	   *s;

			if (is_str(t))
				s = expr(ctx, a).sql;
			else if (is_int(t))
				s = psprintf("CAST(%s AS VARCHAR)", expr(ctx, a).sql);
			else
				fail(ctx, "concat() of %s", format_type_be(t));
			appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "", s);
		}
		appendStringInfoChar(&buf, ')');
		return dexpr(buf.data, NULL);
	}

	/* Numbers. */
	if (nargs == 1 && strcmp(fn, "abs") == 0 && (is_int(t0) || is_float(t0) || is_num(t0)))
	{
		A = expr(ctx, a0);
		return dexpr(psprintf("abs(%s)", A.sql), A.scale);
	}
	if (strcmp(fn, "round") == 0 && nargs >= 1)
	{
		A = expr_numtext(ctx, a0);
		if (A.numtext)
		{
			/* VARCHAR to DECIMAL rounds half away from zero, as Postgres's round() does. */
			n = nargs == 1 ? 0 : const_int(a1, &ok);
			if (nargs == 1 || (ok && n >= 0 && n <= 18))
				return dexpr(psprintf("CAST(%s AS DECIMAL(38,%d))", A.sql, n), psprintf("%d", n));
			fail(ctx, "round() of a numeric division to a scale that is not a constant");
		}
		if (t0 == FLOAT8OID && nargs == 1)
			return dexpr(psprintf("round_even(%s, 0)", A.sql), NULL);
		if (is_num(t0) && nargs == 1)
			return dexpr(psprintf("round(%s, 0)", A.sql), "0");
		if (is_num(t0) && nargs == 2 && (n = const_int(a1, &ok), ok) && n >= 0 && n <= 18)
			return dexpr(psprintf("round(%s, %d)", A.sql, n), psprintf("%d", n));
	}
	if (nargs == 1 && (strcmp(fn, "floor") == 0 || strcmp(fn, "ceil") == 0 || strcmp(fn, "ceiling") == 0))
	{
		A = expr(ctx, a0);
		if (t0 == FLOAT8OID)
			return dexpr(psprintf("%s(%s)", fn, A.sql), NULL);
		if (is_num(t0))
			return dexpr(psprintf("%s(%s)", fn, A.sql), "0");
	}

	/* Dates and times. */
	if (nargs == 2 && strcmp(fn, "date_trunc") == 0 && exprType(a1) == TIMESTAMPOID && const_text(a0))
	{
		char	   *field = str_tolower(const_text(a0), strlen(const_text(a0)), DEFAULT_COLLATION_OID);
		static const char *const fields[] = {"millennium", "century", "decade", "year", "quarter", "month",
		"week", "day", "hour", "minute", "second", "milliseconds", "microseconds", NULL};

		if (strcmp(field, "century") == 0 || strcmp(field, "millennium") == 0)
		{
			/*
			 * Postgres's centuries and millennia start at year 1 (2001-01-01), DuckDB's at 2000;
			 * the years are astronomical in both (0 is 1 BC). As timestamp_trunc computes them.
			 */
			int			n = field[0] == 'c' ? 100 : 1000;
			char	   *y = psprintf("year(%s)", expr(ctx, a1).sql);

			return dexpr(psprintf("make_timestamp(CASE WHEN %s > 0 THEN ((%s + %d) // %d) * %d - %d "
								  "ELSE -((%d - (%s - 1)) // %d) * %d + 1 END, 1, 1, 0, 0, 0)",
								  y, y, n - 1, n, n, n - 1, n - 1, y, n, n), NULL);
		}
		for (int i = 0; fields[i]; i++)
			if (strcmp(field, fields[i]) == 0)
				return dexpr(psprintf("date_trunc('%s', %s)", field, expr(ctx, a1).sql), NULL);
	}
	if (nargs == 2 && strcmp(fn, "extract") == 0 && const_text(a0) &&
		(exprType(a1) == DATEOID || exprType(a1) == TIMESTAMPOID))
	{
		char	   *field = str_tolower(const_text(a0), strlen(const_text(a0)), DEFAULT_COLLATION_OID);
		static const char *const date_fields[] = {"year", "month", "day", "quarter", "dow", "isodow",
		"doy", "week", "isoyear", "decade", "century", "millennium", NULL};
		static const char *const time_fields[] = {"hour", "minute", NULL};

		for (int i = 0; date_fields[i]; i++)
			if (strcmp(field, date_fields[i]) == 0)
				return dexpr(psprintf("CAST(date_part('%s', %s) AS BIGINT)", field, expr(ctx, a1).sql), "0");
		for (int i = 0; time_fields[i] && exprType(a1) == TIMESTAMPOID; i++)
			if (strcmp(field, time_fields[i]) == 0)
				return dexpr(psprintf("CAST(date_part('%s', %s) AS BIGINT)", field, expr(ctx, a1).sql), "0");
	}
	/* AT TIME ZONE: DuckDB's ICU has the same zone database; an unknown zone is an error there. */
	if (nargs == 2 && strcmp(fn, "timezone") == 0 && is_str(t0) &&
		((exprType(a1) == TIMESTAMPOID && rt == TIMESTAMPTZOID) || (exprType(a1) == TIMESTAMPTZOID && rt == TIMESTAMPOID)))
	{
		char	   *zone = const_text(a0);

		if (zone && strcmp(zone, "UTC") != 0 && strcmp(zone, "GMT") != 0 && strchr(zone, '/') == NULL)
			fail(ctx, "time zone '%s'", zone);
		return dexpr(psprintf("timezone(%s, %s)", expr(ctx, a0).sql, expr(ctx, a1).sql), NULL);
	}
	if (nargs == 2 && strcmp(fn, "to_char") == 0 && const_text(a1))
	{
		Node	   *v = a0;
		char	   *fmt;

		/* to_char(date) is to_char(date::timestamptz), which prints the date's own fields. */
		if (IsA(v, FuncExpr) && list_length(((FuncExpr *) v)->args) == 1 && exprType(v) == TIMESTAMPTZOID &&
			exprType(linitial(((FuncExpr *) v)->args)) == DATEOID)
			v = linitial(((FuncExpr *) v)->args);
		if (exprType(v) != TIMESTAMPOID && exprType(v) != DATEOID)
			fail(ctx, "to_char(%s)", format_type_be(exprType(v)));
		fmt = to_char_format(ctx, const_text(a1));
		return dexpr(psprintf("strftime(%s, %s)", expr(ctx, v).sql, quoted(fmt)), NULL);
	}
	if (strcmp(fn, "jsonb_build_object") == 0 && rt == JSONBOID && nargs % 2 == 0)
	{
		StringInfoData buf;
		ListCell   *lc;

		initStringInfo(&buf);
		appendStringInfoString(&buf, "duckpg_jsonb_norm('{'");
		foreach(lc, f->args)
		{
			Node	   *arg = lfirst(lc);
			Oid			t = exprType(arg);
			int			i = foreach_current_index(lc);
			DExpr		e;
			char	   *j;

			if (i % 2 == 0)
			{
				if (!is_str(t) || t == BPCHAROID)
					fail(ctx, "a jsonb_build_object key of type %s", format_type_be(t));
				appendStringInfo(&buf, " || %s || duckpg_json_quote(%s) || ': '", i ? "', '" : "''",
								 expr(ctx, arg).sql);
				continue;
			}
			e = expr(ctx, arg);
			if (is_str(t) && t != BPCHAROID)
				j = psprintf("duckpg_json_quote(%s)", e.sql);
			else if (is_int(t))
				j = psprintf("CAST(%s AS VARCHAR)", e.sql);
			else if (is_num(t))
				j = psprintf("duckpg_numeric_text(CAST(%s AS VARCHAR), %s)", e.sql, e.scale);
			else if (t == BOOLOID)
				j = psprintf("CASE WHEN %s THEN 'true' ELSE 'false' END", e.sql);
			else if (t == JSONBOID)
				j = psprintf("CAST(%s AS VARCHAR)", e.sql);
			else
				fail(ctx, "a jsonb_build_object value of type %s", format_type_be(t));
			appendStringInfo(&buf, " || coalesce(%s, 'null')", j);
		}
		appendStringInfoString(&buf, " || '}')");
		return dexpr(buf.data, NULL);
	}

	fail(ctx, "function %s(%s)", fn, nargs > 0 ? format_type_be(t0) : "");
}

/* ---------------------------------------------------------------- aggregates and windows */

static char *
sort_direction(Ctx *ctx, SortGroupClause *sgc)
{
	Oid			opfamily,
				opcintype;
	int16		strategy;

	if (!get_ordering_op_properties(sgc->sortop, &opfamily, &opcintype, &strategy))
		fail(ctx, "ORDER BY USING");
	return psprintf("%s NULLS %s", strategy == BTGreaterStrategyNumber ? "DESC" : "ASC",
					sgc->nulls_first ? "FIRST" : "LAST");
}

/* The sort key of `sgc` over the target list `tlist`; NULL "ordinal" means use the expression. */
static char *
sort_key(Ctx *ctx, SortGroupClause *sgc, List *tlist, bool ordinal)
{
	TargetEntry *te = get_sortgroupref_tle(sgc->tleSortGroupRef, tlist);
	Oid			t = exprType((Node *) te->expr);
	char	   *key;

	if (!OidIsValid(sgc->sortop))
		fail(ctx, "sorting without an ordering operator");
	if (family(t) == FAM_NONE || OidIsValid(get_element_type(t)))
		fail(ctx, "ORDER BY on %s", format_type_be(t));
	if (family(t) == FAM_STR && !collation_is_c(exprCollation((Node *) te->expr)))
		fail(ctx, "ORDER BY under a collation DuckDB does not have");
	/* Translated even when the ordinal is used: a value DuckDB holds as text cannot be sorted. */
	key = expr(ctx, (Node *) te->expr).sql;
	if (ordinal && !te->resjunk && t != BPCHAROID && t != TIMESTAMPTZOID)
		return psprintf("%d %s", te->resno, sort_direction(ctx, sgc));
	return psprintf("%s %s", rtrim_if_bpchar(t, key), sort_direction(ctx, sgc));
}

/*
 * The ORDER BY of `q`, then its group keys that it does not sort by, ascending with NULLs last.
 * Rows that tie on the ORDER BY then come as from Postgres's sorted GroupAggregate (the plan of
 * small inputs), where DuckDB would give them in any order. Keys DuckDB cannot sort as Postgres
 * does are left out.
 */
static List *
group_tiebreak(Query *q)
{
	List	   *keys = list_copy(q->sortClause);
	ListCell   *lc,
			   *lc2;

	if (q->groupingSets != NIL)
		return keys;
	foreach(lc, q->groupClause)
	{
		SortGroupClause *g = lfirst(lc);
		TargetEntry *te = get_sortgroupref_tle(g->tleSortGroupRef, q->targetList);
		Oid			t = exprType((Node *) te->expr);
		bool		sorted = false;
		SortGroupClause *k;

		foreach(lc2, q->sortClause)
			sorted = sorted || ((SortGroupClause *) lfirst(lc2))->tleSortGroupRef == g->tleSortGroupRef;
		/* A sortable group key's sortop is its "<". */
		if (sorted || !OidIsValid(g->sortop) || family(t) == FAM_NONE || OidIsValid(get_element_type(t)) ||
			t == BPCHAROID || (family(t) == FAM_STR && !collation_is_c(exprCollation((Node *) te->expr))))
			continue;
		k = copyObject(g);
		k->nulls_first = false;
		keys = lappend(keys, k);
	}
	return keys;
}

static char *
sort_list(Ctx *ctx, List *clauses, List *tlist, bool ordinal)
{
	StringInfoData buf;
	ListCell   *lc;

	initStringInfo(&buf);
	foreach(lc, clauses)
		appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "",
						 sort_key(ctx, lfirst(lc), tlist, ordinal));
	return buf.data;
}

/*
 * An aggregate call `fn` over `args` (expressions), with `mods` the text that follows the
 * arguments inside the parentheses (ORDER BY) and `after` the text after them (FILTER,
 * OVER). `distinct` is the DISTINCT keyword or "".
 */
static DExpr
agg_call(Ctx *ctx, Oid fnoid, bool star, List *args, const char *distinct, const char *mods,
		 const char *after, Oid restype, Oid collid)
{
	char	   *fn = func_name(ctx, fnoid);
	int			nargs = list_length(args);
	Oid			t0 = nargs ? exprType(linitial(args)) : InvalidOid;
	DExpr		A = {NULL, NULL};

	if (nargs >= 1)
		A = expr(ctx, linitial(args));
	if (strcmp(fn, "count") == 0)
		return dexpr(psprintf("count(%s%s%s)%s", distinct, star ? "*" : A.sql, mods, after), NULL);
	if (strcmp(fn, "sum") == 0 && nargs == 1)
	{
		if (t0 == INT2OID || t0 == INT4OID)
			return dexpr(psprintf("CAST(sum(%s%s%s)%s AS BIGINT)", distinct, A.sql, mods, after), NULL);
		if (t0 == INT8OID)
			return dexpr(psprintf("sum(%s%s%s)%s", distinct, A.sql, mods, after), "0");
		if (is_float(t0))
			return dexpr(psprintf("CAST(sum(%s%s%s)%s AS %s)", distinct, A.sql, mods, after, ducktype(t0, -1)), NULL);
		if (is_num(t0))
			return dexpr(psprintf("sum(%s%s%s)%s", distinct, A.sql, mods, after),
						 const_scale(A.scale) ? A.scale : psprintf("max(%s%s%s)%s", distinct, A.scale, mods, after));
	}
	if (strcmp(fn, "avg") == 0 && nargs == 1)
	{
		char	   *cnt = psprintf("CAST(count(%s%s%s)%s AS VARCHAR)", distinct, A.sql, mods, after);
		char	   *sum_scale = NULL;
		DExpr		q;

		if (is_float(t0))
			return dexpr(psprintf("(CAST(sum(%s%s%s)%s AS DOUBLE) / count(%s%s%s)%s)",
								  distinct, A.sql, mods, after, distinct, A.sql, mods, after), NULL);
		if (is_int(t0))
			sum_scale = "0";
		else if (is_num(t0))
			sum_scale = const_scale(A.scale) ? A.scale : psprintf("max(%s%s%s)%s", distinct, A.scale, mods, after);
		else
			fail(ctx, "avg(%s)", format_type_be(t0));
		/* numeric_avg and int8_avg divide the sum by the count with numeric division. */
		q = dexpr(psprintf("duckpg_numeric_div(CAST(sum(%s%s%s)%s AS VARCHAR), %s, %s, 0)",
						   distinct, A.sql, mods, after, sum_scale, cnt), NULL);
		q.scale = scale_of_text(q.sql);
		q.numtext = true;
		return q;
	}
	if ((strcmp(fn, "min") == 0 || strcmp(fn, "max") == 0) && nargs == 1)
	{
		int			fam = family(t0);

		if (t0 == BPCHAROID || fam == FAM_NONE || fam == FAM_BOOL || fam == FAM_BYTEA)
			fail(ctx, "%s(%s)", fn, format_type_be(t0));
		if (fam == FAM_STR && !collation_is_c(collid))
			fail(ctx, "%s() under a collation DuckDB does not have", fn);
		if (is_num(t0) && !const_scale(A.scale))
			return dexpr(psprintf("%s(%s%s)%s", fn, A.sql, mods, after),
						 psprintf("arg_%s(%s, %s%s)%s", fn, A.scale, A.sql, mods, after));
		return dexpr(psprintf("%s(%s%s%s)%s", fn, distinct, A.sql, mods, after), A.scale);
	}
	if ((strcmp(fn, "bool_and") == 0 || strcmp(fn, "bool_or") == 0 || strcmp(fn, "every") == 0) && nargs == 1)
		return dexpr(psprintf("%s(%s%s%s)%s", strcmp(fn, "bool_or") == 0 ? "bool_or" : "bool_and",
							  distinct, A.sql, mods, after), NULL);
	if (strcmp(fn, "string_agg") == 0 && nargs == 2 && is_str(t0) && IsA(lsecond(args), Const) &&
		!((Const *) lsecond(args))->constisnull)
		return dexpr(psprintf("string_agg(%s%s, %s%s)%s", distinct, A.sql, expr(ctx, lsecond(args)).sql,
							  mods, after), NULL);
	if (strcmp(fn, "array_agg") == 0 && nargs == 1 && array_elem_ok(t0))
		return dexpr(psprintf("CAST(array_agg(%s%s%s)%s AS %s)", distinct, A.sql, mods, after,
							  ducktype(restype, -1)), NULL);
	fail(ctx, "aggregate %s(%s)", fn, nargs ? format_type_be(t0) : "*");
}

static DExpr
aggref_expr(Ctx *ctx, Aggref *a)
{
	List	   *args = NIL;
	ListCell   *lc;
	char	   *mods = "";
	char	   *after = "";

	if (a->agglevelsup != 0 || a->aggkind != AGGKIND_NORMAL || a->aggdirectargs != NIL || a->aggvariadic)
		fail(ctx, "an aggregate of an outer query, ordered-set or variadic");
	foreach(lc, a->args)
	{
		TargetEntry *te = lfirst(lc);

		if (!te->resjunk)
			args = lappend(args, te->expr);
	}
	if (a->aggorder != NIL)
		mods = psprintf(" ORDER BY %s", sort_list(ctx, a->aggorder, a->args, false));
	if (a->aggfilter)
		after = psprintf(" FILTER (WHERE %s)", expr(ctx, (Node *) a->aggfilter).sql);
	return agg_call(ctx, a->aggfnoid, a->aggstar, args, a->aggdistinct != NIL ? "DISTINCT " : "", mods,
					after, a->aggtype, a->inputcollid);
}

static DExpr
window_expr(Ctx *ctx, WindowFunc *w)
{
	Level	   *lv = linitial(ctx->levels);
	WindowClause *wc = NULL;
	ListCell   *lc;
	StringInfoData over;
	char	   *fn;

	foreach(lc, lv->q->windowClause)
	{
		WindowClause *c = lfirst(lc);

		if (c->winref == w->winref)
			wc = c;
	}
	if (wc == NULL || (wc->frameOptions & FRAMEOPTION_NONDEFAULT) != 0)
		fail(ctx, "a window with a frame clause");
	initStringInfo(&over);
	appendStringInfoString(&over, " OVER (");
	if (wc->partitionClause != NIL)
	{
		appendStringInfoString(&over, "PARTITION BY ");
		foreach(lc, wc->partitionClause)
		{
			TargetEntry *te = get_sortgroupref_tle(((SortGroupClause *) lfirst(lc))->tleSortGroupRef,
												   lv->q->targetList);

			appendStringInfo(&over, "%s%s", foreach_current_index(lc) ? ", " : "",
							 rtrim_if_bpchar(exprType((Node *) te->expr), expr(ctx, (Node *) te->expr).sql));
		}
	}
	if (wc->orderClause != NIL)
		appendStringInfo(&over, "%sORDER BY %s", wc->partitionClause ? " " : "",
						 sort_list(ctx, wc->orderClause, lv->q->targetList, false));
	appendStringInfoChar(&over, ')');

	fn = func_name(ctx, w->winfnoid);
	if (!w->winagg)
	{
		if ((strcmp(fn, "row_number") == 0 || strcmp(fn, "rank") == 0 || strcmp(fn, "dense_rank") == 0) &&
			w->args == NIL)
			return dexpr(psprintf("%s()%s", fn, over.data), NULL);
		fail(ctx, "window function %s", fn);
	}
	return agg_call(ctx, w->winfnoid, w->winstar, w->args, "", "",
					w->aggfilter ? psprintf(" FILTER (WHERE %s)%s", expr(ctx, (Node *) w->aggfilter).sql, over.data) : over.data,
					w->wintype, w->inputcollid);
}

/* ---------------------------------------------------------------- other expressions */

static DExpr
var_expr(Ctx *ctx, Var *v)
{
	Level	   *lv;
	RangeTblEntry *rte;

	if (v->varlevelsup >= (Index) list_length(ctx->levels))
		fail(ctx, "a variable of an unknown level");
	lv = list_nth(ctx->levels, v->varlevelsup);
	if (v->varno < 1 || v->varno > list_length(lv->q->rtable) || v->varattno <= 0)
		fail(ctx, "a whole-row or system column");
	rte = rt_fetch(v->varno, lv->q->rtable);
	switch (rte->rtekind)
	{
		case RTE_RELATION:
			{
				char	   *sql = psprintf("q%d_%d.a%d", lv->id, v->varno, v->varattno);

				if (!type_ok(v->vartype))
					fail(ctx, "a column of type %s", format_type_be(v->vartype));
				if (is_num(v->vartype))
				{
					int			s = typmod_scale(v->vartypmod);

					if (s == -2)
						fail(ctx, "numeric with more than 38 digits");
					if (s >= 0)
						return dexpr(sql, psprintf("%d", s));
					/*
					 * No typmod: DuckDB keeps the text, whose scale is the value's own. A value
					 * that DECIMAL(38,18) cannot hold exactly makes Postgres run the query
					 * (duckpg_numeric_fit, see query.c).
					 */
					return dexpr(psprintf("CAST(duckpg_numeric_fit(%s) AS DECIMAL(38,18))", sql), scale_of_text(sql));
				}
				return dexpr(sql, NULL);
			}
		case RTE_SUBQUERY:
		case RTE_CTE:
		case RTE_VALUES:
			{
				OutInfo    *out = lv->rte_out[v->varno];
				ColOut	   *col;
				char	   *sql;

				if (out == NULL || v->varattno > out->n)
					fail(ctx, "a column of an untranslated subquery");
				col = &out->cols[v->varattno - 1];
				sql = psprintf("q%d_%d.c%d", lv->id, v->varno, v->varattno);
				if (!is_num(v->vartype))
					return dexpr(sql, NULL);
				return dexpr(sql, col->scale ? col->scale : psprintf("q%d_%d.c%d_s", lv->id, v->varno, v->varattno));
			}
		case RTE_JOIN:
			{
				Node	   *alias;
				List	   *saved = ctx->levels;
				DExpr		e;

				if (v->varattno > list_length(rte->joinaliasvars) ||
					(alias = list_nth(rte->joinaliasvars, v->varattno - 1)) == NULL)
					fail(ctx, "a dropped join column");
				ctx->levels = list_copy_tail(saved, v->varlevelsup);
				e = expr(ctx, alias);
				ctx->levels = saved;
				return e;
			}
		default:
			fail(ctx, "a range table entry of kind %d", (int) rte->rtekind);
	}
}

/* The elements of an array operand of IN / ANY / ALL, or NIL when it is not a list of values. */
static List *
array_elements(Ctx *ctx, Node *arr, bool *is_list)
{
	List	   *out = NIL;

	*is_list = false;
	/*
	 * `varchar_col IN ('a', 'b')`: a varchar[] list coerced to text[] element by element,
	 * each element only relabelled (no function), so the values stay as they are.
	 */
	for (;;)
	{
		if (IsA(arr, RelabelType))
			arr = (Node *) ((RelabelType *) arr)->arg;
		else if (IsA(arr, ArrayCoerceExpr))
		{
			Node	   *e = (Node *) ((ArrayCoerceExpr *) arr)->elemexpr;

			while (IsA(e, RelabelType))
				e = (Node *) ((RelabelType *) e)->arg;
			if (!IsA(e, CaseTestExpr))
				break;
			arr = (Node *) ((ArrayCoerceExpr *) arr)->arg;
		}
		else
			break;
	}
	if (IsA(arr, ArrayExpr) && !((ArrayExpr *) arr)->multidims)
	{
		ListCell   *lc;

		*is_list = true;
		foreach(lc, ((ArrayExpr *) arr)->elements)
			out = lappend(out, lfirst(lc));
		return out;
	}
	if (IsA(arr, Const) && !((Const *) arr)->constisnull)
	{
		Const	   *c = (Const *) arr;
		ArrayType  *a = DatumGetArrayTypeP(c->constvalue);
		Oid			elem = ARR_ELEMTYPE(a);
		int16		typlen;
		bool		typbyval;
		char		typalign;
		Datum	   *values;
		bool	   *nulls;
		int			n;

		if (ARR_NDIM(a) > 1)
			return NIL;
		get_typlenbyvalalign(elem, &typlen, &typbyval, &typalign);
		deconstruct_array(a, elem, typlen, typbyval, typalign, &values, &nulls, &n);
		*is_list = true;
		for (int i = 0; i < n; i++)
			out = lappend(out, makeConst(elem, -1, c->constcollid, typlen, values[i], nulls[i], typbyval));
	}
	return out;
}

static DExpr
scalar_array_expr(Ctx *ctx, ScalarArrayOpExpr *s)
{
	OpInfo		op = op_info(s->opno);
	Node	   *l = linitial(s->args);
	Node	   *arr = lsecond(s->args);
	Oid			lt = exprType(l);
	Oid			et = get_element_type(exprType(arr));
	bool		is_list;
	List	   *elems;
	DExpr		L;
	StringInfoData buf;
	ListCell   *lc;

	if (!op.builtin || !OidIsValid(et))
		fail(ctx, "an IN / ANY / ALL operator that is not built in");
	elems = array_elements(ctx, arr, &is_list);
	L = expr(ctx, l);
	if (!is_list)
	{
		/* An array computed by Postgres when the query runs (a parameter). */
		bool		eq = strcmp(op.name, "=") == 0 && s->useOr;
		bool		ne = strcmp(op.name, "<>") == 0 && !s->useOr;

		if (!(eq || ne) || !pg_evaluable(arr) || lt == BPCHAROID || !array_elem_ok(et))
			fail(ctx, "%s %s of an array expression", op.name, s->useOr ? "ANY" : "ALL");
		check_comparison(ctx, "=", lt, et, s->inputcollid);
		{
			char	   *A = expr(ctx, arr).sql;

			/* A NULL array gives NULL, as in Postgres (unnest of NULL would be no rows). */
			return dexpr(psprintf("(CASE WHEN (%s) IS NULL THEN CAST(NULL AS BOOLEAN) ELSE (%s(%s IN (SELECT unnest(%s)))) END)",
								  A, ne ? "NOT " : "", L.sql, A), NULL);
		}
	}
	if (elems == NIL)
		return dexpr(s->useOr ? "false" : "true", NULL);
	initStringInfo(&buf);
	if (lt != BPCHAROID && ((strcmp(op.name, "=") == 0 && s->useOr) || (strcmp(op.name, "<>") == 0 && !s->useOr)))
	{
		check_comparison(ctx, "=", lt, et, s->inputcollid);
		appendStringInfo(&buf, "(%s %sIN (", L.sql, s->useOr ? "" : "NOT ");
		foreach(lc, elems)
			appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "", expr(ctx, lfirst(lc)).sql);
		appendStringInfoString(&buf, "))");
		return dexpr(buf.data, NULL);
	}
	appendStringInfoChar(&buf, '(');
	foreach(lc, elems)
		appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? (s->useOr ? " OR " : " AND ") : "",
						 binop(ctx, op.name, lt, L, et, expr(ctx, lfirst(lc)), s->inputcollid, BOOLOID).sql);
	appendStringInfoChar(&buf, ')');
	return dexpr(buf.data, NULL);
}

/*
 * A one-column subquery whose values are compared (IN / ANY / ALL). A numeric whose scale comes
 * from the rows has its scale as a second column (c1_s), which a comparison does not need.
 */
static char *
subquery_value(Ctx *ctx, Query *sub, OutInfo **outp)
{
	char	   *sql = deparse_query(ctx, sub, NIL, false, false, outp);
	OutInfo    *out = *outp;

	if (out->n != 1)
		fail(ctx, "a subquery of %d columns", out->n);
	if (is_num(out->cols[0].type) && out->cols[0].scale == NULL)
		return psprintf("SELECT c1 FROM (%s) AS sub_v", sql);
	return sql;
}

static DExpr
sublink_expr(Ctx *ctx, SubLink *s)
{
	Query	   *sub = (Query *) s->subselect;
	OutInfo    *out;
	char	   *sql;

	switch (s->subLinkType)
	{
		case EXISTS_SUBLINK:
			sql = deparse_query(ctx, sub, NIL, false, false, &out);
			return dexpr(psprintf("(EXISTS (%s))", sql), NULL);
		case ANY_SUBLINK:
		case ALL_SUBLINK:
			{
				OpExpr	   *op = (OpExpr *) s->testexpr;
				OpInfo		info;
				Param	   *p;
				Node	   *l;
				Oid			lt,
							rt;
				DExpr		L;

				if (op == NULL || !IsA(op, OpExpr) || list_length(op->args) != 2 ||
					!IsA(lsecond(op->args), Param))
					fail(ctx, "a multi-column IN / ANY / ALL subquery");
				p = lsecond(op->args);
				if (p->paramkind != PARAM_SUBLINK || p->paramid != 1)
					fail(ctx, "an IN / ANY / ALL subquery of an unusual shape");
				info = op_info(op->opno);
				l = linitial(op->args);
				lt = exprType(l);
				rt = p->paramtype;
				if (!info.builtin || !is_comparison(info.name) || lt == BPCHAROID || rt == BPCHAROID)
					fail(ctx, "%s ANY / ALL subquery", info.name);
				check_comparison(ctx, info.name, lt, rt, op->inputcollid);
				L = expr(ctx, l);
				sql = subquery_value(ctx, sub, &out);
				if (strcmp(info.name, "=") == 0 && s->subLinkType == ANY_SUBLINK)
					return dexpr(psprintf("(%s IN (%s))", L.sql, sql), NULL);
				return dexpr(psprintf("(%s %s %s (%s))", L.sql, info.name,
									  s->subLinkType == ANY_SUBLINK ? "ANY" : "ALL", sql), NULL);
			}
		case EXPR_SUBLINK:
			{
				Oid			t;

				char	   *full = deparse_query(ctx, sub, NIL, false, false, &out);

				if (out->n != 1)
					fail(ctx, "a subquery of %d columns", out->n);
				t = out->cols[0].type;
				if (!is_num(t))
					return dexpr(psprintf("(%s)", full), NULL);
				if (out->cols[0].scale)
					return dexpr(psprintf("(%s)", full), out->cols[0].scale);
				/* The scale comes from the rows: the subquery gives it as a second column, c1_s. */
				return dexpr(psprintf("(SELECT c1 FROM (%s) AS sub_v)", full),
							 psprintf("(SELECT c1_s FROM (%s) AS sub_s)", full));
			}
		default:
			fail(ctx, "a subquery of kind %d", (int) s->subLinkType);
	}
}

static char *
scales_case(List *conds, List *scales, char *else_scale)
{
	bool		same = true;
	char	   *first = scales != NIL ? linitial(scales) : else_scale;
	ListCell   *lc,
			   *lc2;
	StringInfoData buf;

	foreach(lc, scales)
		same = same && const_scale(lfirst(lc)) && const_scale(first) && strcmp(lfirst(lc), first) == 0;
	same = same && const_scale(else_scale) && const_scale(first) && strcmp(else_scale, first) == 0;
	if (same)
		return first;
	initStringInfo(&buf);
	appendStringInfoString(&buf, "CASE");
	forboth(lc, conds, lc2, scales)
		appendStringInfo(&buf, " WHEN %s THEN %s", (char *) lfirst(lc), (char *) lfirst(lc2));
	appendStringInfo(&buf, " ELSE %s END", else_scale);
	return buf.data;
}

/*
 * Translates `node`. Numeric division, and multiplication of values whose scale differs from row
 * to row, give Postgres's exact result only as text (a "numtext" DExpr, from duckpg_numeric_div
 * or duckpg_numeric_mul), so only callers that read it as text take one
 * (expr_numtext): the output columns and round(). Anywhere else the query stays with Postgres.
 */
static DExpr expr_inner(Ctx *ctx, Node *node);

static DExpr
expr(Ctx *ctx, Node *node)
{
	bool		ok = ctx->numtext_ok;
	DExpr		e;

	ctx->numtext_ok = false;
	e = expr_inner(ctx, node);
	ctx->numtext_ok = ok;
	if (e.numtext && !ok)
		fail(ctx, "a numeric division or product whose result is used in another expression");
	return e;
}

static DExpr
expr_numtext(Ctx *ctx, Node *node)
{
	bool		ok = ctx->numtext_ok;
	DExpr		e;

	ctx->numtext_ok = true;
	e = expr(ctx, node);
	ctx->numtext_ok = ok;
	return e;
}

static DExpr
expr_inner(Ctx *ctx, Node *node)
{
	Oid			type;

	if (node == NULL)
		fail(ctx, "an empty expression");
	check_stack_depth();
	CHECK_FOR_INTERRUPTS();
	type = exprType(node);
	if (IsA(node, Const))
		return const_expr(ctx, (Const *) node);
	if (type_ok(type) && pg_evaluable(node))
		return evaluated(ctx, node);

	switch (nodeTag(node))
	{
		case T_Var:
			return var_expr(ctx, (Var *) node);
		case T_OpExpr:
			{
				OpExpr	   *o = (OpExpr *) node;

				return op_expr(ctx, o->opno, o->args, o->inputcollid, o->opresulttype);
			}
		case T_DistinctExpr:
			{
				OpExpr	   *o = (OpExpr *) node;
				OpInfo		info = op_info(o->opno);
				Node	   *l = linitial(o->args),
						   *r = lsecond(o->args);

				if (!info.builtin || strcmp(info.name, "=") != 0)
					fail(ctx, "IS DISTINCT FROM with a user operator");
				check_comparison(ctx, "=", exprType(l), exprType(r), o->inputcollid);
				return dexpr(psprintf("(%s IS DISTINCT FROM %s)",
									  rtrim_if_bpchar(exprType(l), expr(ctx, l).sql),
									  rtrim_if_bpchar(exprType(r), expr(ctx, r).sql)), NULL);
			}
		case T_NullIfExpr:
			{
				OpExpr	   *o = (OpExpr *) node;
				OpInfo		info = op_info(o->opno);
				Node	   *l = linitial(o->args),
						   *r = lsecond(o->args);
				DExpr		L,
							cmp;

				if (!info.builtin || strcmp(info.name, "=") != 0)
					fail(ctx, "NULLIF with a user operator");
				L = expr(ctx, l);
				cmp = binop(ctx, "=", exprType(l), L, exprType(r), expr(ctx, r), o->inputcollid, BOOLOID);
				return dexpr(psprintf("(CASE WHEN %s THEN NULL ELSE %s END)", cmp.sql, L.sql), L.scale);
			}
		case T_FuncExpr:
			return func_expr(ctx, (FuncExpr *) node);
		case T_BoolExpr:
			{
				BoolExpr   *b = (BoolExpr *) node;
				StringInfoData buf;
				ListCell   *lc;

				initStringInfo(&buf);
				if (b->boolop == NOT_EXPR)
					return dexpr(psprintf("(NOT %s)", expr(ctx, linitial(b->args)).sql), NULL);
				appendStringInfoChar(&buf, '(');
				foreach(lc, b->args)
					appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? (b->boolop == AND_EXPR ? " AND " : " OR ") : "",
									 expr(ctx, lfirst(lc)).sql);
				appendStringInfoChar(&buf, ')');
				return dexpr(buf.data, NULL);
			}
		case T_NullTest:
			{
				NullTest   *n = (NullTest *) node;

				if (n->argisrow || !type_ok(exprType((Node *) n->arg)))
					fail(ctx, "IS NULL on a row");
				return dexpr(psprintf("(%s IS %sNULL)", expr(ctx, (Node *) n->arg).sql,
									  n->nulltesttype == IS_NOT_NULL ? "NOT " : ""), NULL);
			}
		case T_BooleanTest:
			{
				BooleanTest *b = (BooleanTest *) node;
				char	   *a = expr(ctx, (Node *) b->arg).sql;

				switch (b->booltesttype)
				{
					case IS_TRUE:
						return dexpr(psprintf("coalesce(%s, false)", a), NULL);
					case IS_NOT_TRUE:
						return dexpr(psprintf("(NOT coalesce(%s, false))", a), NULL);
					case IS_FALSE:
						return dexpr(psprintf("coalesce(NOT %s, false)", a), NULL);
					case IS_NOT_FALSE:
						return dexpr(psprintf("coalesce(%s, true)", a), NULL);
					case IS_UNKNOWN:
						return dexpr(psprintf("(%s IS NULL)", a), NULL);
					case IS_NOT_UNKNOWN:
						return dexpr(psprintf("(%s IS NOT NULL)", a), NULL);
				}
				break;
			}
		case T_CollateExpr:
			{
				CollateExpr *ce = (CollateExpr *) node;

				if (!lc_collate_is_c(ce->collOid))
					fail(ctx, "COLLATE with a collation DuckDB does not have");
				return expr(ctx, (Node *) ce->arg);
			}
		case T_RelabelType:
			{
				RelabelType *r = (RelabelType *) node;
				Oid			from = exprType((Node *) r->arg);

				if (!type_ok(r->resulttype) || (family(from) != family(r->resulttype)) ||
					(from == BPCHAROID) != (r->resulttype == BPCHAROID))
					fail(ctx, "a relabeling from %s to %s", format_type_be(from), format_type_be(r->resulttype));
				return expr(ctx, (Node *) r->arg);
			}
		case T_CoerceViaIO:
			{
				CoerceViaIO *c = (CoerceViaIO *) node;
				Oid			from = exprType((Node *) c->arg);
				DExpr		A;

				if (c->resulttype != TEXTOID && c->resulttype != VARCHAROID)
					fail(ctx, "a conversion to %s", format_type_be(c->resulttype));
				A = expr(ctx, (Node *) c->arg);
				if (is_int(from) || from == UUIDOID || ((from == DATEOID || from == TIMESTAMPOID) && DateStyle == USE_ISO_DATES))
					return dexpr(psprintf("CAST(%s AS VARCHAR)", A.sql), NULL);
				if (from == BOOLOID)
					return dexpr(psprintf("(CASE WHEN %s THEN 't' WHEN NOT %s THEN 'f' END)", A.sql, A.sql), NULL);
				if (is_num(from) && const_scale(A.scale))
					return dexpr(psprintf("CAST(CAST(%s AS DECIMAL(38,%s)) AS VARCHAR)", A.sql, A.scale), NULL);
				fail(ctx, "a conversion of %s to text", format_type_be(from));
			}
		case T_CaseExpr:
			{
				CaseExpr   *c = (CaseExpr *) node;
				DExpr	   *saved = ctx->case_test;
				DExpr		arg;
				StringInfoData buf;
				List	   *conds = NIL,
						   *scales = NIL;
				ListCell   *lc;
				DExpr		def;

				if (c->arg)
				{
					arg = expr(ctx, (Node *) c->arg);
					ctx->case_test = &arg;
				}
				initStringInfo(&buf);
				appendStringInfoString(&buf, "(CASE");
				foreach(lc, c->args)
				{
					CaseWhen   *w = lfirst(lc);
					char	   *cond = expr(ctx, (Node *) w->expr).sql;
					DExpr		res;

					ctx->case_test = saved;
					res = expr(ctx, (Node *) w->result);
					if (c->arg)
						ctx->case_test = &arg;
					appendStringInfo(&buf, " WHEN %s THEN %s", cond, res.sql);
					conds = lappend(conds, cond);
					scales = lappend(scales, res.scale);
				}
				ctx->case_test = saved;
				def = c->defresult ? expr(ctx, (Node *) c->defresult) : dexpr("NULL", "0");
				appendStringInfo(&buf, " ELSE %s END)", def.sql);
				if (!is_num(c->casetype))
					return dexpr(buf.data, NULL);
				return dexpr(buf.data, scales_case(conds, scales, def.scale));
			}
		case T_CaseTestExpr:
			if (ctx->case_test == NULL)
				fail(ctx, "a CASE value outside its CASE");
			return *ctx->case_test;
		case T_CoalesceExpr:
			{
				CoalesceExpr *c = (CoalesceExpr *) node;
				StringInfoData buf;
				List	   *conds = NIL,
						   *scales = NIL;
				ListCell   *lc;
				DExpr		last = {NULL, NULL};

				initStringInfo(&buf);
				appendStringInfoString(&buf, "COALESCE(");
				foreach(lc, c->args)
				{
					DExpr		e = expr(ctx, lfirst(lc));

					appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "", e.sql);
					if (lnext(c->args, lc) != NULL)
					{
						conds = lappend(conds, psprintf("%s IS NOT NULL", e.sql));
						scales = lappend(scales, e.scale);
					}
					last = e;
				}
				appendStringInfoChar(&buf, ')');
				if (!is_num(c->coalescetype))
					return dexpr(buf.data, NULL);
				return dexpr(buf.data, scales_case(conds, scales, last.scale));
			}
		case T_MinMaxExpr:
			{
				MinMaxExpr *m = (MinMaxExpr *) node;
				StringInfoData buf;
				ListCell   *lc;
				char	   *first_scale = NULL;
				bool		same_scale = true;

				if (family(m->minmaxtype) == FAM_NONE || m->minmaxtype == BPCHAROID ||
					(family(m->minmaxtype) == FAM_STR && !collation_is_c(m->inputcollid)))
					fail(ctx, "GREATEST / LEAST of %s", format_type_be(m->minmaxtype));
				initStringInfo(&buf);
				appendStringInfo(&buf, "%s(", m->op == IS_GREATEST ? "greatest" : "least");
				List	   *vals = NIL,
						   *scales = NIL;

				foreach(lc, m->args)
				{
					DExpr		e = expr(ctx, lfirst(lc));

					appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "", e.sql);
					if (first_scale == NULL)
						first_scale = e.scale;
					same_scale = same_scale && const_scale(e.scale) && strcmp(e.scale, first_scale) == 0;
					vals = lappend(vals, e.sql);
					scales = lappend(scales, e.scale);
				}
				appendStringInfoChar(&buf, ')');
				if (!is_num(m->minmaxtype))
					return dexpr(buf.data, NULL);
				if (same_scale)
					return dexpr(buf.data, first_scale);
				{
					/*
					 * Postgres returns the first argument equal to the result, with that
					 * argument's own scale: greatest(1.00, 0) is 1.00.
					 */
					List	   *conds = NIL;
					ListCell   *lv;

					foreach(lv, vals)
						conds = lappend(conds, psprintf("(%s) = %s", (char *) lfirst(lv), buf.data));
					return dexpr(buf.data, scales_case(conds, scales, "0"));
				}
			}
		case T_ScalarArrayOpExpr:
			return scalar_array_expr(ctx, (ScalarArrayOpExpr *) node);
		case T_SubLink:
			return sublink_expr(ctx, (SubLink *) node);
		case T_Aggref:
			return aggref_expr(ctx, (Aggref *) node);
		case T_WindowFunc:
			return window_expr(ctx, (WindowFunc *) node);
		case T_ArrayExpr:
			{
				ArrayExpr  *a = (ArrayExpr *) node;
				StringInfoData buf;
				ListCell   *lc;

				if (a->multidims || !type_ok(a->array_typeid))
					fail(ctx, "an array of %s", format_type_be(a->element_typeid));
				initStringInfo(&buf);
				appendStringInfoString(&buf, "CAST([");
				foreach(lc, a->elements)
					appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "", expr(ctx, lfirst(lc)).sql);
				appendStringInfo(&buf, "] AS %s)", ducktype(a->array_typeid, -1));
				return dexpr(buf.data, NULL);
			}
		default:
			break;
	}
	fail(ctx, "an expression of kind %d", (int) nodeTag(node));
}

/* ---------------------------------------------------------------- FROM */

static OutInfo *
make_out(int n)
{
	OutInfo    *o = palloc0(sizeof(OutInfo));

	o->n = n;
	o->cols = palloc0(sizeof(ColOut) * Max(n, 1));
	return o;
}

static char *
from_item(Ctx *ctx, Level *lv, Node *n)
{
	if (IsA(n, RangeTblRef))
	{
		int			idx = ((RangeTblRef *) n)->rtindex;
		RangeTblEntry *rte = rt_fetch(idx, lv->q->rtable);

		switch (rte->rtekind)
		{
			case RTE_RELATION:
				if (rte->tablesample || rte->securityQuals != NIL)
					fail(ctx, "TABLESAMPLE or row security");
				if (!duckpg_is_compat_relation(rte->relid))
					fail(ctx, "table %u is not a compat table", rte->relid);
				ctx->nrels++;
				return psprintf("r%u AS q%d_%d", rte->relid, lv->id, idx);
			case RTE_SUBQUERY:
				{
					OutInfo    *o;
					char	   *sql;

					if (rte->securityQuals != NIL)
						fail(ctx, "row security");
					sql = deparse_query(ctx, rte->subquery, NIL, false, false, &o);
					lv->rte_out[idx] = o;
					return psprintf("%s(%s) AS q%d_%d", rte->lateral ? "LATERAL " : "", sql, lv->id, idx);
				}
			case RTE_CTE:
				{
					Level	   *owner;
					ListCell   *lc;

					if (rte->ctelevelsup >= (Index) list_length(ctx->levels))
						fail(ctx, "a CTE of an unknown level");
					owner = list_nth(ctx->levels, rte->ctelevelsup);
					foreach(lc, owner->ctes)
					{
						CteInfo    *ci = lfirst(lc);

						if (strcmp(ci->name, rte->ctename) == 0 && ci->out != NULL)
						{
							lv->rte_out[idx] = ci->out;
							return psprintf("%s AS q%d_%d", ci->sqlname, lv->id, idx);
						}
					}
					fail(ctx, "an unknown CTE");
				}
			case RTE_VALUES:
				{
					StringInfoData buf;
					ListCell   *row;
					int			ncols = list_length(rte->coltypes);
					OutInfo    *o = make_out(ncols);
					ListCell   *lc;
					bool		any_num = false;

					initStringInfo(&buf);
					appendStringInfoString(&buf, "(VALUES ");
					foreach(row, rte->values_lists)
					{
						StringInfoData scales;

						initStringInfo(&scales);
						appendStringInfo(&buf, "%s(", foreach_current_index(row) ? ", " : "");
						foreach(lc, (List *) lfirst(row))
						{
							DExpr		e = expr(ctx, lfirst(lc));
							Oid			t = exprType(lfirst(lc));

							if (!type_ok(t))
								fail(ctx, "VALUES of type %s", format_type_be(t));
							appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "", e.sql);
							if (is_num(t))
								appendStringInfo(&scales, ", %s", e.scale);
						}
						appendStringInfo(&buf, "%s)", scales.data);
					}
					appendStringInfo(&buf, ") AS q%d_%d(", lv->id, idx);
					for (int i = 0; i < ncols; i++)
					{
						o->cols[i].type = list_nth_oid(rte->coltypes, i);
						appendStringInfo(&buf, "%sc%d", i ? ", " : "", i + 1);
					}
					for (int i = 0; i < ncols; i++)
						if (is_num(o->cols[i].type))
						{
							appendStringInfo(&buf, ", c%d_s", i + 1);
							any_num = true;
						}
					(void) any_num;
					appendStringInfoChar(&buf, ')');
					lv->rte_out[idx] = o;
					return buf.data;
				}
			default:
				fail(ctx, "a FROM item of kind %d", (int) rte->rtekind);
		}
	}
	if (IsA(n, JoinExpr))
	{
		JoinExpr   *j = (JoinExpr *) n;
		const char *jt;
		char	   *l,
				   *r;

		switch (j->jointype)
		{
			case JOIN_INNER:
				jt = "JOIN";
				break;
			case JOIN_LEFT:
				jt = "LEFT JOIN";
				break;
			case JOIN_RIGHT:
				jt = "RIGHT JOIN";
				break;
			case JOIN_FULL:
				jt = "FULL JOIN";
				break;
			default:
				fail(ctx, "a join of kind %d", (int) j->jointype);
		}
		l = from_item(ctx, lv, j->larg);
		r = from_item(ctx, lv, j->rarg);
		return psprintf("(%s %s %s ON %s)", l, jt, r, j->quals ? expr(ctx, j->quals).sql : "true");
	}
	fail(ctx, "a FROM item of kind %d", (int) nodeTag(n));
}

/* ---------------------------------------------------------------- set operations */

static int
leftmost_rtindex(Node *n)
{
	while (IsA(n, SetOperationStmt))
		n = ((SetOperationStmt *) n)->larg;
	return ((RangeTblRef *) n)->rtindex;
}

/*
 * SQL of a set operation tree.  `recursive` is the top of a recursive CTE, which DuckDB
 * must see as a plain set operation.
 */
static char *
setop_sql(Ctx *ctx, Level *lv, Node *n, List *types, bool recursive)
{
	if (IsA(n, RangeTblRef))
	{
		RangeTblEntry *rte = rt_fetch(((RangeTblRef *) n)->rtindex, lv->q->rtable);
		OutInfo    *o;

		if (rte->rtekind != RTE_SUBQUERY)
			fail(ctx, "a set operation over a FROM item of kind %d", (int) rte->rtekind);
		return psprintf("(%s)", deparse_query(ctx, rte->subquery, types, true, false, &o));
	}
	if (IsA(n, SetOperationStmt))
	{
		SetOperationStmt *s = (SetOperationStmt *) n;
		const char *op;
		char	   *l,
				   *r;

		switch (s->op)
		{
			case SETOP_UNION:
				op = "UNION";
				break;
			case SETOP_INTERSECT:
				op = "INTERSECT";
				break;
			case SETOP_EXCEPT:
				op = "EXCEPT";
				break;
			default:
				fail(ctx, "a set operation of kind %d", (int) s->op);
		}
		l = setop_sql(ctx, lv, s->larg, types, false);
		r = setop_sql(ctx, lv, s->rarg, types, false);
		if (!s->all && !recursive)
		{
			ListCell   *lc;
			StringInfoData vals,
						same;
			bool		num = false;
			int			id = ctx->next_id++;

			/*
			 * Numeric branches carry scale columns, which are not part of the value:
			 * 1.0 and 1.00 are one row.  So the rows are matched and made distinct on the
			 * value columns alone.
			 */
			initStringInfo(&vals);
			initStringInfo(&same);
			foreach(lc, types)
			{
				int			i = foreach_current_index(lc) + 1;

				/* char(n) values equal but for trailing spaces are one row too. */
				num |= is_num(lfirst_oid(lc)) || lfirst_oid(lc) == BPCHAROID;
				appendStringInfo(&vals, "%s%s", i > 1 ? ", " : "", rtrim_if_bpchar(lfirst_oid(lc), psprintf("c%d", i)));
				appendStringInfo(&same, "%s%s IS NOT DISTINCT FROM %s", i > 1 ? " AND " : "",
								 rtrim_if_bpchar(lfirst_oid(lc), psprintf("u%d_a.c%d", id, i)),
								 rtrim_if_bpchar(lfirst_oid(lc), psprintf("u%d_b.c%d", id, i)));
			}
			if (num && s->op == SETOP_UNION)
				return psprintf("(SELECT DISTINCT ON (%s) * FROM (%s UNION ALL %s) AS u%d_a)", vals.data, l, r, id);
			if (num)
				return psprintf("(SELECT DISTINCT ON (%s) * FROM %s AS u%d_a WHERE %sEXISTS (SELECT 1 FROM %s AS u%d_b WHERE %s))",
								vals.data, l, id, s->op == SETOP_EXCEPT ? "NOT " : "", r, id, same.data);
		}
		return psprintf("(%s %s%s %s)", l, op, s->all ? " ALL" : "", r);
	}
	fail(ctx, "a set operation item of kind %d", (int) nodeTag(n));
}

/*
 * The body of a recursive CTE.  DuckDB sees the recursion only when the body is the set
 * operation itself, so a body that just passes on the set operation's columns is written
 * as that set operation (its branches already name their columns c1..cn).
 */
static char *
recursive_body(Ctx *ctx, Query *q, List *types)
{
	SetOperationStmt *so = (SetOperationStmt *) q->setOperations;
	Level	   *lv;
	ListCell   *lc;
	int			left;
	char	   *sql;

	if (so == NULL || q->cteList != NIL || q->jointree->quals || q->groupClause != NIL ||
		q->havingQual || q->sortClause != NIL || q->limitCount || q->limitOffset ||
		q->distinctClause != NIL || q->hasAggs || q->hasWindowFuncs || q->hasSubLinks ||
		list_length(q->targetList) != list_length(types) || list_length(so->colTypes) != list_length(types))
		fail(ctx, "a recursive CTE that is more than its set operation");
	left = leftmost_rtindex((Node *) so);
	foreach(lc, q->targetList)
	{
		TargetEntry *te = lfirst(lc);
		Var		   *v = (Var *) te->expr;

		if (te->resjunk || !IsA(v, Var) || v->varno != left || v->varlevelsup != 0 ||
			v->varattno != te->resno || list_nth_oid(so->colTypes, te->resno - 1) != list_nth_oid(types, te->resno - 1))
			fail(ctx, "a recursive CTE that is more than its set operation");
	}
	lv = palloc0(sizeof(Level));
	lv->q = q;
	lv->id = ctx->next_id++;
	lv->rte_out = palloc0(sizeof(OutInfo *) * (list_length(q->rtable) + 1));
	ctx->levels = lcons(lv, ctx->levels);
	sql = setop_sql(ctx, lv, (Node *) so, types, true);
	ctx->levels = list_delete_first(ctx->levels);
	return sql;
}

/* ---------------------------------------------------------------- one query level */

/* Text DuckDB returns for a top-level column whose values duckdb_value_varchar cannot print. */
static char *
output_conversion(Oid t, const char *sql)
{
	if (OidIsValid(get_element_type(t)))
		return psprintf("('{' || array_to_string(list_transform(%s, lambda e: CASE WHEN e IS NULL THEN 'NULL' "
						"ELSE '\"' || replace(replace(CAST(e AS VARCHAR), '\\', '\\\\'), '\"', '\\\"') || '\"' END), ',') || '}')",
						sql);
	if (t == BYTEAOID)
		return psprintf("('\\x' || lower(hex(%s)))", sql);
	/* duckdb_value_varchar gives no text for a UUID: the worker would drop the connection. */
	if (t == TIMESTAMPTZOID || t == UUIDOID)
		return psprintf("CAST(%s AS VARCHAR)", sql);
	if (t == JSONBOID)
		return psprintf("duckpg_jsonb_norm(CAST(%s AS VARCHAR))", sql);
	return (char *) sql;
}

/*
 * SQL that gives the text of DuckDB column `col` (of a Postgres column of `type`/`typmod`)
 * that Postgres's input function reads back as the stored value, for DuckScan (query.c).
 */
char *
duckpg_scan_column(Oid type, int32 typmod, const char *col)
{
	Oid			base = getBaseTypeAndTypmod(type, &typmod);
	char	   *sql;

	/* numeric without a typmod is kept as its text. */
	if (base == NUMERICOID && typmod_scale(typmod) < 0)
		return psprintf("CAST(%s AS VARCHAR)", col);
	sql = output_conversion(base, col);
	/* The worker reads values as text, which DuckDB gives only for some types (not interval or uuid). */
	return sql == col ? psprintf("CAST(%s AS VARCHAR)", col) : sql;
}

/* Converts `e` of type `from` to the set operation column type `to`. */
static DExpr
coerce_to(Ctx *ctx, DExpr e, Oid from, Oid to)
{
	if (from == to || (is_str(from) && is_str(to) && from != BPCHAROID && to != BPCHAROID))
		return e;
	if (is_int(from) && is_num(to))
		return dexpr(psprintf("CAST(%s AS DECIMAL(%d,0))", e.sql, from == INT2OID ? 5 : from == INT4OID ? 10 : 19), "0");
	if (is_int(from) && is_int(to))
		return dexpr(psprintf("CAST(%s AS %s)", e.sql, ducktype(to, -1)), NULL);
	fail(ctx, "a set operation column of %s and %s", format_type_be(from), format_type_be(to));
}

static char *
deparse_query(Ctx *ctx, Query *q, List *force_types, bool scale_cols, bool top, OutInfo **outp)
{
	Level	   *lv = palloc0(sizeof(Level));
	StringInfoData buf,
				scales,
				dvals,
				from;
	ListCell   *lc;
	int			nout = 0;
	int			distinct_at = -1;
	bool		has_bpchar = false;
	OutInfo    *out;
	int			k;

	if (q->commandType != CMD_SELECT || q->utilityStmt || q->rowMarks != NIL || q->hasForUpdate ||
		q->hasTargetSRFs || q->groupingSets != NIL || q->hasModifyingCTE || q->hasRowSecurity ||
		q->constraintDeps != NIL || q->limitOption == LIMIT_OPTION_WITH_TIES || q->groupDistinct)
		fail(ctx, "a query feature with no DuckDB translation");
	check_stack_depth();

	lv->q = q;
	lv->id = ctx->next_id++;
	lv->rte_out = palloc0(sizeof(OutInfo *) * (list_length(q->rtable) + 1));
	ctx->levels = lcons(lv, ctx->levels);

	initStringInfo(&buf);
	if (q->cteList != NIL)
	{
		appendStringInfo(&buf, "WITH %s", q->hasRecursive ? "RECURSIVE " : "");
		foreach(lc, q->cteList)
		{
			CommonTableExpr *cte = lfirst(lc);
			CteInfo    *ci = palloc0(sizeof(CteInfo));
			OutInfo    *o;
			char	   *body;

			if (!IsA(cte->ctequery, Query) || cte->search_clause || cte->cycle_clause)
				fail(ctx, "a CTE with SEARCH or CYCLE");
			ci->name = cte->ctename;
			ci->sqlname = psprintf("w%d_%d", lv->id, foreach_current_index(lc));
			lv->ctes = lappend(lv->ctes, ci);
			if (cte->cterecursive)
			{
				int			n = list_length(cte->ctecoltypes);

				ci->out = make_out(n);
				for (int i = 0; i < n; i++)
					ci->out->cols[i].type = list_nth_oid(cte->ctecoltypes, i);
				body = recursive_body(ctx, (Query *) cte->ctequery, cte->ctecoltypes);
			}
			else
			{
				body = deparse_query(ctx, (Query *) cte->ctequery, NIL, false, false, &o);
				ci->out = o;
			}
			appendStringInfo(&buf, "%s%s AS (%s)", foreach_current_index(lc) ? ", " : "", ci->sqlname, body);
		}
		appendStringInfoChar(&buf, ' ');
	}

	/* FROM first: it gives the columns of subqueries their translation. */
	initStringInfo(&from);
	if (q->setOperations)
	{
		SetOperationStmt *so = (SetOperationStmt *) q->setOperations;
		int			left = leftmost_rtindex((Node *) so);
		int			n = list_length(so->colTypes);
		OutInfo    *o = make_out(n);
		char	   *sql = setop_sql(ctx, lv, (Node *) so, so->colTypes, false);

		for (int i = 0; i < n; i++)
			o->cols[i].type = list_nth_oid(so->colTypes, i);
		lv->rte_out[left] = o;
		appendStringInfo(&from, " FROM %s AS q%d_%d", sql, lv->id, left);
	}
	else if (q->jointree->fromlist != NIL)
	{
		appendStringInfoString(&from, " FROM ");
		foreach(lc, q->jointree->fromlist)
			appendStringInfo(&from, "%s%s", foreach_current_index(lc) ? ", " : "",
							 from_item(ctx, lv, lfirst(lc)));
	}
	/* Output columns. */
	foreach(lc, q->targetList)
		if (!((TargetEntry *) lfirst(lc))->resjunk)
			nout++;
	if (nout == 0)
		fail(ctx, "a query without output columns");
	out = make_out(nout);
	appendStringInfoString(&buf, "SELECT ");
	if (q->distinctClause != NIL)
	{
		if (q->hasDistinctOn)
		{
			appendStringInfoString(&buf, "DISTINCT ON (");
			foreach(lc, q->distinctClause)
			{
				TargetEntry *te = get_sortgroupref_tle(((SortGroupClause *) lfirst(lc))->tleSortGroupRef,
													   q->targetList);

				appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "",
								 rtrim_if_bpchar(exprType((Node *) te->expr), expr(ctx, (Node *) te->expr).sql));
			}
			appendStringInfoString(&buf, ") ");
		}
		else
			distinct_at = buf.len;	/* written once the columns are known */
	}
	initStringInfo(&scales);
	initStringInfo(&dvals);
	k = 0;
	foreach(lc, q->targetList)
	{
		TargetEntry *te = lfirst(lc);
		Oid			t = exprType((Node *) te->expr);
		DExpr		e;

		if (te->resjunk)
			continue;
		if (te->resno != k + 1)
			fail(ctx, "output columns out of order");
		if (!type_ok(t))
			fail(ctx, "an output column of type %s", format_type_be(t));
		if (q->distinctClause != NIL && family(t) == FAM_NONE)
			fail(ctx, "DISTINCT on %s", format_type_be(t));
		/* Numeric division as text only where the text is the result (not compared by DISTINCT). */
		e = top && q->distinctClause == NIL ? expr_numtext(ctx, (Node *) te->expr) : expr(ctx, (Node *) te->expr);
		if (force_types != NIL)
		{
			Oid			ft = list_nth_oid(force_types, k);

			e = coerce_to(ctx, e, t, ft);
			t = ft;
		}
		out->cols[k].type = t;
		if (is_num(t))
		{
			if (!scale_cols && const_scale(e.scale))
				out->cols[k].scale = e.scale;
			else if ((q->groupClause != NIL || q->hasAggs) && !contain_agg_clause((Node *) te->expr))
			{
				/*
				 * A group key: its scale reads the rows of the group too, and equal values
				 * (1.0, 1.00) share a group, so the group shows the widest scale.
				 */
				appendStringInfo(&scales, ", max(%s) AS c%d_s", e.scale, k + 1);
			}
			else
				appendStringInfo(&scales, ", %s AS c%d_s", e.scale, k + 1);
		}
		appendStringInfo(&buf, "%s%s AS c%d", k ? ", " : "", top ? output_conversion(t, e.sql) : e.sql, k + 1);
		appendStringInfo(&dvals, "%s%s", k ? ", " : "", rtrim_if_bpchar(t, e.sql));
		has_bpchar |= t == BPCHAROID;
		k++;
	}
	if (distinct_at >= 0)
	{
		/*
		 * Scale columns are not part of the value: 1.0 and 1.00 are one row to DISTINCT.
		 * DISTINCT ON the values keeps one of them.
		 */
		char	   *sel = scales.len || has_bpchar ? psprintf("DISTINCT ON (%s) ", dvals.data) : "DISTINCT ";
		char	   *all = psprintf("%.*s%s%s", distinct_at, buf.data, sel, buf.data + distinct_at);

		resetStringInfo(&buf);
		appendStringInfoString(&buf, all);
	}
	appendStringInfoString(&buf, scales.data);

	appendStringInfoString(&buf, from.data);
	if (q->jointree->quals)
		appendStringInfo(&buf, " WHERE %s", expr(ctx, q->jointree->quals).sql);
	if (q->groupClause != NIL)
	{
		appendStringInfoString(&buf, " GROUP BY ");
		foreach(lc, q->groupClause)
		{
			TargetEntry *te = get_sortgroupref_tle(((SortGroupClause *) lfirst(lc))->tleSortGroupRef,
												   q->targetList);
			Oid			t = exprType((Node *) te->expr);

			if (t == BPCHAROID || family(t) == FAM_NONE ||
				(family(t) == FAM_STR && !collation_deterministic(exprCollation((Node *) te->expr))))
				fail(ctx, "GROUP BY on char(n) or under a nondeterministic collation");
			appendStringInfo(&buf, "%s%s", foreach_current_index(lc) ? ", " : "", expr(ctx, (Node *) te->expr).sql);
		}
	}
	if (q->havingQual)
		appendStringInfo(&buf, " HAVING %s", expr(ctx, q->havingQual).sql);
	if (q->sortClause != NIL)
		appendStringInfo(&buf, " ORDER BY %s", sort_list(ctx, group_tiebreak(q), q->targetList, true));
	if (q->limitCount && !(IsA(q->limitCount, Const) && ((Const *) q->limitCount)->constisnull))
		appendStringInfo(&buf, " LIMIT %s", expr(ctx, q->limitCount).sql);
	if (q->limitOffset && !(IsA(q->limitOffset, Const) && ((Const *) q->limitOffset)->constisnull))
		appendStringInfo(&buf, " OFFSET %s", expr(ctx, q->limitOffset).sql);

	ctx->levels = list_delete_first(ctx->levels);
	*outp = out;
	return buf.data;
}

/* ---------------------------------------------------------------- entry point */

char *
duckpg_deparse(Query *query, List **columns, List **exprs, char **why)
{
	Ctx		   *ctx = palloc0(sizeof(Ctx));
	MemoryContext cxt = CurrentMemoryContext;
	OutInfo    *out;
	char	   *sql;
	int			nscale = 0;

	*why = NULL;
	if (sigsetjmp(ctx->jmp, 0) != 0)
	{
		MemoryContextSwitchTo(cxt);
		*why = ctx->why;
		return NULL;
	}
	sql = deparse_query(ctx, query, NIL, false, true, &out);
	if (ctx->nrels == 0)
		fail(ctx, "no compat table");

	*columns = NIL;
	for (int i = 0; i < out->n; i++)
	{
		DuckpgColumn *c = palloc0(sizeof(DuckpgColumn));

		c->type = out->cols[i].type;
		c->scale = -1;
		c->scale_col = -1;
		if (is_num(c->type))
		{
			if (out->cols[i].scale)
				c->scale = atoi(out->cols[i].scale);
			else
				c->scale_col = out->n + nscale++;
		}
		*columns = lappend(*columns, c);
	}
	*exprs = ctx->exec_exprs;
	return sql;
}
