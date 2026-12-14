/*
 * Shared declarations of duck_compat (compat/pg). See compat.c for what the library does.
 */
#ifndef DUCKPG_COMPAT_H
#define DUCKPG_COMPAT_H

#include "postgres.h"
#include "nodes/parsenodes.h"
#include "nodes/pg_list.h"

/* compat.c */
extern bool duckpg_managed(const char *dbname);
extern const char *duckpg_data_dir(void);
extern void duckpg_db_dir(Oid dboid, char *out, size_t n);
/* The start of the worker that serves `dboid` (changes each time it starts), or 0. */
extern uint64 duckpg_worker_generation(Oid dboid);

/* endpoint.c: a client of a worker's SQL endpoint */
typedef struct DuckpgConn
{
	int			fd;
	Oid			dboid;
} DuckpgConn;

typedef struct DuckpgResult
{
	int			ncols;
	List	   *rows;			/* of char ** (ncols values, NULL for SQL NULL) */
	char	   *tag;			/* command tag when the statement ran */
	char	   *error;			/* DuckDB's message when it failed */
} DuckpgResult;

/* Connects to the worker of `dboid`, waiting up to `wait_ms` for it to listen. */
extern bool duckpg_conn_open(DuckpgConn *conn, Oid dboid, int wait_ms);
/* Runs one statement. Raises an error when the connection fails (and closes it). */
extern DuckpgResult *duckpg_conn_query(DuckpgConn *conn, const char *sql);
/* Runs one statement; raises its DuckDB error as a Postgres error. */
extern DuckpgResult *duckpg_conn_exec(DuckpgConn *conn, const char *sql);
/* Runs one statement without raising errors (for abort paths); false when it failed. */
extern bool duckpg_conn_try(DuckpgConn *conn, const char *sql);
extern void duckpg_conn_close(DuckpgConn *conn);

/* schema.c */
extern DuckpgConn *duckpg_session(void);
/* The DuckDB type of a compat table column of this Postgres type. */
extern const char *duckpg_duck_type(Oid typid, int32 typmod);
extern void duckpg_schema_init(void);
extern void duckpg_schema_before_utility(Node *parsetree);
extern void duckpg_schema_after_utility(void);
extern void duckpg_schema_utility_failed(void);

/* query.c and deparse.c: reads of compat tables run in DuckDB */
extern bool duckpg_query_enabled;
extern bool duckpg_is_compat_relation(Oid relid);
extern void duckpg_query_init(void);

/* One output column of a translated query. */
typedef struct DuckpgColumn
{
	Oid			type;
	int			scale;			/* numeric: digits after the point, or -1 when scale_col holds it */
	int			scale_col;		/* numeric: the result column that holds the scale, or -1 */
} DuckpgColumn;

/*
 * Translates a SELECT into DuckDB SQL over the compat tables, or returns NULL (with the
 * reason in `why`) when anything in it has no faithful translation. `columns` receives one
 * DuckpgColumn per output column. Values that Postgres computes when the query runs
 * (parameters, now(), ...) appear in the SQL as \x01<k>\x01 for the value and \x02<k>\x02
 * for its numeric scale, where k indexes `exprs`.
 */
extern char *duckpg_deparse(Query *query, List **columns, List **exprs, char **why);
/* The DuckDB literal of a Postgres value, or NULL when the type has none. */
extern char *duckpg_literal(Oid type, int32 typmod, Datum value, bool isnull);
/* The number of digits after the point of a numeric value (0 for other types). */
extern int	duckpg_value_scale(Oid type, Datum value, bool isnull);
extern char *duckpg_scan_column(Oid type, int32 typmod, const char *col);

#endif
