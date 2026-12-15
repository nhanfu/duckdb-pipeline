/*
 * Shared declarations of duck_compat (compat/pg). See compat.c for what the library does.
 */
#ifndef DUCKPG_COMPAT_H
#define DUCKPG_COMPAT_H

#include "postgres.h"
#include "nodes/parsenodes.h"
#include "nodes/params.h"
#include "nodes/pg_list.h"
#include "access/tupdesc.h"
#include "catalog/pg_attribute.h"
#include "nodes/plannodes.h"
#include "parser/parse_node.h"
#include "fmgr.h"
#include "storage/itemptr.h"
#include "utils/relcache.h"

/* compat.c */
extern bool duckpg_managed(const char *dbname);
extern const char *duckpg_data_dir(void);
extern void duckpg_db_dir(Oid dboid, char *out, size_t n);
/* The start of the worker that serves `dboid` (changes each time it starts), or 0. */
extern uint64 duckpg_worker_generation(Oid dboid);
/* duckpg.log is on and this server is the primary: writes carry their replica forms. */
extern bool duckpg_log_on(void);

/* repl.c: the functions a standby calls on the primary (duckpg.log) */
/* Creates them in the postgres database when missing (the launcher, outside recovery). */
extern void duckpg_install_repl_functions(void);

/* DuckDB gives rows that the current transaction inserted rowids from here on. */
#define DUCKPG_LOCAL_ROWID_START INT64CONST(36028797018960000)

/* endpoint.c: a client of a worker's SQL endpoint */
typedef struct DuckpgResult
{
	int			ncols;
	List	   *rows;			/* of char ** (ncols values, NULL for SQL NULL) */
	char	   *tag;			/* command tag when the statement ran */
	char	   *error;			/* DuckDB's message when it failed */
} DuckpgResult;

typedef struct DuckpgConn
{
	int			fd;
	Oid			dboid;
	/* Called after each statement with what it gave (schema.c keeps its redo log so). */
	void		(*after) (struct DuckpgConn *conn, const char *sql, DuckpgResult *res);
} DuckpgConn;

/* Connects to the worker of `dboid`, waiting up to `wait_ms` for it to listen. */
extern bool duckpg_conn_open(DuckpgConn *conn, Oid dboid, int wait_ms);
/* Runs one statement. Raises an error when the connection fails (and closes it). */
extern DuckpgResult *duckpg_conn_query(DuckpgConn *conn, const char *sql);
/* Runs one statement; raises its DuckDB error as a Postgres error. */
extern DuckpgResult *duckpg_conn_exec(DuckpgConn *conn, const char *sql);
/* Raises `res`'s DuckDB error, if it has one, as duckpg_conn_exec does. */
extern void duckpg_raise_result_error(const char *sql, DuckpgResult *res);
/* Runs one statement without raising errors (for abort paths); false when it failed. */
extern bool duckpg_conn_try(DuckpgConn *conn, const char *sql);
extern void duckpg_conn_close(DuckpgConn *conn);
/* Sends a frame that gets no answer; raises an error when the connection fails. */
extern void duckpg_conn_send(DuckpgConn *conn, char kind, const char *data, size_t len);
/* Like duckpg_conn_exec for a request of another kind; `sql` names it in errors. */
extern DuckpgResult *duckpg_conn_exec_kind(DuckpgConn *conn, char kind, const char *data, size_t len, const char *sql);
/* A replication request: the payload of the answer, or the worker's error raised. */
/* Whether the last commit request sent the worker a cancel of its wait for standbys. */
extern bool duckpg_commit_wait_canceled;
extern char *duckpg_conn_call(DuckpgConn *conn, char kind, const char *data, size_t len, uint32 *out_len);

/* schema.c */
extern DuckpgConn *duckpg_session(void);
/* A statement failed in DuckDB and the caller goes on without it. */
extern void duckpg_duck_error_handled(void);
extern void duckpg_fresh_snapshot(void);
/* Runs a write in the DuckDB transaction; `forms` (pairs of SQL and tag) replace it on replicas. */
extern DuckpgResult *duckpg_exec_with_forms(const char *sql, List *forms);
/* The DuckDB type of a compat table column of this Postgres type. */
extern const char *duckpg_duck_type(Oid typid, int32 typmod);
extern void duckpg_schema_init(void);
extern void duckpg_schema_before_utility(Node *parsetree);
extern void duckpg_schema_after_utility(bool subcommand);
extern void duckpg_schema_utility_failed(void);
/* Notes that this transaction changed rows of `relid` in DuckDB (see alter_table in schema.c). */
extern void duckpg_note_write(Oid relid);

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

/* query.c: reading rows of a compat table */
typedef struct DuckpgReader
{
	int			ncols;			/* columns read, then the rowid when `rowid` */
	AttrNumber *attnos;
	FmgrInfo   *in_funcs;
	Oid		   *ioparams;
	int32	   *typmods;
	bool		rowid;
	char	   *select_list;	/* the SELECT list that reads them from "r<oid>" */
} DuckpgReader;

/* Reads the columns `attnos` of `desc` (NIL: every column), and the rowid when `rowid`. */
extern void duckpg_reader_init(DuckpgReader *r, TupleDesc desc, List *attnos, bool rowid);
/* Turns one row of the result into values of the table (NULL in columns not read). */
extern void duckpg_reader_values(DuckpgReader *r, char **row, Datum *values, bool *isnull, int natts, int64 *rowid);
/* The DuckScan under `ps` that reads the rows an UPDATE or DELETE changes, or NULL. */
extern struct PlanState *duckpg_find_target_scan(struct PlanState *ps);
/* The DuckScan under `ps` of range table entry `rti` that reads the rows FOR UPDATE locks. */
extern struct PlanState *duckpg_find_locked_scan(struct PlanState *ps, Index rti);
/*
 * The row of such a scan whose row identity is `tid`: every column and the DuckDB rowid.
 * Returns the row as DuckDB gave it (the text of each value, as its reader reads it).
 */
extern char **duckpg_target_row(struct PlanState *scan, ItemPointer tid, Datum *values, bool *isnull, int natts, int64 *rowid);
extern DuckpgReader *duckpg_target_reader(struct PlanState *scan);

/* modify.c: writes to compat tables */
extern void duckpg_modify_init(void);
/* Replaces each write to a compat table in `stmt` with a DuckModify node. */
extern void duckpg_modify_plan(struct PlannedStmt *stmt);
/* COPY FROM into a compat table; false when `stmt` is anything else. */
extern bool duckpg_copy_from(struct ParseState *pstate, struct CopyStmt *stmt, uint64 *processed);
extern char *duckpg_eq_sql(Form_pg_attribute att, const char *col, Datum v);
extern struct CopyStmt *duckpg_copy_to_stmt(struct CopyStmt *stmt);
extern uint64 duckpg_ctas_fill(Oid relid, struct Query *query, const char *queryString,
							   ParamListInfo params, QueryEnvironment *queryEnv);
/* The compat tables that a TRUNCATE empties. */
extern List *duckpg_truncate_targets(struct TruncateStmt *stmt);
extern void duckpg_truncate(List *relids);
/* The DuckDB expression that stores `v` in the column `att`. */
extern char *duckpg_value_sql(Form_pg_attribute att, Datum v, bool isnull);
/* Gives the rows a new column's value after ALTER TABLE ... ADD COLUMN (schema.c). */
extern void duckpg_fill_new_column(Relation rel, Form_pg_attribute att);

/* lock.c: row locks of compat tables */
extern void duckpg_lock_init(void);
/* Replaces the row locking of compat tables in `stmt` (LockRows) with DuckLockRows. */
extern void duckpg_lock_plan(struct PlannedStmt *stmt);
/* The identity of a row for row locks: its primary key, or its DuckDB rowid. */
extern uint64 duckpg_row_key(Relation rel, Datum *values, bool *isnull, int64 rowid);
/*
 * Locks a row of `rel` in `mode` (a LockTupleMode). With `skip` (SKIP LOCKED) returns false
 * when another transaction holds a lock that conflicts; with `nowait` raises an error then.
 */
extern bool duckpg_lock_row(Relation rel, int mode, uint64 key, bool nowait, bool skip);
/*
 * Checks that the row this transaction read (`row`, as `reader` reads it, with `values` and
 * `rowid`) is still the last committed version: raises "could not serialize access" when
 * another transaction changed or deleted it since. Rows this transaction wrote pass. With
 * `key_share` (FOR KEY SHARE, and foreign key checks), only a change of a key column (one in
 * a unique index) counts, as in Postgres.
 */
extern void duckpg_check_row_current(Relation rel, DuckpgReader *reader, char **row, Datum *values,
									 bool *isnull, int64 rowid, uint64 key, bool locking,
									 bool key_share);
/* Locks and checks a row that an UPDATE (or ON CONFLICT DO UPDATE) or DELETE changes. */
extern void duckpg_lock_changed_row(Relation rel, int mode, DuckpgReader *reader, char **row,
									Datum *values, bool *isnull, int64 rowid);
/* Notes that this transaction wrote the row `key` of `relid`. */
extern void duckpg_note_row_written(Oid relid, uint64 key);
/* Whether this transaction wrote (changed or deleted) the committed row `key` of `relid`. */
extern bool duckpg_row_written(Oid relid, uint64 key);
/* A connection outside any transaction: each statement sees the last commits. */
extern DuckpgConn *duckpg_fresh_conn(void);
/* Whether the DuckDB transaction must start again before a statement (READ COMMITTED). */
extern void duckpg_statement_start(void);
/* True when this transaction changed the shape of `relid` in DuckDB (schema.c). */
extern bool duckpg_table_reshaped(Oid relid);

/* constraint.c: unique, exclusion and foreign key constraints of compat tables */
typedef struct DuckpgChecks DuckpgChecks;
struct EState;
struct TupleTableSlot;
extern void duckpg_constraint_init(void);
extern void duckpg_constraint_before_utility(Node *parsetree, bool subcommand);
extern void duckpg_constraint_after_utility(Node *parsetree);
extern void duckpg_constraint_utility_failed(void);
/*
 * Starts the checks of the rows a statement (run with `estate`) writes to `rel`. `flush`
 * sends the rows it holds back to DuckDB (and calls duckpg_checks_flushed).
 */
extern DuckpgChecks *duckpg_checks_begin(Relation rel, struct EState *estate, void (*flush) (void *arg), void *arg);
extern void duckpg_checks_end(DuckpgChecks *c);
extern void duckpg_checks_flushed(DuckpgChecks *c);
extern void duckpg_checks_new_row(DuckpgChecks *c, struct TupleTableSlot *slot, struct TupleTableSlot *old,
								  int64 self, bool old_own, bool batched);
extern void duckpg_checks_old_row(DuckpgChecks *c, struct TupleTableSlot *old, struct TupleTableSlot *new_row,
								  bool batched);
extern int	duckpg_checks_conflict(DuckpgChecks *c, List *arbiters, struct TupleTableSlot *slot, int64 *rowid);
/* Fires what the statement that ran with `estate` left to its end (foreign keys, ...). */
extern void duckpg_checks_fire(void *estate);

#endif
