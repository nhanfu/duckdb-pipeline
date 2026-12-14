/*
 * Shared declarations of duck_compat (compat/pg). See compat.c for what the library does.
 */
#ifndef DUCKPG_COMPAT_H
#define DUCKPG_COMPAT_H

#include "postgres.h"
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
extern void duckpg_schema_init(void);
extern void duckpg_schema_before_utility(Node *parsetree);
extern void duckpg_schema_after_utility(void);
extern void duckpg_schema_utility_failed(void);

#endif
