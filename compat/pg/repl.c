/*
 * The functions a hot standby calls on the primary when duckpg.log is on (replica.zig): they
 * live in schema duckpg of the postgres database and take the name of the managed database
 * first, then pass the request to that database's worker (src/common/replsrc.zig answers it).
 * The launcher creates them there; EXECUTE is revoked from PUBLIC.
 */
#include "compat.h"

#include "access/xact.h"
#include "commands/dbcommands.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/snapmgr.h"

PG_FUNCTION_INFO_V1(duckpg_rpc_log_read);
PG_FUNCTION_INFO_V1(duckpg_rpc_snapshot_begin);
PG_FUNCTION_INFO_V1(duckpg_rpc_snapshot_read);
PG_FUNCTION_INFO_V1(duckpg_rpc_snapshot_end);
PG_FUNCTION_INFO_V1(duckpg_rpc_replication_status);

static const char *const install_sql[] = {
	"CREATE SCHEMA IF NOT EXISTS duckpg",
	"CREATE OR REPLACE FUNCTION duckpg.log_read(text, bigint, integer, integer, bigint, bigint, bigint, text) RETURNS bytea LANGUAGE C STRICT VOLATILE AS 'duck_compat', 'duckpg_rpc_log_read'",
	"CREATE OR REPLACE FUNCTION duckpg.snapshot_begin(text) RETURNS text LANGUAGE C STRICT VOLATILE AS 'duck_compat', 'duckpg_rpc_snapshot_begin'",
	"CREATE OR REPLACE FUNCTION duckpg.snapshot_read(text, text, integer, bigint, integer) RETURNS bytea LANGUAGE C STRICT VOLATILE AS 'duck_compat', 'duckpg_rpc_snapshot_read'",
	"CREATE OR REPLACE FUNCTION duckpg.snapshot_end(text, text) RETURNS void LANGUAGE C STRICT VOLATILE AS 'duck_compat', 'duckpg_rpc_snapshot_end'",
	"CREATE OR REPLACE FUNCTION duckpg.replication_status(text) RETURNS json LANGUAGE C STRICT VOLATILE AS 'duck_compat', 'duckpg_rpc_replication_status'",
	"REVOKE ALL ON FUNCTION duckpg.log_read(text, bigint, integer, integer, bigint, bigint, bigint, text), duckpg.snapshot_begin(text), duckpg.snapshot_read(text, text, integer, bigint, integer), duckpg.snapshot_end(text, text), duckpg.replication_status(text) FROM PUBLIC",
};

void
duckpg_install_repl_functions(void)
{
	static bool done = false;
	int			i;

	if (done)
		return;
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	for (i = 0; i < (int) lengthof(install_sql); i++)
		if (SPI_execute(install_sql[i], false, 0) < 0)
			ereport(ERROR, (errmsg("duckpg: cannot create the replication functions: \"%s\" failed", install_sql[i])));
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	done = true;
}

/* ---------------------------------------------------------------- requests */

static void
put_u16(StringInfo b, uint16 v)
{
	appendBinaryStringInfo(b, (char *) &v, 2);
}

static void
put_u32(StringInfo b, uint32 v)
{
	appendBinaryStringInfo(b, (char *) &v, 4);
}

static void
put_u64(StringInfo b, uint64 v)
{
	appendBinaryStringInfo(b, (char *) &v, 8);
}

static void
put_text(StringInfo b, text *t)
{
	size_t		n = VARSIZE_ANY_EXHDR(t);

	if (n > 65535)
		ereport(ERROR, (errmsg("duckpg: a replication argument is too long")));
	put_u16(b, (uint16) n);
	appendBinaryStringInfo(b, VARDATA_ANY(t), (int) n);
}

/* Sends one replication request to the worker of the database named `db`. */
static char *
call(text *db, char kind, StringInfo req, uint32 *out_len)
{
	char	   *name = text_to_cstring(db);
	Oid			dboid = get_database_oid(name, false);
	DuckpgConn	conn = {-1, InvalidOid, NULL};
	char	   *out;

	if (!duckpg_managed(name))
		ereport(ERROR, (errmsg("duckpg: database \"%s\" is not managed by duck_compat", name)));
	if (!duckpg_conn_open(&conn, dboid, 0))
		ereport(ERROR, (errmsg("duckpg: the DuckDB worker of database \"%s\" is not running", name)));
	PG_TRY();
	{
		out = duckpg_conn_call(&conn, kind, req->data, req->len, out_len);
	}
	PG_FINALLY();
	{
		duckpg_conn_close(&conn);
	}
	PG_END_TRY();
	return out;
}

static bytea *
call_bytea(text *db, char kind, StringInfo req)
{
	uint32		len;
	char	   *pl = call(db, kind, req, &len);
	bytea	   *out = (bytea *) palloc(VARHDRSZ + len);

	SET_VARSIZE(out, VARHDRSZ + len);
	memcpy(VARDATA(out), pl, len);
	return out;
}

Datum
duckpg_rpc_log_read(PG_FUNCTION_ARGS)
{
	StringInfoData b;

	initStringInfo(&b);
	put_u64(&b, (uint64) PG_GETARG_INT64(1));
	put_u32(&b, (uint32) PG_GETARG_INT32(2));
	put_u32(&b, (uint32) PG_GETARG_INT32(3));
	put_u64(&b, (uint64) PG_GETARG_INT64(4));
	put_u64(&b, (uint64) PG_GETARG_INT64(5));
	put_u64(&b, (uint64) PG_GETARG_INT64(6));
	put_text(&b, PG_GETARG_TEXT_PP(7));
	PG_RETURN_BYTEA_P(call_bytea(PG_GETARG_TEXT_PP(0), 'L', &b));
}

Datum
duckpg_rpc_snapshot_begin(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	uint32		len;
	char	   *pl;

	initStringInfo(&b);
	pl = call(PG_GETARG_TEXT_PP(0), 'S', &b, &len);
	PG_RETURN_TEXT_P(cstring_to_text_with_len(pl, (int) len));
}

Datum
duckpg_rpc_snapshot_read(PG_FUNCTION_ARGS)
{
	StringInfoData b;

	initStringInfo(&b);
	put_text(&b, PG_GETARG_TEXT_PP(1));
	put_u32(&b, (uint32) PG_GETARG_INT32(2));
	put_u64(&b, (uint64) PG_GETARG_INT64(3));
	put_u32(&b, (uint32) PG_GETARG_INT32(4));
	PG_RETURN_BYTEA_P(call_bytea(PG_GETARG_TEXT_PP(0), 'T', &b));
}

Datum
duckpg_rpc_snapshot_end(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	uint32		len;

	initStringInfo(&b);
	put_text(&b, PG_GETARG_TEXT_PP(1));
	(void) call(PG_GETARG_TEXT_PP(0), 'U', &b, &len);
	PG_RETURN_VOID();
}

Datum
duckpg_rpc_replication_status(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	uint32		len;
	char	   *pl;

	initStringInfo(&b);
	pl = call(PG_GETARG_TEXT_PP(0), 'Z', &b, &len);
	PG_RETURN_TEXT_P(cstring_to_text_with_len(pl, (int) len));
}
