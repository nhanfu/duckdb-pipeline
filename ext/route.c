#include "postgres.h"
#include "access/xact.h"
#include "commands/dbcommands.h"
#include "nodes/pg_list.h"
#include "nodes/value.h"
#include "replication/message.h"
#include "catalog/pg_class.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "nodes/params.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "nodes/miscnodes.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"
#include "parser/parsetree.h"
#include "tcop/cmdtag.h"
#include "tcop/dest.h"
#include "tcop/utility.h"
#include "catalog/index.h"
#include "catalog/namespace.h"
#include "catalog/pg_type_d.h"
#include "libpq/libpq.h"
#include "libpq/pqformat.h"
#include "port/pg_bswap.h"
#include "mb/pg_wchar.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/fmgroids.h"
#include "duck.h"

#include <arpa/inet.h>
#include <errno.h>
#include <math.h>
#include <netinet/in.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static ExecutorRun_hook_type prev_ExecutorRun = NULL;
static ProcessUtility_hook_type prev_ProcessUtility = NULL;

static int sess_fd = -1;

#define ENDPOINT_MAX_FRAME (256u * 1024u * 1024u)
static char endpoint_fail[128] = "";
static bool txn_open = false;
static bool txn_wrote = false;
static bool txn_poisoned = false;

typedef struct DuckResult
{
	int ncols;
	int nrows;
	int cap;
	char **cells;
	char tag[64];
} DuckResult;

static bool io_send(int fd, const char *buf, size_t n)
{
	while (n > 0)
	{
		ssize_t k = send(fd, buf, n, MSG_NOSIGNAL);
		if (k < 0 && errno == EINTR)
			continue;
		if (k <= 0)
			return false;
		buf += k;
		n -= (size_t) k;
	}
	return true;
}

static bool io_recv(int fd, char *buf, size_t n)
{
	while (n > 0)
	{
		ssize_t k = recv(fd, buf, n, 0);
		if (k < 0 && errno == EINTR)
			continue;
		if (k <= 0)
			return false;
		buf += k;
		n -= (size_t) k;
	}
	return true;
}

static bool send_frame(int fd, char kind, const char *payload, uint32 len)
{
	char hdr[5];
	uint32 be = htonl(len);

	hdr[0] = kind;
	memcpy(hdr + 1, &be, 4);
	if (!io_send(fd, hdr, 5))
		return false;
	return len == 0 || io_send(fd, payload, len);
}

static void note_io_failure(const char *step)
{
	if (errno == EAGAIN || errno == EWOULDBLOCK)
		snprintf(endpoint_fail, sizeof endpoint_fail, "%s: no answer within 300 s", step);
	else if (errno != 0)
		snprintf(endpoint_fail, sizeof endpoint_fail, "%s: %s", step, strerror(errno));
	else
		snprintf(endpoint_fail, sizeof endpoint_fail, "%s: connection closed by the endpoint", step);
}

static bool recv_frame(int fd, char *kind, char **payload, uint32 *len)
{
	char hdr[5];
	uint32 be;

	errno = 0;
	if (!io_recv(fd, hdr, 5))
		return false;
	memcpy(&be, hdr + 1, 4);
	*kind = hdr[0];
	*len = ntohl(be);
	if (*len > ENDPOINT_MAX_FRAME)
		return false;
	*payload = palloc(*len + 1);
	if (*len > 0 && !io_recv(fd, *payload, *len))
		return false;
	(*payload)[*len] = '\0';
	return true;
}

static const DuckDbCfg *current_cfg(void)
{
	char *db;
	const DuckDbCfg *d = NULL;

	if (!duck_multi_db())
		return NULL;
	db = get_database_name(MyDatabaseId);
	if (db != NULL)
	{
		d = duck_db_config(db);
		pfree(db);
	}
	return d;
}

static const char *listen_addr(void)
{
	const DuckDbCfg *d;

	if (!duck_multi_db())
		return duck_sql_listen;
	d = current_cfg();
	return d != NULL ? d->listen : NULL;
}

static int endpoint_connect(void)
{
	struct sockaddr_in sa;
	struct timeval tv = {300, 0};
	char host[64];
	const char *listen = listen_addr();
	const char *colon;
	int fd;

	if (listen == NULL || *listen == '\0')
	{
		snprintf(endpoint_fail, sizeof endpoint_fail, "no listen address is configured");
		return -1;
	}
	colon = strrchr(listen, ':');
	if (colon == NULL || colon - listen >= (long) sizeof host)
		return -1;
	memcpy(host, listen, colon - listen);
	host[colon - listen] = '\0';
	memset(&sa, 0, sizeof sa);
	sa.sin_family = AF_INET;
	sa.sin_port = htons((uint16) atoi(colon + 1));
	if (inet_pton(AF_INET, host, &sa.sin_addr) != 1)
		return -1;
	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0)
		return -1;
	setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
	setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
	if (connect(fd, (struct sockaddr *) &sa, sizeof sa) != 0)
	{
		note_io_failure("connect");
		close(fd);
		return -1;
	}
	return fd;
}

static void session_close(void)
{
	if (sess_fd >= 0)
		close(sess_fd);
	sess_fd = -1;
}

static int session_open(void)
{
	char *token;
	char kind = 0;
	char *pl = NULL;
	uint32 len;
	int fd;
	bool got;

	if (sess_fd >= 0)
		return 0;
	token = duck_read_token(duck_token_file != NULL ? duck_token_file : "");
	if (token == NULL)
	{
		snprintf(endpoint_fail, sizeof endpoint_fail, "cannot read the token file");
		return -1;
	}
	fd = endpoint_connect();
	if (fd < 0)
		return -1;
	got = send_frame(fd, 'A', token, (uint32) strlen(token)) && recv_frame(fd, &kind, &pl, &len);
	if (!got || kind != 'O')
	{
		if (got && kind == 'E')
			snprintf(endpoint_fail, sizeof endpoint_fail, "handshake rejected: %s", pl);
		else
			note_io_failure("handshake");
		close(fd);
		return -1;
	}
	sess_fd = fd;
	return 0;
}

static int endpoint_exec(const char *sql, DuckResult *res, char *err, size_t errlen)
{
	char kind;
	char *pl;
	uint32 len;
	int rc = -1;

	memset(res, 0, sizeof *res);
	if (session_open() < 0)
		return -1;
	if (!send_frame(sess_fd, 'Q', sql, (uint32) strlen(sql)))
	{
		note_io_failure("send");
		goto broken;
	}
	for (;;)
	{
		if (!recv_frame(sess_fd, &kind, &pl, &len))
		{
			note_io_failure("receive");
			goto broken;
		}
		if (kind == 'H')
		{
			if (len < 2)
				goto broken;
			res->ncols = (unsigned char) pl[0] << 8 | (unsigned char) pl[1];
		}
		else if (kind == 'R')
		{
			uint32 off = 2;
			int c;

			if (len < 2 || res->ncols != ((unsigned char) pl[0] << 8 | (unsigned char) pl[1]))
				goto broken;
			for (c = 0; c < res->ncols; c++)
			{
				uint32 be;
				int32 cl;
				char *cell = NULL;

				if (off + 4 > len)
					goto broken;
				memcpy(&be, pl + off, 4);
				cl = (int32) ntohl(be);
				off += 4;
				if (cl >= 0)
				{
					if (off + (uint32) cl > len)
						goto broken;
					cell = palloc(cl + 1);
					memcpy(cell, pl + off, cl);
					cell[cl] = '\0';
					off += (uint32) cl;
				}
				while (res->nrows * res->ncols + c >= res->cap)
				{
					res->cap = res->cap == 0 ? 256 : res->cap * 2;
					if (res->cells == NULL)
						res->cells = MemoryContextAllocHuge(CurrentMemoryContext, sizeof(char *) * res->cap);
					else
						res->cells = repalloc_huge(res->cells, sizeof(char *) * res->cap);
				}
				res->cells[res->nrows * res->ncols + c] = cell;
			}
			res->nrows++;
		}
		else if (kind == 'C')
		{
			strlcpy(res->tag, pl, sizeof res->tag);
			rc = 0;
			break;
		}
		else if (kind == 'E')
		{
			strlcpy(err, pl, errlen);
			rc = 1;
			break;
		}
		else
		{
			snprintf(endpoint_fail, sizeof endpoint_fail, "unexpected frame '%c'", kind);
			goto broken;
		}
	}
	return rc;
broken:
	session_close();
	return -1;
}

static void duck_exec_or_error(const char *sql, DuckResult *res, const char *what)
{
	char err[512] = "";
	int rc = endpoint_exec(sql, res, err, sizeof err);

	if (rc == -1)
		ereport(ERROR, (errmsg("duck: cannot connect to the SQL endpoint while %s (%s)", what, endpoint_fail)));
	if (rc == 1)
		ereport(ERROR, (errmsg("duck: %s was rejected by DuckDB: %s", what, err)));
}

static void txn_begin_if_needed(void)
{
	DuckResult res;

	if (txn_open)
		return;
	duck_exec_or_error("BEGIN", &res, "open a DuckDB transaction");
	txn_open = true;
}

static bool relation_routable(Oid relid)
{
	char *ns;
	bool ok;

	ns = get_namespace_name(get_rel_namespace(relid));
	if (ns == NULL)
		return false;
	ok = strcmp(ns, "pg_catalog") != 0 && strcmp(ns, "information_schema") != 0 && strncmp(ns, "pg_toast", 8) != 0;
	if (ok && get_rel_persistence(relid) == RELPERSISTENCE_TEMP)
		ok = false;
	return ok;
}

static char *stmt_slice(const char *src, int loc, int len)
{
	size_t total = strlen(src);

	if (loc < 0 || (size_t) loc > total)
		return pstrdup(src);
	if (len <= 0 || (size_t) (loc + len) > total)
		return pstrdup(src + loc);
	return pnstrdup(src + loc, len);
}

static char *statement_text(QueryDesc *qd)
{
	return stmt_slice(qd->sourceText, qd->plannedstmt->stmt_location, qd->plannedstmt->stmt_len);
}

static void append_param(StringInfo buf, ParamListInfo params, int n)
{
	ParamExternData workspace;
	ParamExternData *pv = params->paramFetch != NULL ? params->paramFetch(params, n, false, &workspace) : &params->params[n - 1];
	Oid typoutput;
	bool typisvarlena;
	char *text;
	const char *q;

	if (pv->isnull)
	{
		appendStringInfoString(buf, "NULL");
		return;
	}
	if (pv->ptype == BOOLOID)
	{
		appendStringInfoString(buf, DatumGetBool(pv->value) ? "TRUE" : "FALSE");
		return;
	}
	getTypeOutputInfo(pv->ptype, &typoutput, &typisvarlena);
	text = OidOutputFunctionCall(typoutput, pv->value);
	appendStringInfoChar(buf, '\'');
	for (q = text; *q != '\0'; q++)
	{
		if (*q == '\'')
			appendStringInfoChar(buf, '\'');
		appendStringInfoChar(buf, *q);
	}
	appendStringInfoChar(buf, '\'');
	pfree(text);
}

static char *bound_text(QueryDesc *qd)
{
	const char *sql = statement_text(qd);
	ParamListInfo params = qd->params;
	StringInfoData buf;
	const char *p = sql;

	if (params == NULL || params->numParams == 0)
		return pstrdup(sql);
	initStringInfo(&buf);
	while (*p != '\0')
	{
		if (*p == '\'' || *p == '"')
		{
			char quote = *p++;

			appendStringInfoChar(&buf, quote);
			while (*p != '\0')
			{
				char c = *p++;

				appendStringInfoChar(&buf, c);
				if (c == quote)
				{
					if (*p == quote)
						appendStringInfoChar(&buf, *p++);
					else
						break;
				}
			}
			continue;
		}
		if (*p == '$' && p[1] >= '0' && p[1] <= '9')
		{
			int n = 0;

			p++;
			while (*p >= '0' && *p <= '9')
				n = n * 10 + (*p++ - '0');
			if (n < 1 || n > params->numParams)
				ereport(ERROR, (errmsg("duck: parameter $%d has no value", n)));
			append_param(&buf, params, n);
			continue;
		}
		appendStringInfoChar(&buf, *p++);
	}
	return buf.data;
}

static bool db_in_scope(void)
{
	char *db;
	bool match;

	if (duck_multi_db())
		return current_cfg() != NULL;
	if (duck_database == NULL || *duck_database == '\0')
		return true;
	db = get_database_name(MyDatabaseId);
	match = db != NULL && strcmp(db, duck_database) == 0;
	if (db != NULL)
		pfree(db);
	return match;
}

static bool replicator_session(void)
{
	return application_name != NULL && strcmp(application_name, "duck_replicator") == 0;
}

static bool duckdb_only_active(void)
{
	const DuckDbCfg *d;

	if (replicator_session())
		return false;
	if (duck_multi_db())
	{
		d = current_cfg();
		return d != NULL && d->only;
	}
	return duck_duckdb_only && db_in_scope();
}

static bool relation_duckonly(Oid relid)
{
	const DuckDbCfg *d;
	char *name;
	bool hit;

	if (replicator_session())
		return false;
	d = current_cfg();
	if (d == NULL || d->only || !relation_routable(relid))
		return false;
	name = get_rel_name(relid);
	if (name == NULL)
		return false;
	hit = duck_table_only(d->name, name);
	pfree(name);
	return hit;
}

static bool name_duckonly(const char *name)
{
	const DuckDbCfg *d;

	if (replicator_session())
		return false;
	d = current_cfg();
	return d != NULL && !d->only && duck_table_only(d->name, name);
}

static bool writes_duckonly(PlannedStmt *ps)
{
	ListCell *lc;
	const char *only = NULL;
	const char *other = NULL;

	if (!duck_multi_db() || replicator_session())
		return false;
	foreach (lc, ps->resultRelations)
	{
		RangeTblEntry *rte = rt_fetch(lfirst_int(lc), ps->rtable);

		if (rte->rtekind != RTE_RELATION)
			continue;
		if (relation_duckonly(rte->relid))
			only = get_rel_name(rte->relid);
		else
			other = get_rel_name(rte->relid);
	}
	if (only != NULL && other != NULL)
		ereport(ERROR, (errmsg("duck: one statement cannot write to DuckDB-only table \"%s\" and Postgres table \"%s\"; write them in separate statements", only, other)));
	if (only != NULL)
		return true;
	foreach (lc, ps->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_RELATION && relation_duckonly(rte->relid))
			ereport(ERROR, (errmsg("duck: a write to a Postgres table cannot read DuckDB-only table \"%s\" because its rows are only in DuckDB", get_rel_name(rte->relid))));
	}
	return false;
}

static bool read_scope(void)
{
	const DuckDbCfg *d;

	if (duck_multi_db())
	{
		d = current_cfg();
		return d != NULL && d->only;
	}
	return db_in_scope();
}

static bool read_eligible(QueryDesc *qd)
{
	PlannedStmt *ps = qd->plannedstmt;
	ListCell *lc;
	int nrel = 0;
	bool only = false;

	if (!duck_route_reads || replicator_session() || qd->operation != CMD_SELECT || qd->dest == NULL || (qd->dest->mydest != DestRemote && qd->dest->mydest != DestRemoteExecute))
		return false;
	if (ps->rowMarks != NIL || ps->hasModifyingCTE)
		return false;
	foreach (lc, ps->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_RELATION)
		{
			if (!relation_routable(rte->relid))
				return false;
			if (relation_duckonly(rte->relid))
				only = true;
			nrel++;
		}
		else if (rte->rtekind == RTE_FUNCTION || rte->rtekind == RTE_TABLEFUNC)
			return false;
	}
	return nrel > 0 && (only || read_scope());
}

static bool deliver_rows(QueryDesc *qd, DuckResult *res, bool strict)
{
	TupleDesc td = qd->tupDesc;
	int natts = td->natts;
	int r;
	int c;
	FmgrInfo *finfo;
	Oid *ioparam;
	Datum *vals;
	bool *nulls;
	MemoryContext cxt;
	MemoryContext old;
	TupleTableSlot *slot;
	ErrorSaveContext esc = {T_ErrorSaveContext};
	bool ok = true;

	if (res->ncols != natts)
	{
		if (strict)
			ereport(ERROR, (errmsg("duck: RETURNING produced %d columns in DuckDB but Postgres expects %d", res->ncols, natts)));
		return false;
	}

	cxt = AllocSetContextCreate(CurrentMemoryContext, "duck route read", ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(cxt);
	finfo = palloc(sizeof(FmgrInfo) * natts);
	ioparam = palloc(sizeof(Oid) * natts);
	for (c = 0; c < natts; c++)
	{
		Oid inp;

		getTypeInputInfo(TupleDescAttr(td, c)->atttypid, &inp, &ioparam[c]);
		fmgr_info(inp, &finfo[c]);
	}
	vals = MemoryContextAllocHuge(CurrentMemoryContext, sizeof(Datum) * natts * (res->nrows ? res->nrows : 1));
	nulls = MemoryContextAllocHuge(CurrentMemoryContext, sizeof(bool) * natts * (res->nrows ? res->nrows : 1));
	for (r = 0; r < res->nrows && ok; r++)
		for (c = 0; c < natts; c++)
		{
			char *cell = res->cells[r * natts + c];
			size_t k = (size_t) r * natts + c;

			if (cell == NULL)
			{
				vals[k] = (Datum) 0;
				nulls[k] = true;
				continue;
			}
			nulls[k] = false;
			esc.error_occurred = false;
			if (!InputFunctionCallSafe(&finfo[c], cell, ioparam[c], TupleDescAttr(td, c)->atttypmod, (Node *) &esc, &vals[k]))
			{
				if (strict)
					ereport(ERROR, (errmsg("duck: RETURNING column \"%s\" value \"%s\" from DuckDB cannot be converted to type %s", NameStr(TupleDescAttr(td, c)->attname), cell, format_type_be(TupleDescAttr(td, c)->atttypid))));
				ok = false;
				break;
			}
		}
	MemoryContextSwitchTo(old);
	if (!ok)
	{
		MemoryContextDelete(cxt);
		return false;
	}

	qd->dest->rStartup(qd->dest, qd->operation, td);
	slot = MakeSingleTupleTableSlot(td, &TTSOpsVirtual);
	for (r = 0; r < res->nrows; r++)
	{
		ExecClearTuple(slot);
		for (c = 0; c < natts; c++)
		{
			slot->tts_values[c] = vals[(size_t) r * natts + c];
			slot->tts_isnull[c] = nulls[(size_t) r * natts + c];
		}
		ExecStoreVirtualTuple(slot);
		qd->dest->receiveSlot(slot, qd->dest);
	}
	qd->dest->rShutdown(qd->dest);
	ExecDropSingleTupleTableSlot(slot);
	qd->estate->es_processed = res->nrows;
	MemoryContextDelete(cxt);
	return true;
}

static bool route_read(QueryDesc *qd)
{
	DuckResult res;
	char err[512] = "";
	int rc;

	char *sql = bound_text(qd);

	rc = endpoint_exec(sql, &res, err, sizeof err);
	if (rc == 1 && strncmp(err, "partition: ", 11) == 0)
		ereport(ERROR, (errmsg("duck: reading the partition table was rejected: %s", err + 11)));
	if (txn_open && rc != 0)
		ereport(ERROR, (errmsg("duck: read inside a DuckDB transaction failed: %s", rc == 1 ? err : "lost connection to the SQL endpoint")));
	if (rc != 0)
	{
		elog(DEBUG1, "duck: read through DuckDB failed (%d), falling back to Postgres: %s", rc, err);
		return false;
	}
	if (!deliver_rows(qd, &res, false))
	{
		elog(DEBUG1, "duck: cannot convert the DuckDB result to Postgres types, falling back to Postgres");
		return false;
	}
	return true;
}

static bool relation_partitioned(Oid relid)
{
	const DuckDbCfg *d;
	char *name;
	bool hit;

	d = current_cfg();
	if (d == NULL)
		return false;
	name = get_rel_name(relid);
	if (name == NULL)
		return false;
	hit = duck_partition_table(d->name, name);
	pfree(name);
	return hit;
}

static bool insert_into_partition(QueryDesc *qd)
{
	PlannedStmt *ps = qd->plannedstmt;
	RangeTblEntry *rte;

	if (ps->commandType != CMD_INSERT || list_length(ps->resultRelations) != 1)
		return false;
	rte = rt_fetch(linitial_int(ps->resultRelations), ps->rtable);
	if (rte->rtekind != RTE_RELATION)
		return false;
	return relation_partitioned(rte->relid);
}

static void exec_write(const char *sql, DuckResult *res, const char *what, bool partition)
{
	if (partition && !txn_open && !IsTransactionBlock())
	{
		duck_exec_or_error(sql, res, what);
		return;
	}
	txn_begin_if_needed();
	txn_wrote = true;
	duck_exec_or_error(sql, res, what);
}

static void route_write(QueryDesc *qd)
{
	DuckResult res;
	uint64 n;
	const char *p;
	bool partition;

	partition = !txn_open && !IsTransactionBlock() && insert_into_partition(qd);
	exec_write(bound_text(qd), &res, partition ? "write to a partition table" : "write to DuckDB", partition);

	p = strrchr(res.tag, ' ');
	n = p != NULL ? strtoull(p + 1, NULL, 10) : 0;
	if (qd->plannedstmt->hasReturning && qd->tupDesc != NULL && qd->dest != NULL)
	{
		if (res.ncols == 0 && res.nrows == 0)
			res.ncols = qd->tupDesc->natts;
		deliver_rows(qd, &res, true);
	}
	qd->estate->es_processed = n;
}

#if PG_VERSION_NUM >= 180000
#define DUCK_RUN_PARAMS QueryDesc *qd, ScanDirection direction, uint64 count
#define DUCK_RUN_ARGS qd, direction, count
#else
#define DUCK_RUN_PARAMS QueryDesc *qd, ScanDirection direction, uint64 count, bool execute_once
#define DUCK_RUN_ARGS qd, direction, count, execute_once
#endif

static void duck_ExecutorRun(DUCK_RUN_PARAMS)
{
	if (direction == ForwardScanDirection && count == 0)
	{
		CmdType cmd = qd->plannedstmt->commandType;

		if (cmd == CMD_INSERT || cmd == CMD_UPDATE || cmd == CMD_DELETE || cmd == CMD_MERGE)
		{
			bool db_only = duckdb_only_active();

			if (db_only || writes_duckonly(qd->plannedstmt))
			{
				route_write(qd);
				return;
			}
		}
		if (read_eligible(qd) && route_read(qd))
			return;
	}
	if (prev_ExecutorRun)
		prev_ExecutorRun(DUCK_RUN_ARGS);
	else
		standard_ExecutorRun(DUCK_RUN_ARGS);
}

static bool ddl_statement(Node *stmt)
{
	switch (nodeTag(stmt))
	{
		case T_CreateStmt:
		case T_AlterTableStmt:
		case T_DropStmt:
		case T_IndexStmt:
		case T_RenameStmt:
		case T_CreateSchemaStmt:
		case T_ViewStmt:
			return true;
		default:
			return false;
	}
}

static bool replicated_name(const char *name)
{
	const DuckDbCfg *d = NULL;
	const char *p = duck_tables != NULL ? duck_tables : "";

	if (duck_multi_db())
	{
		d = current_cfg();
		if (d == NULL)
			return false;
		p = d->tables;
	}

	while (*p != '\0')
	{
		const char *colon = strchr(p, ':');
		const char *end = strchr(p, ',');
		size_t len;

		if (colon == NULL || (end != NULL && colon > end))
			return false;
		len = colon - p;
		if (strlen(name) == len && strncmp(p, name, len) == 0)
			return true;
		if (end == NULL)
			break;
		p = end + 1;
	}
	return false;
}

static List *drop_object_names(Node *obj)
{
	List *names;

	if (obj == NULL)
		return NIL;
	if (IsA(obj, TypeName))
		names = ((TypeName *) obj)->names;
	else if (IsA(obj, List))
		names = (List *) obj;
	else
		return NIL;
	if (names == NIL || !IsA(llast(names), String))
		return NIL;
	return names;
}

static bool rangevar_replicated(RangeVar *rv)
{
	return rv == NULL ? true : replicated_name(rv->relname);
}

static bool ddl_targets_replicated(Node *stmt)
{
	ListCell *lc;

	switch (nodeTag(stmt))
	{
		case T_CreateStmt:
			return rangevar_replicated(((CreateStmt *) stmt)->relation);
		case T_AlterTableStmt:
			return rangevar_replicated(((AlterTableStmt *) stmt)->relation);
		case T_IndexStmt:
			return rangevar_replicated(((IndexStmt *) stmt)->relation);
		case T_RenameStmt:
			return rangevar_replicated(((RenameStmt *) stmt)->relation);
		case T_ViewStmt:
			return rangevar_replicated(((ViewStmt *) stmt)->view);
		case T_DropStmt:
			foreach (lc, ((DropStmt *) stmt)->objects)
			{
				List *names = drop_object_names(lfirst(lc));

				if (names == NIL)
					continue;
				if (replicated_name(strVal(llast(names))))
					return true;
			}
			return false;
		case T_CreateSchemaStmt:
			return true;
		default:
			return false;
	}
}

static void note_ddl_target(const char *name, const char **only, const char **other)
{
	if (name == NULL)
		return;
	if (name_duckonly(name))
		*only = name;
	else
		*other = name;
}

static const char *dropped_index_table(List *names)
{
	Oid idx = RangeVarGetRelid(makeRangeVarFromNameList(names), NoLock, true);
	Oid rel;

	if (!OidIsValid(idx))
		return NULL;
	rel = IndexGetRelation(idx, true);
	return OidIsValid(rel) ? get_rel_name(rel) : NULL;
}

static void ddl_split_targets(Node *stmt, const char **only, const char **other)
{
	ListCell *lc;
	DropStmt *ds;

	*only = NULL;
	*other = NULL;
	switch (nodeTag(stmt))
	{
		case T_CreateStmt:
			note_ddl_target(((CreateStmt *) stmt)->relation->relname, only, other);
			break;
		case T_AlterTableStmt:
			note_ddl_target(((AlterTableStmt *) stmt)->relation->relname, only, other);
			break;
		case T_IndexStmt:
			note_ddl_target(((IndexStmt *) stmt)->relation->relname, only, other);
			break;
		case T_RenameStmt:
			if (((RenameStmt *) stmt)->relation != NULL)
				note_ddl_target(((RenameStmt *) stmt)->relation->relname, only, other);
			break;
		case T_ViewStmt:
			note_ddl_target(((ViewStmt *) stmt)->view->relname, only, other);
			break;
		case T_DropStmt:
			ds = (DropStmt *) stmt;
			foreach (lc, ds->objects)
			{
				Node *obj = lfirst(lc);
				List *names = drop_object_names(obj);

				if (names == NIL)
					continue;
				if (ds->removeType == OBJECT_INDEX)
				{
					const char *table = dropped_index_table(names);

					if (table != NULL && name_duckonly(table))
						*only = table;
					else
						*other = strVal(llast(names));
				}
				else
					note_ddl_target(strVal(llast(names)), only, other);
			}
			break;
		default:
			break;
	}
}

static bool rangevar_duckonly(RangeVar *rv)
{
	Oid relid;

	if (rv == NULL)
		return false;
	relid = RangeVarGetRelid(rv, NoLock, true);
	return OidIsValid(relid) && relation_duckonly(relid);
}

static bool replica_identity_stmt(Node *stmt)
{
	AlterTableStmt *a;
	ListCell *lc;

	if (nodeTag(stmt) != T_AlterTableStmt)
		return false;
	a = (AlterTableStmt *) stmt;
	if (a->cmds == NIL)
		return false;
	foreach (lc, a->cmds)
	{
		AlterTableCmd *c = lfirst_node(AlterTableCmd, lc);

		if (c->subtype != AT_ReplicaIdentity)
			return false;
	}
	return true;
}

static bool utility_allowed(Node *stmt)
{
	switch (nodeTag(stmt))
	{
		case T_TransactionStmt:
		case T_VariableSetStmt:
		case T_VariableShowStmt:
		case T_DiscardStmt:
		case T_FetchStmt:
		case T_ClosePortalStmt:
		case T_DeallocateStmt:
		case T_PrepareStmt:
		case T_ExecuteStmt:
		case T_ExplainStmt:
			return true;
		case T_CreatePublicationStmt:
		case T_AlterPublicationStmt:
			return true;
		case T_AlterSystemStmt:
		case T_AlterDatabaseSetStmt:
		case T_GrantStmt:
		case T_GrantRoleStmt:
		case T_CreateRoleStmt:
		case T_AlterRoleStmt:
		case T_DropRoleStmt:
			return true;
		default:
			return false;
	}
}

#define COPY_BATCH_ROWS 1000
#define COPY_PARTITION_BATCH_ROWS 10000
#define PG_EPOCH_OFFSET_US INT64CONST(946684800000000)

typedef struct CopyCsvOpts
{
	bool csv;
	bool header;
	char delimiter;
	char quote;
	char escape;
	bool escape_set;
	const char *null_str;
} CopyCsvOpts;

static bool copy_opt_char(DefElem *d, char *out)
{
	const char *s;

	if (d->arg == NULL || !IsA(d->arg, String))
		return false;
	s = strVal(d->arg);
	if (strlen(s) != 1)
		return false;
	*out = s[0];
	return true;
}

static bool copy_opt_bool(DefElem *d, bool *out)
{
	if (d->arg == NULL)
	{
		*out = true;
		return true;
	}
	if (IsA(d->arg, Boolean))
	{
		*out = boolVal(d->arg);
		return true;
	}
	if (IsA(d->arg, Integer))
	{
		if (intVal(d->arg) != 0 && intVal(d->arg) != 1)
			return false;
		*out = intVal(d->arg) == 1;
		return true;
	}
	if (IsA(d->arg, String))
	{
		const char *s = strVal(d->arg);

		if (pg_strcasecmp(s, "true") == 0 || pg_strcasecmp(s, "on") == 0)
			*out = true;
		else if (pg_strcasecmp(s, "false") == 0 || pg_strcasecmp(s, "off") == 0)
			*out = false;
		else
			return false;
		return true;
	}
	return false;
}

static bool copy_csv_options(CopyStmt *stmt, CopyCsvOpts *o)
{
	ListCell *lc;
	bool ok = true;

	memset(o, 0, sizeof *o);
	o->delimiter = ',';
	o->quote = '"';
	o->null_str = "";
	foreach (lc, stmt->options)
	{
		DefElem *d = lfirst_node(DefElem, lc);

		if (strcmp(d->defname, "format") == 0)
			o->csv = d->arg != NULL && IsA(d->arg, String) && strcmp(strVal(d->arg), "csv") == 0;
		else if (strcmp(d->defname, "delimiter") == 0)
			ok = ok && copy_opt_char(d, &o->delimiter);
		else if (strcmp(d->defname, "quote") == 0)
			ok = ok && copy_opt_char(d, &o->quote);
		else if (strcmp(d->defname, "escape") == 0)
		{
			ok = ok && copy_opt_char(d, &o->escape);
			o->escape_set = true;
		}
		else if (strcmp(d->defname, "null") == 0)
		{
			if (d->arg == NULL || !IsA(d->arg, String))
				ok = false;
			else
				o->null_str = strVal(d->arg);
		}
		else if (strcmp(d->defname, "header") == 0)
			ok = ok && copy_opt_bool(d, &o->header);
		else
			ok = false;
	}
	if (!o->escape_set)
		o->escape = o->quote;
	return o->csv && ok;
}

static bool copy_stmt_binary(CopyStmt *stmt)
{
	ListCell *lc;
	bool binary = false;

	foreach (lc, stmt->options)
	{
		DefElem *d = lfirst_node(DefElem, lc);

		if (strcmp(d->defname, "format") == 0)
			binary = d->arg != NULL && strcmp(strVal(d->arg), "binary") == 0;
	}
	return binary;
}

static bool copy_stmt_routable(CopyStmt *stmt)
{
	CopyCsvOpts o;

	if (!stmt->is_from || stmt->is_program || stmt->filename != NULL || stmt->whereClause != NULL)
		return false;
	return copy_stmt_binary(stmt) || copy_csv_options(stmt, &o);
}

static void copy_send_in_response(int ncols, int format)
{
	StringInfoData b;
	int i;

	pq_beginmessage(&b, 'G');
	pq_sendbyte(&b, format);
	pq_sendint16(&b, (uint16) ncols);
	for (i = 0; i < ncols; i++)
		pq_sendint16(&b, format);
	pq_endmessage(&b);
	pq_flush();
}

static void copy_read_all(StringInfo data, FILE *out)
{
	StringInfoData msg;

	initStringInfo(&msg);
	for (;;)
	{
		int mtype;

		pq_startmsgread();
		mtype = pq_getbyte();
		if (mtype == EOF)
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("duck: lost connection during COPY into DuckDB")));
		if (pq_getmessage(&msg, PQ_LARGE_MESSAGE_LIMIT))
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("duck: lost connection during COPY into DuckDB")));
		if (mtype == 'd' && out != NULL)
		{
			if (msg.len > 0 && fwrite(msg.data, 1, msg.len, out) != (size_t) msg.len)
				ereport(ERROR, (errcode_for_file_access(), errmsg("duck: cannot write the temporary file for COPY CSV: %m")));
		}
		else if (mtype == 'd')
			appendBinaryStringInfo(data, msg.data, msg.len);
		else if (mtype == 'c')
			break;
		else if (mtype == 'f')
			ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("duck: COPY was cancelled by the client: %s", msg.data)));
		else
			ereport(ERROR, (errcode(ERRCODE_PROTOCOL_VIOLATION), errmsg("duck: invalid message in COPY: '%c'", mtype)));
	}
}

static void copy_need(StringInfo data, size_t *pos, size_t n)
{
	if (*pos + n > (size_t) data->len)
		ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY data is truncated")));
}

static void copy_append_ident(StringInfo s, const char *name)
{
	const char *p;

	appendStringInfoChar(s, '"');
	for (p = name; *p; p++)
	{
		if (*p == '"')
			appendStringInfoChar(s, '"');
		appendStringInfoChar(s, *p);
	}
	appendStringInfoChar(s, '"');
}

static void copy_append_text(StringInfo s, const char *p, int len)
{
	int i;

	appendStringInfoChar(s, '\'');
	for (i = 0; i < len; i++)
	{
		if (p[i] == '\'')
			appendStringInfoChar(s, '\'');
		appendStringInfoChar(s, p[i]);
	}
	appendStringInfoChar(s, '\'');
}

static void copy_append_double(StringInfo s, double d)
{
	if (isnan(d))
		appendStringInfoString(s, "'nan'::DOUBLE");
	else if (isinf(d))
		appendStringInfoString(s, d > 0 ? "'inf'::DOUBLE" : "'-inf'::DOUBLE");
	else
		appendStringInfo(s, "%.17g", d);
}

static void copy_append_value(StringInfo s, Oid typid, const char *p, int len)
{
	switch (typid)
	{
		case INT2OID:
		{
			uint16 v;

			if (len != 2) break;
			memcpy(&v, p, 2);
			appendStringInfo(s, "%d", (int) (int16) pg_ntoh16(v));
			return;
		}
		case INT4OID:
		{
			uint32 v;

			if (len != 4) break;
			memcpy(&v, p, 4);
			appendStringInfo(s, "%d", (int) pg_ntoh32(v));
			return;
		}
		case INT8OID:
		{
			uint64 v;

			if (len != 8) break;
			memcpy(&v, p, 8);
			appendStringInfo(s, "%lld", (long long) pg_ntoh64(v));
			return;
		}
		case FLOAT4OID:
		{
			uint32 v;
			float f;

			if (len != 4) break;
			memcpy(&v, p, 4);
			v = pg_ntoh32(v);
			memcpy(&f, &v, 4);
			copy_append_double(s, (double) f);
			return;
		}
		case FLOAT8OID:
		{
			uint64 v;
			double d;

			if (len != 8) break;
			memcpy(&v, p, 8);
			v = pg_ntoh64(v);
			memcpy(&d, &v, 8);
			copy_append_double(s, d);
			return;
		}
		case BOOLOID:
			if (len != 1) break;
			appendStringInfoString(s, p[0] != 0 ? "TRUE" : "FALSE");
			return;
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
		case NAMEOID:
			copy_append_text(s, p, len);
			return;
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		{
			uint64 v;
			int64 us;

			if (len != 8) break;
			memcpy(&v, p, 8);
			us = (int64) pg_ntoh64(v);
			if (us == PG_INT64_MAX || us == PG_INT64_MIN)
				ereport(ERROR, (errmsg("duck: COPY does not support infinite timestamp values yet")));
			us += PG_EPOCH_OFFSET_US;
			if (typid == TIMESTAMPTZOID)
				appendStringInfo(s, "(TIMESTAMPTZ '1970-01-01 00:00:00+00' + to_microseconds(%lld))", (long long) us);
			else
				appendStringInfo(s, "(TIMESTAMP '1970-01-01 00:00:00' + to_microseconds(%lld))", (long long) us);
			return;
		}
		case BITOID:
		{
			uint32 nbits;

			if (len < 4) break;
			memcpy(&nbits, p, 4);
			nbits = pg_ntoh32(nbits);
			if (nbits != 1 || len != 5)
				break;
			appendStringInfoString(s, (p[4] & 0x80) ? "TRUE" : "FALSE");
			return;
		}
		default:
			break;
	}
	ereport(ERROR, (errmsg("duck: COPY does not support column type OID %u or the field length is invalid", typid)));
}

static void copy_append_literal(StringInfo s, const char *v)
{
	copy_append_text(s, v, (int) strlen(v));
}

static void copy_csv_double(StringInfo s, double d)
{
	if (isnan(d))
		appendStringInfoString(s, "nan");
	else if (isinf(d))
		appendStringInfoString(s, d > 0 ? "inf" : "-inf");
	else
		appendStringInfo(s, "%.17g", d);
}

static void copy_csv_field(StringInfo s, Oid typid, const char *p, int len)
{
	int i;

	switch (typid)
	{
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
		case NAMEOID:
			appendStringInfoChar(s, '"');
			for (i = 0; i < len; i++)
			{
				if (p[i] == '"')
					appendStringInfoChar(s, '"');
				appendStringInfoChar(s, p[i]);
			}
			appendStringInfoChar(s, '"');
			return;
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		{
			uint64 v;
			int64 us;
			int64 secs;
			int64 rem;
			struct tm g;
			time_t t;

			if (len != 8)
				break;
			memcpy(&v, p, 8);
			us = (int64) pg_ntoh64(v);
			if (us == PG_INT64_MAX || us == PG_INT64_MIN)
				ereport(ERROR, (errmsg("duck: COPY does not support infinite timestamp values yet")));
			us += PG_EPOCH_OFFSET_US;
			secs = us >= 0 ? us / 1000000 : (us - 999999) / 1000000;
			rem = us - secs * 1000000;
			t = (time_t) secs;
			gmtime_r(&t, &g);
			appendStringInfo(s, "\"%04d-%02d-%02d %02d:%02d:%02d.%06lld\"", g.tm_year + 1900, g.tm_mon + 1, g.tm_mday, g.tm_hour, g.tm_min, g.tm_sec, (long long) rem);
			return;
		}
		case FLOAT4OID:
		{
			uint32 v;
			float f;

			if (len != 4)
				break;
			memcpy(&v, p, 4);
			v = pg_ntoh32(v);
			memcpy(&f, &v, 4);
			copy_csv_double(s, (double) f);
			return;
		}
		case FLOAT8OID:
		{
			uint64 v;
			double d;

			if (len != 8)
				break;
			memcpy(&v, p, 8);
			v = pg_ntoh64(v);
			memcpy(&d, &v, 8);
			copy_csv_double(s, d);
			return;
		}
		default:
			copy_append_value(s, typid, p, len);
			return;
	}
	copy_append_value(s, typid, p, len);
}

static void copy_csv_flush(DuckResult *res, const char *prefix, int prefix_len, int ncols, StringInfo csv, int nbatch)
{
	char path[MAXPGPATH];
	StringInfoData q;
	FILE *f;
	int i;

	snprintf(path, sizeof path, "%s/duck_copy_%d_%d.csv", DataDir, MyProcPid, nbatch);
	f = AllocateFile(path, PG_BINARY_W);
	if (f == NULL)
		ereport(ERROR, (errcode_for_file_access(), errmsg("duck: cannot create temporary file \"%s\" for COPY: %m", path)));
	if (fwrite(csv->data, 1, csv->len, f) != (size_t) csv->len)
	{
		FreeFile(f);
		unlink(path);
		ereport(ERROR, (errcode_for_file_access(), errmsg("duck: cannot write the temporary file for COPY: %m")));
	}
	FreeFile(f);
	resetStringInfo(csv);

	initStringInfo(&q);
	appendBinaryStringInfo(&q, prefix, prefix_len);
	appendStringInfoString(&q, " SELECT * FROM read_csv(");
	copy_append_literal(&q, path);
	appendStringInfoString(&q, ", auto_detect = false, header = false, delim = ',', quote = '\"', escape = '\"', allow_quoted_nulls = false, nullstr = '', columns = {");
	for (i = 0; i < ncols; i++)
		appendStringInfo(&q, "%s'c%d': 'VARCHAR'", i > 0 ? ", " : "", i);
	appendStringInfoString(&q, "})");
	exec_write(q.data, res, "COPY into DuckDB", true);
	unlink(path);
	pfree(q.data);
}

static void copy_csv_from_duckdb(CopyStmt *stmt, const CopyCsvOpts *o, QueryCompletion *qc)
{
	StringInfoData sql;
	char path[MAXPGPATH];
	char ch[2] = {0, 0};
	Oid relid;
	ListCell *lc;
	int ncols = list_length(stmt->attlist);
	FILE *volatile f;
	DuckResult res;
	const char *p;
	bool partition;
	int i;

	if (ncols == 0)
		ereport(ERROR, (errmsg("duck: COPY into DuckDB must list the column names")));
	if (GetDatabaseEncoding() != PG_UTF8 || pg_get_client_encoding() != PG_UTF8)
		ereport(ERROR, (errmsg("duck: COPY CSV into DuckDB requires client_encoding and the database encoding to be UTF8")));
	relid = RangeVarGetRelid(stmt->relation, AccessShareLock, false);
	if (!relation_routable(relid))
		ereport(ERROR, (errmsg("duck: COPY into a table that is not in DuckDB")));
	partition = relation_partitioned(relid);
	initStringInfo(&sql);
	appendStringInfoString(&sql, partition ? "INSERT INTO " : "COPY ");
	copy_append_ident(&sql, get_rel_name(relid));
	appendStringInfoString(&sql, " (");
	foreach (lc, stmt->attlist)
	{
		char *cname = strVal(lfirst(lc));

		if (get_attnum(relid, cname) == InvalidAttrNumber)
			ereport(ERROR, (errcode(ERRCODE_UNDEFINED_COLUMN), errmsg("column \"%s\" does not exist", cname)));
		if (lc != list_head(stmt->attlist))
			appendStringInfoString(&sql, ", ");
		copy_append_ident(&sql, cname);
	}
	snprintf(path, sizeof path, "%s/duck_copy_%d.csv", DataDir, MyProcPid);
	if (partition)
	{
		appendStringInfoString(&sql, ") SELECT * FROM read_csv(");
		copy_append_literal(&sql, path);
		appendStringInfoString(&sql, ", auto_detect = false, allow_quoted_nulls = false, delim = ");
		ch[0] = o->delimiter;
		copy_append_literal(&sql, ch);
		appendStringInfoString(&sql, ", quote = ");
		ch[0] = o->quote;
		copy_append_literal(&sql, ch);
		appendStringInfoString(&sql, ", escape = ");
		ch[0] = o->escape;
		copy_append_literal(&sql, ch);
		appendStringInfoString(&sql, ", nullstr = ");
		copy_append_literal(&sql, o->null_str);
		appendStringInfo(&sql, ", header = %s, columns = {", o->header ? "true" : "false");
		for (i = 0; i < ncols; i++)
			appendStringInfo(&sql, "%s'c%d': 'VARCHAR'", i > 0 ? ", " : "", i);
		appendStringInfoString(&sql, "})");
	}
	else
	{
		appendStringInfoString(&sql, ") FROM ");
		copy_append_literal(&sql, path);
		appendStringInfoString(&sql, " (FORMAT CSV, AUTO_DETECT false, ALLOW_QUOTED_NULLS false, DELIMITER ");
		ch[0] = o->delimiter;
		copy_append_literal(&sql, ch);
		appendStringInfoString(&sql, ", QUOTE ");
		ch[0] = o->quote;
		copy_append_literal(&sql, ch);
		appendStringInfoString(&sql, ", ESCAPE ");
		ch[0] = o->escape;
		copy_append_literal(&sql, ch);
		appendStringInfoString(&sql, ", NULL ");
		copy_append_literal(&sql, o->null_str);
		appendStringInfo(&sql, ", HEADER %s)", o->header ? "true" : "false");
	}

	f = AllocateFile(path, PG_BINARY_W);
	if (f == NULL)
		ereport(ERROR, (errcode_for_file_access(), errmsg("duck: cannot create temporary file \"%s\" for COPY CSV: %m", path)));
	PG_TRY();
	{
		copy_send_in_response(ncols, 0);
		copy_read_all(NULL, f);
		if (FreeFile(f) != 0)
		{
			f = NULL;
			ereport(ERROR, (errcode_for_file_access(), errmsg("duck: cannot close temporary file \"%s\" for COPY CSV: %m", path)));
		}
		f = NULL;
		exec_write(sql.data, &res, "COPY CSV into DuckDB", partition);
	}
	PG_FINALLY();
	{
		if (f != NULL)
			FreeFile(f);
		unlink(path);
	}
	PG_END_TRY();
	p = strrchr(res.tag, ' ');
	if (qc != NULL)
		SetQueryCompletion(qc, CMDTAG_COPY, p != NULL ? strtoull(p + 1, NULL, 10) : 0);
}

static void copy_from_duckdb(CopyStmt *stmt, QueryCompletion *qc)
{
	StringInfoData data;
	StringInfoData sql;
	Oid relid;
	char *relname;
	ListCell *lc;
	Oid *types;
	int ncols = list_length(stmt->attlist);
	int col = 0;
	size_t pos = 0;
	int32 extlen;
	int64 total = 0;
	int batch = 0;
	DuckResult res;
	CopyCsvOpts csv;
	bool partition;

	if (!copy_stmt_binary(stmt) && copy_csv_options(stmt, &csv))
	{
		copy_csv_from_duckdb(stmt, &csv, qc);
		return;
	}
	if (ncols == 0)
		ereport(ERROR, (errmsg("duck: COPY into DuckDB must list the column names")));
	relid = RangeVarGetRelid(stmt->relation, AccessShareLock, false);
	if (!relation_routable(relid))
		ereport(ERROR, (errmsg("duck: COPY into a table that is not in DuckDB")));
	relname = get_rel_name(relid);
	partition = relation_partitioned(relid);
	types = palloc(sizeof(Oid) * ncols);
	initStringInfo(&sql);
	appendStringInfoString(&sql, "INSERT INTO ");
	copy_append_ident(&sql, relname);
	appendStringInfoString(&sql, " (");
	foreach (lc, stmt->attlist)
	{
		char *cname = strVal(lfirst(lc));
		AttrNumber attnum = get_attnum(relid, cname);

		if (attnum == InvalidAttrNumber)
			ereport(ERROR, (errcode(ERRCODE_UNDEFINED_COLUMN), errmsg("column \"%s\" does not exist", cname)));
		types[col] = get_atttype(relid, attnum);
		if (col > 0)
			appendStringInfoString(&sql, ", ");
		copy_append_ident(&sql, cname);
		col++;
	}
	appendStringInfoString(&sql, ") VALUES ");

	copy_send_in_response(ncols, 1);
	initStringInfo(&data);
	copy_read_all(&data, NULL);

	copy_need(&data, &pos, 11 + 4 + 4);
	if (memcmp(data.data, "PGCOPY\n\377\r\n\0", 11) != 0)
		ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY is missing the PGCOPY header")));
	pos = 11;
	pos += 4;
	memcpy(&extlen, data.data + pos, 4);
	pos += 4;
	extlen = (int32) pg_ntoh32((uint32) extlen);
	if (extlen < 0)
		ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY has a negative header extension length")));
	copy_need(&data, &pos, (size_t) extlen);
	pos += (size_t) extlen;

	{
		const char *prefix = sql.data;
		int prefix_len = sql.len - 8;
		StringInfoData csv;
		int nbatch = 0;

		initStringInfo(&csv);
	for (;;)
	{
		uint16 nf;
		int i;

		copy_need(&data, &pos, 2);
		memcpy(&nf, data.data + pos, 2);
		pos += 2;
		if ((int16) pg_ntoh16(nf) == -1)
			break;
		if ((int) pg_ntoh16(nf) != ncols)
			ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY has %d fields, expected %d", (int) pg_ntoh16(nf), ncols)));

		if (partition)
		{
			for (i = 0; i < ncols; i++)
			{
				int32 flen;

				copy_need(&data, &pos, 4);
				memcpy(&flen, data.data + pos, 4);
				pos += 4;
				flen = (int32) pg_ntoh32((uint32) flen);
				if (i > 0)
					appendStringInfoChar(&csv, ',');
				if (flen == -1)
					continue;
				if (flen < 0)
					ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY has a negative field length")));
				copy_need(&data, &pos, (size_t) flen);
				copy_csv_field(&csv, types[i], data.data + pos, flen);
				pos += (size_t) flen;
			}
			appendStringInfoChar(&csv, '\n');
		}
		else
		{
			if (batch > 0)
				appendStringInfoString(&sql, ", ");
			appendStringInfoChar(&sql, '(');
			for (i = 0; i < ncols; i++)
			{
				int32 flen;

				copy_need(&data, &pos, 4);
				memcpy(&flen, data.data + pos, 4);
				pos += 4;
				flen = (int32) pg_ntoh32((uint32) flen);
				if (i > 0)
					appendStringInfoString(&sql, ", ");
				if (flen == -1)
				{
					appendStringInfoString(&sql, "NULL");
					continue;
				}
				if (flen < 0)
					ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY has a negative field length")));
				copy_need(&data, &pos, (size_t) flen);
				copy_append_value(&sql, types[i], data.data + pos, flen);
				pos += (size_t) flen;
			}
			appendStringInfoChar(&sql, ')');
		}
		batch++;
		total++;
		if (batch == (partition ? COPY_PARTITION_BATCH_ROWS : COPY_BATCH_ROWS))
		{
			if (partition)
			{
				copy_csv_flush(&res, prefix, prefix_len, ncols, &csv, nbatch++);
			}
			else
			{
				exec_write(sql.data, &res, "COPY into DuckDB", false);
				resetStringInfo(&sql);
				appendStringInfoString(&sql, "INSERT INTO ");
				copy_append_ident(&sql, relname);
				appendStringInfoString(&sql, " (");
				foreach (lc, stmt->attlist)
				{
					if (lc != list_head(stmt->attlist))
						appendStringInfoString(&sql, ", ");
					copy_append_ident(&sql, strVal(lfirst(lc)));
				}
				appendStringInfoString(&sql, ") VALUES ");
			}
			batch = 0;
		}
	}
	if (batch > 0)
	{
		if (partition)
			copy_csv_flush(&res, prefix, prefix_len, ncols, &csv, nbatch++);
		else
			exec_write(sql.data, &res, "COPY into DuckDB", false);
	}
	}
	if (qc != NULL)
		SetQueryCompletion(qc, CMDTAG_COPY, (uint64) total);
}

static bool duckonly_table_utility(Node *stmt, QueryCompletion *qc)
{
	ListCell *lc;

	if (IsA(stmt, CopyStmt))
	{
		CopyStmt *cs = (CopyStmt *) stmt;

		if (!rangevar_duckonly(cs->relation))
			return false;
		if (!cs->is_from)
			ereport(ERROR, (errmsg("duck: COPY TO is not supported for DuckDB-only table \"%s\"; read it with SELECT", cs->relation->relname)));
		if (!copy_stmt_routable(cs))
			ereport(ERROR, (errmsg("duck: COPY into DuckDB-only table \"%s\" only supports FROM STDIN with FORMAT binary or csv", cs->relation->relname)));
		copy_from_duckdb(cs, qc);
		return true;
	}
	if (IsA(stmt, TruncateStmt))
	{
		foreach (lc, ((TruncateStmt *) stmt)->relations)
		{
			RangeVar *rv = lfirst_node(RangeVar, lc);

			if (rangevar_duckonly(rv))
				ereport(ERROR, (errmsg("duck: TRUNCATE is not supported for DuckDB-only table \"%s\"; use DELETE", rv->relname)));
		}
	}
	return false;
}

static const char *serial_duck_type(const char *name)
{
	if (pg_strcasecmp(name, "serial") == 0 || pg_strcasecmp(name, "serial4") == 0)
		return "INTEGER";
	if (pg_strcasecmp(name, "bigserial") == 0 || pg_strcasecmp(name, "serial8") == 0)
		return "BIGINT";
	if (pg_strcasecmp(name, "smallserial") == 0 || pg_strcasecmp(name, "serial2") == 0)
		return "SMALLINT";
	return NULL;
}

static char *duck_ddl_text(const char *src, Node *stmt, int stmt_loc, List **seqs)
{
	CreateStmt *cs;
	StringInfoData out;
	ListCell *lc;
	const char *cur = src;
	bool any = false;

	*seqs = NIL;
	if (stmt_loc < 0 || nodeTag(stmt) != T_CreateStmt)
		return (char *) src;
	cs = (CreateStmt *) stmt;
	initStringInfo(&out);
	foreach (lc, cs->tableElts)
	{
		Node *elt = lfirst(lc);
		ColumnDef *cd;
		TypeName *tn;
		const char *tname;
		const char *dtype;
		char seq[NAMEDATALEN * 2 + 8];
		int off;
		size_t len;

		if (!IsA(elt, ColumnDef))
			continue;
		cd = (ColumnDef *) elt;
		tn = cd->typeName;
		if (tn == NULL || tn->location < 0 || list_length(tn->names) != 1)
			continue;
		tname = strVal(linitial(tn->names));
		dtype = serial_duck_type(tname);
		if (dtype == NULL)
			continue;
		off = tn->location - stmt_loc;
		len = strlen(tname);
		if (off < (int) (cur - src) || (size_t) off + len > strlen(src) || pg_strncasecmp(src + off, tname, len) != 0)
			continue;
		snprintf(seq, sizeof seq, "%s_%s_seq", cs->relation->relname, cd->colname);
		appendBinaryStringInfo(&out, cur, src + off - cur);
		appendStringInfo(&out, "%s DEFAULT nextval('%s')", dtype, seq);
		*seqs = lappend(*seqs, psprintf("CREATE SEQUENCE IF NOT EXISTS %s", seq));
		cur = src + off + len;
		any = true;
	}
	if (!any)
		return (char *) src;
	appendStringInfoString(&out, cur);
	return out.data;
}

static int utility_depth = 0;

static void run_utility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree, ProcessUtilityContext context, ParamListInfo params, QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	if (prev_ProcessUtility)
		prev_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
}

static void duck_utility_top(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree, ProcessUtilityContext context, ParamListInfo params, QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	Node *stmt = pstmt->utilityStmt;
	bool db_only = duckdb_only_active();
	bool schema_ddl = ddl_statement(stmt) && !replica_identity_stmt(stmt);
	bool table_ddl = false;
	bool ddl;
	char *repl_sql = NULL;
	List *repl_seqs = NIL;

	if (!db_only && duck_multi_db() && !replicator_session())
	{
		if (schema_ddl)
		{
			const char *only_t;
			const char *other_t;

			ddl_split_targets(stmt, &only_t, &other_t);
			if (only_t != NULL && other_t != NULL)
				ereport(ERROR, (errmsg("duck: DDL cannot change DuckDB-only table \"%s\" together with table \"%s\"; run separate statements", only_t, other_t)));
			table_ddl = only_t != NULL;
		}
		if (duckonly_table_utility(stmt, qc))
			return;
	}
	ddl = (db_only || table_ddl) && schema_ddl;

	if (db_only && nodeTag(stmt) == T_CopyStmt && copy_stmt_routable((CopyStmt *) stmt))
	{
		copy_from_duckdb((CopyStmt *) stmt, qc);
		return;
	}
	if (db_only && !ddl && !utility_allowed(stmt) && !replica_identity_stmt(stmt))
		ereport(ERROR, (errmsg("duck: this statement writes data but duck.duckdb_only = on only allows INSERT/UPDATE/DELETE and DDL")));

	if (ddl)
	{
		DuckResult res;
		List *seqs;
		char *sql = duck_ddl_text(stmt_slice(queryString, pstmt->stmt_location, pstmt->stmt_len), pstmt->utilityStmt, pstmt->stmt_location, &seqs);
		ListCell *sc;

		txn_begin_if_needed();
		txn_wrote = true;
		foreach (sc, seqs)
			duck_exec_or_error((char *) lfirst(sc), &res, "create a sequence in DuckDB");
		duck_exec_or_error(sql, &res, "apply DDL to DuckDB");
	}
	if (!db_only && !table_ddl && schema_ddl && ddl_targets_replicated(stmt))
		repl_sql = duck_ddl_text(stmt_slice(queryString, pstmt->stmt_location, pstmt->stmt_len), pstmt->utilityStmt, pstmt->stmt_location, &repl_seqs);
	run_utility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	if (repl_sql != NULL)
	{
		ListCell *rc;

		foreach (rc, repl_seqs)
		{
			char *seq_sql = (char *) lfirst(rc);

#if PG_VERSION_NUM >= 180000
			LogLogicalMessage("duck_ddl", seq_sql, strlen(seq_sql), true, false);
#else
			LogLogicalMessage("duck_ddl", seq_sql, strlen(seq_sql), true);
#endif
		}
#if PG_VERSION_NUM >= 180000
		LogLogicalMessage("duck_ddl", repl_sql, strlen(repl_sql), true, false);
#else
		LogLogicalMessage("duck_ddl", repl_sql, strlen(repl_sql), true);
#endif
	}
}

static void duck_ProcessUtility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree, ProcessUtilityContext context, ParamListInfo params, QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	if (utility_depth > 0)
	{
		run_utility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
		return;
	}
	utility_depth++;
	PG_TRY();
	{
		duck_utility_top(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	}
	PG_FINALLY();
	{
		utility_depth--;
	}
	PG_END_TRY();
}

static void duck_xact_cb(XactEvent event, void *arg)
{
	DuckResult res;
	char err[512] = "";
	int rc;

	switch (event)
	{
		case XACT_EVENT_PRE_PREPARE:
			if (txn_open)
				ereport(ERROR, (errmsg("duck: PREPARE TRANSACTION is not supported when DuckDB writes are involved")));
			break;
		case XACT_EVENT_PRE_COMMIT:
			if (!txn_open)
				break;
			if (txn_poisoned)
			{
				endpoint_exec("ROLLBACK", &res, err, sizeof err);
				txn_open = false;
				txn_wrote = false;
				txn_poisoned = false;
				ereport(ERROR, (errmsg("duck: ROLLBACK TO SAVEPOINT after a DuckDB write cannot be undone; aborting the transaction")));
			}
			rc = endpoint_exec("COMMIT", &res, err, sizeof err);
			txn_open = false;
			txn_wrote = false;
			if (rc != 0)
				ereport(ERROR, (errmsg("duck: DuckDB commit failed: %s", rc == 1 ? err : "lost connection to the SQL endpoint")));
			break;
		case XACT_EVENT_ABORT:
			if (txn_open)
				endpoint_exec("ROLLBACK", &res, err, sizeof err);
			txn_open = false;
			txn_wrote = false;
			txn_poisoned = false;
			break;
		default:
			break;
	}
}

static void duck_subxact_cb(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void *arg)
{
	if (event == SUBXACT_EVENT_ABORT_SUB && txn_wrote)
		txn_poisoned = true;
}

void duck_route_init(void)
{
	prev_ExecutorRun = ExecutorRun_hook;
	ExecutorRun_hook = duck_ExecutorRun;
	prev_ProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = duck_ProcessUtility;
	RegisterXactCallback(duck_xact_cb, NULL);
	RegisterSubXactCallback(duck_subxact_cb, NULL);
}
