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
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "nodes/miscnodes.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"
#include "tcop/dest.h"
#include "tcop/utility.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/fmgroids.h"
#include "duck.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static ExecutorRun_hook_type prev_ExecutorRun = NULL;
static ProcessUtility_hook_type prev_ProcessUtility = NULL;

static int sess_fd = -1;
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

static bool recv_frame(int fd, char *kind, char **payload, uint32 *len)
{
	char hdr[5];
	uint32 be;

	if (!io_recv(fd, hdr, 5))
		return false;
	memcpy(&be, hdr + 1, 4);
	*kind = hdr[0];
	*len = ntohl(be);
	if (*len > 16 * 1024 * 1024)
		return false;
	*payload = palloc(*len + 1);
	if (*len > 0 && !io_recv(fd, *payload, *len))
		return false;
	(*payload)[*len] = '\0';
	return true;
}

static int endpoint_connect(void)
{
	struct sockaddr_in sa;
	struct timeval tv = {30, 0};
	char host[64];
	const char *colon;
	int fd;

	if (duck_sql_listen == NULL || *duck_sql_listen == '\0')
		return -1;
	colon = strrchr(duck_sql_listen, ':');
	if (colon == NULL || colon - duck_sql_listen >= (long) sizeof host)
		return -1;
	memcpy(host, duck_sql_listen, colon - duck_sql_listen);
	host[colon - duck_sql_listen] = '\0';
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
	char kind;
	char *pl;
	uint32 len;
	int fd;

	if (sess_fd >= 0)
		return 0;
	token = duck_read_token(duck_token_file != NULL ? duck_token_file : "");
	if (token == NULL)
		return -1;
	fd = endpoint_connect();
	if (fd < 0)
		return -1;
	if (!send_frame(fd, 'A', token, (uint32) strlen(token)) || !recv_frame(fd, &kind, &pl, &len) || kind != 'O')
	{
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
		goto broken;
	for (;;)
	{
		if (!recv_frame(sess_fd, &kind, &pl, &len))
			goto broken;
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
				if (res->nrows * res->ncols >= res->cap)
				{
					res->cap = res->cap == 0 ? 256 : res->cap * 2;
					if (res->cells == NULL)
						res->cells = palloc(sizeof(char *) * res->cap);
					else
						res->cells = repalloc(res->cells, sizeof(char *) * res->cap);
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
			goto broken;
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
		ereport(ERROR, (errmsg("duck: không kết nối được endpoint SQL khi %s", what)));
	if (rc == 1)
		ereport(ERROR, (errmsg("duck: %s bị DuckDB từ chối: %s", what, err)));
}

static void txn_begin_if_needed(void)
{
	DuckResult res;

	if (txn_open)
		return;
	duck_exec_or_error("BEGIN", &res, "mở giao dịch DuckDB");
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

static bool db_in_scope(void)
{
	char *db;
	bool match;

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
	return duck_duckdb_only && db_in_scope() && !replicator_session();
}

static bool read_eligible(QueryDesc *qd)
{
	PlannedStmt *ps = qd->plannedstmt;
	ListCell *lc;
	int nrel = 0;

	if (!duck_route_reads || !db_in_scope() || replicator_session() || qd->operation != CMD_SELECT || qd->dest == NULL || qd->dest->mydest != DestRemote)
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
			nrel++;
		}
		else if (rte->rtekind == RTE_FUNCTION || rte->rtekind == RTE_TABLEFUNC)
			return false;
	}
	return nrel > 0;
}

static bool deliver_rows(QueryDesc *qd, DuckResult *res)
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
		return false;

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
	vals = palloc(sizeof(Datum) * natts * (res->nrows ? res->nrows : 1));
	nulls = palloc(sizeof(bool) * natts * (res->nrows ? res->nrows : 1));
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

	qd->dest->rStartup(qd->dest, CMD_SELECT, td);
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

	rc = endpoint_exec(statement_text(qd), &res, err, sizeof err);
	if (txn_open && rc != 0)
		ereport(ERROR, (errmsg("duck: đọc trong giao dịch DuckDB thất bại: %s", rc == 1 ? err : "mất kết nối endpoint SQL")));
	if (rc != 0)
	{
		elog(DEBUG1, "duck: đọc qua DuckDB không thành công (%d), chuyển về Postgres: %s", rc, err);
		return false;
	}
	if (!deliver_rows(qd, &res))
	{
		elog(DEBUG1, "duck: không chuyển được kết quả DuckDB sang kiểu Postgres, chuyển về Postgres");
		return false;
	}
	return true;
}

static void route_write(QueryDesc *qd)
{
	DuckResult res;
	uint64 n;
	const char *p;

	if (qd->plannedstmt->hasReturning)
		ereport(ERROR, (errmsg("duck: RETURNING chưa được hỗ trợ khi duck.duckdb_only = on")));
	if (qd->params != NULL && qd->params->numParams > 0)
		ereport(ERROR, (errmsg("duck: câu lệnh có tham số bind chưa được hỗ trợ khi duck.duckdb_only = on")));

	txn_begin_if_needed();
	txn_wrote = true;
	duck_exec_or_error(statement_text(qd), &res, "ghi vào DuckDB");

	p = strrchr(res.tag, ' ');
	n = p != NULL ? strtoull(p + 1, NULL, 10) : 0;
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

		if (duckdb_only_active() && (cmd == CMD_INSERT || cmd == CMD_UPDATE || cmd == CMD_DELETE || cmd == CMD_MERGE))
		{
			route_write(qd);
			return;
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
	const char *p = duck_tables != NULL ? duck_tables : "";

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
				List *names = lfirst(lc);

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
		default:
			return false;
	}
}

static void duck_ProcessUtility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree, ProcessUtilityContext context, ParamListInfo params, QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	bool ddl = duckdb_only_active() && ddl_statement(pstmt->utilityStmt);

	if (duckdb_only_active() && !ddl && !utility_allowed(pstmt->utilityStmt))
		ereport(ERROR, (errmsg("duck: câu lệnh này ghi dữ liệu nhưng duck.duckdb_only = on chỉ cho phép INSERT/UPDATE/DELETE và DDL")));
	if (ddl)
	{
		DuckResult res;
		char *sql = stmt_slice(queryString, pstmt->stmt_location, pstmt->stmt_len);

		txn_begin_if_needed();
		txn_wrote = true;
		duck_exec_or_error(sql, &res, "áp DDL vào DuckDB");
	}
	if (prev_ProcessUtility)
		prev_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	if (!duckdb_only_active() && ddl_statement(pstmt->utilityStmt) && ddl_targets_replicated(pstmt->utilityStmt))
	{
		char *sql = stmt_slice(queryString, pstmt->stmt_location, pstmt->stmt_len);

#if PG_VERSION_NUM >= 180000
		LogLogicalMessage("duck_ddl", sql, strlen(sql), true, false);
#else
		LogLogicalMessage("duck_ddl", sql, strlen(sql), true);
#endif
	}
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
				ereport(ERROR, (errmsg("duck: PREPARE TRANSACTION chưa được hỗ trợ khi có ghi DuckDB")));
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
				ereport(ERROR, (errmsg("duck: ROLLBACK TO SAVEPOINT sau khi ghi DuckDB không hoàn tác được, hủy giao dịch")));
			}
			rc = endpoint_exec("COMMIT", &res, err, sizeof err);
			txn_open = false;
			txn_wrote = false;
			if (rc != 0)
				ereport(ERROR, (errmsg("duck: commit DuckDB thất bại: %s", rc == 1 ? err : "mất kết nối endpoint SQL")));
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
