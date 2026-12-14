#include "postgres.h"
#include <sys/un.h>
#include "access/xact.h"
#include "access/xlog.h"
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
#include "access/table.h"
#include "catalog/partition.h"
#include "partitioning/partdesc.h"
#include "utils/partcache.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/catcache.h"
#include "utils/pg_locale.h"
#include "catalog/objectaccess.h"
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

#define DUCK_PG_ERROR '\x02'
#define DUCK_PG_DETAIL '\x1f'
#define DUCK_DESC_MARK '\x01'
#define DUCK_DESC_REC '\x1e'
#define DUCK_DESC_FLD '\x1f'

#ifdef WIN32
#define MSG_NOSIGNAL 0
#include <fcntl.h>
#include <io.h>
#include <windows.h>
static ssize_t io_write_raw(int fd, const char *buf, size_t n)
{
	return _write(fd, buf, (unsigned int) (n > 32768 ? 32768 : n));
}
static ssize_t io_read_raw(int fd, char *buf, size_t n)
{
	return _read(fd, buf, (unsigned int) (n > 32768 ? 32768 : n));
}
#define endpoint_close _close
#else
static ssize_t io_write_raw(int fd, const char *buf, size_t n)
{
	return send(fd, buf, n, MSG_NOSIGNAL);
}
static ssize_t io_read_raw(int fd, char *buf, size_t n)
{
	return recv(fd, buf, n, 0);
}
#define endpoint_close close
#endif

static List *plan_partition_parents(PlannedStmt *ps);
static char *with_partition_desc(List *parents, const char *sql);
static void append_partition_desc(StringInfo s, List *parents);
static bool native_parent(Oid relid);
static List *desc_note(List *parents, Oid parent, Oid leaf);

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
		ssize_t k = io_write_raw(fd, buf, n);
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
		ssize_t k = io_read_raw(fd, buf, n);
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

#ifdef WIN32
static int endpoint_connect(void)
{
	const DuckDbCfg *d = duck_multi_db() ? current_cfg() : NULL;
	const char *db_file = duck_multi_db() ? (d != NULL ? d->db_file : NULL) : duck_database_file;
	char sock_path[1024];
	char name[64];
	uint64 h = 0xcbf29ce484222325ULL;
	const char *p;
	HANDLE pipe;
	int fd;

	if (db_file == NULL || *db_file == '\0')
	{
		snprintf(endpoint_fail, sizeof endpoint_fail, "no database file is configured for this database");
		return -1;
	}
	if (strlen(db_file) + 5 >= sizeof sock_path)
	{
		snprintf(endpoint_fail, sizeof endpoint_fail, "the endpoint path is too long");
		return -1;
	}
	snprintf(sock_path, sizeof sock_path, "%s.sock", db_file);
	for (p = sock_path; *p; p++)
	{
		h ^= (unsigned char) *p;
		h *= 0x100000001b3ULL;
	}
	snprintf(name, sizeof name, "\\\\.\\pipe\\duck-%016llx", (unsigned long long) h);
	pipe = CreateFileA(name, GENERIC_READ | GENERIC_WRITE, 0, NULL, OPEN_EXISTING, 0, NULL);
	if (pipe == INVALID_HANDLE_VALUE && GetLastError() == ERROR_PIPE_BUSY)
	{
		WaitNamedPipeA(name, 5000);
		pipe = CreateFileA(name, GENERIC_READ | GENERIC_WRITE, 0, NULL, OPEN_EXISTING, 0, NULL);
	}
	if (pipe == INVALID_HANDLE_VALUE)
	{
		snprintf(endpoint_fail, sizeof endpoint_fail, "connect: cannot open the endpoint pipe (error %lu)", (unsigned long) GetLastError());
		return -1;
	}
	fd = _open_osfhandle((intptr_t) pipe, _O_BINARY);
	if (fd < 0)
	{
		CloseHandle(pipe);
		snprintf(endpoint_fail, sizeof endpoint_fail, "connect: cannot wrap the endpoint pipe");
		return -1;
	}
	return fd;
}
#else
static int endpoint_connect(void)
{
	struct sockaddr_un sa;
	struct timeval tv = {300, 0};
	const DuckDbCfg *d = duck_multi_db() ? current_cfg() : NULL;
	const char *db_file = duck_multi_db() ? (d != NULL ? d->db_file : NULL) : duck_database_file;
	int fd;

	if (db_file == NULL || *db_file == '\0')
	{
		snprintf(endpoint_fail, sizeof endpoint_fail, "no database file is configured for this database");
		return -1;
	}
	if (strlen(db_file) + 5 >= sizeof sa.sun_path)
	{
		snprintf(endpoint_fail, sizeof endpoint_fail, "the endpoint socket path is too long");
		return -1;
	}
	memset(&sa, 0, sizeof sa);
	sa.sun_family = AF_UNIX;
#ifdef __APPLE__
	sa.sun_len = sizeof sa;
#endif
	snprintf(sa.sun_path, sizeof sa.sun_path, "%s.sock", db_file);
	fd = socket(AF_UNIX, SOCK_STREAM, 0);
	if (fd < 0)
		return -1;
#ifdef SO_NOSIGPIPE
	{
		int one = 1;

		setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
	}
#endif
	setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
	setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
	if (connect(fd, (struct sockaddr *) &sa, sizeof sa) != 0)
	{
		note_io_failure("connect");
		endpoint_close(fd);
		return -1;
	}
	return fd;
}
#endif

static void session_close(void)
{
	if (sess_fd >= 0)
		endpoint_close(sess_fd);
	sess_fd = -1;
}

static int session_open(void)
{
	char kind = 0;
	char *pl = NULL;
	uint32 len;
	int fd;
	bool got;

	if (sess_fd >= 0)
		return 0;
	fd = endpoint_connect();
	if (fd < 0)
		return -1;
	got = recv_frame(fd, &kind, &pl, &len);
	if (!got || kind != 'O')
	{
		if (got && kind == 'E')
			snprintf(endpoint_fail, sizeof endpoint_fail, "handshake rejected: %s", pl);
		else
			note_io_failure("handshake");
		endpoint_close(fd);
		return -1;
	}
	sess_fd = fd;
	return 0;
}

static int endpoint_request(char request, const char *payload, uint32 plen, DuckResult *res, char *err, size_t errlen)
{
	char kind;
	char *pl;
	uint32 len;
	int rc = -1;

	memset(res, 0, sizeof *res);
	if (session_open() < 0)
		return -1;
	if (!send_frame(sess_fd, request, payload, plen))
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

static int endpoint_exec(const char *sql, DuckResult *res, char *err, size_t errlen)
{
	return endpoint_request('Q', sql, (uint32) strlen(sql), res, err, errlen);
}

static void report_pg_error(const char *err)
{
	char *msg;
	char *detail;

	if (err[0] != DUCK_PG_ERROR || strlen(err) < 6)
		return;
	msg = pstrdup(err + 6);
	detail = strchr(msg, DUCK_PG_DETAIL);
	if (detail != NULL)
		*detail++ = '\0';
	ereport(ERROR, (errcode(MAKE_SQLSTATE(err[1], err[2], err[3], err[4], err[5])), errmsg_internal("%s", msg), detail != NULL ? errdetail_internal("%s", detail) : 0));
}

static void duck_exec_or_error(const char *sql, DuckResult *res, const char *what)
{
	char err[1024] = "";
	int rc = endpoint_exec(sql, res, err, sizeof err);

	if (rc == -1)
		ereport(ERROR, (errmsg("duck: cannot connect to the SQL endpoint while %s (%s)", what, endpoint_fail)));
	if (rc == 1)
	{
		report_pg_error(err);
		ereport(ERROR, (errmsg("duck: %s was rejected by DuckDB: %s", what, err)));
	}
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

static bool wtdo_active(void)
{
	const DuckDbCfg *d;

	if (replicator_session())
		return false;
	if (duck_multi_db())
	{
		d = current_cfg();
		return d != NULL && d->only;
	}
	return duck_wtdo_on() && db_in_scope();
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
			else if (RecoveryInProgress() && !wtdo_active())
				return false; /* on a standby only tables written through DuckDB are kept current there */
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
	char err[1024] = "";
	int rc;

	List *parents = plan_partition_parents(qd->plannedstmt);
	char *sql = with_partition_desc(parents, bound_text(qd));

	rc = endpoint_exec(sql, &res, err, sizeof err);
	if (rc == 1)
		report_pg_error(err);
	if (rc == 1 && parents != NIL)
		ereport(ERROR, (errmsg("duck: reading the partitioned table was rejected: %s", strncmp(err, "partition: ", 11) == 0 ? err + 11 : err)));
	if (rc == -1 && parents != NIL)
		ereport(ERROR, (errmsg("duck: cannot read the partitioned table: lost connection to the SQL endpoint")));
	if (rc == 1 && strncmp(err, "partition: ", 11) == 0)
		ereport(ERROR, (errmsg("duck: reading the partition table was rejected: %s", err + 11)));
	if (txn_open && rc != 0)
		ereport(ERROR, (errmsg("duck: read inside a DuckDB transaction failed: %s", rc == 1 ? err : "lost connection to the SQL endpoint")));
	if (rc != 0)
	{
		elog(DEBUG1, "duck: read through DuckDB failed (%d), falling back to Postgres: %s", rc, err);
		return false;
	}
	if (!deliver_rows(qd, &res, parents != NIL))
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

typedef struct DescParent
{
	Oid parent;
	List *scan;
} DescParent;

static bool native_parent(Oid relid)
{
	return OidIsValid(relid) && get_rel_relkind(relid) == RELKIND_PARTITIONED_TABLE && relation_partitioned(relid);
}

static Oid native_leaf_parent(Oid relid)
{
	Oid parent;

	if (!OidIsValid(relid) || !get_rel_relispartition(relid))
		return InvalidOid;
	parent = get_partition_parent(relid, true);
	return native_parent(parent) ? parent : InvalidOid;
}

static List *desc_note(List *parents, Oid parent, Oid leaf)
{
	ListCell *lc;
	DescParent *dp = NULL;

	foreach (lc, parents)
	{
		DescParent *x = (DescParent *) lfirst(lc);

		if (x->parent == parent)
			dp = x;
	}
	if (dp == NULL)
	{
		dp = palloc0(sizeof(DescParent));
		dp->parent = parent;
		parents = lappend(parents, dp);
	}
	if (OidIsValid(leaf))
		dp->scan = list_append_unique_oid(dp->scan, leaf);
	return parents;
}

static void desc_text(StringInfo s, const char *text)
{
	const char *c;

	for (c = text; *c != '\0'; c++)
		if (*c == DUCK_DESC_MARK || *c == DUCK_DESC_REC || *c == DUCK_DESC_FLD)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: partition bound values and names cannot contain control characters")));
	appendStringInfoString(s, text);
}

static void desc_const(StringInfo s, Node *node)
{
	Const *c = castNode(Const, node);
	Oid typout;
	bool varlena;

	appendStringInfoChar(s, DUCK_DESC_FLD);
	if (c->constisnull)
	{
		appendStringInfoChar(s, 'N');
		return;
	}
	getTypeOutputInfo(c->consttype, &typout, &varlena);
	appendStringInfoChar(s, 'v');
	desc_text(s, OidOutputFunctionCall(typout, c->constvalue));
}

static void desc_range_datum(StringInfo s, Node *node)
{
	PartitionRangeDatum *d = castNode(PartitionRangeDatum, node);

	if (d->kind == PARTITION_RANGE_DATUM_MINVALUE)
		appendStringInfo(s, "%cm", DUCK_DESC_FLD);
	else if (d->kind == PARTITION_RANGE_DATUM_MAXVALUE)
		appendStringInfo(s, "%cM", DUCK_DESC_FLD);
	else
		desc_const(s, d->value);
}

static PartitionBoundSpec *leaf_bound(Oid leaf)
{
	HeapTuple tup = SearchSysCache1(RELOID, ObjectIdGetDatum(leaf));
	PartitionBoundSpec *spec = NULL;
	Datum d;
	bool isnull;

	if (!HeapTupleIsValid(tup))
		elog(ERROR, "duck: cache lookup failed for relation %u", leaf);
	d = SysCacheGetAttr(RELOID, tup, Anum_pg_class_relpartbound, &isnull);
	if (!isnull)
		spec = castNode(PartitionBoundSpec, stringToNode(TextDatumGetCString(d)));
	ReleaseSysCache(tup);
	if (spec == NULL)
		elog(ERROR, "duck: partition %u has no bound", leaf);
	return spec;
}

static bool file_key_name(const char *name)
{
	const char *c;

	if (*name == '\0' || strlen(name) > 64)
		return false;
	for (c = name; *c != '\0'; c++)
		if (!(isalnum((unsigned char) *c) || *c == '_' || *c == '-'))
			return false;
	return true;
}

static bool collation_is_c(Oid coll)
{
#if PG_VERSION_NUM >= 180000
	return pg_newlocale_from_collation(coll)->collate_is_c;
#else
	return lc_collate_is_c(coll);
#endif
}

static void check_partition_key(PartitionKey key, const char *relname)
{
	Oid coll = key->partcollation[0];

	if (key->parttypid[0] == BPCHAROID)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: partitioned table \"%s\" cannot use a key of type character(n), whose trailing spaces DuckDB keeps; use varchar or text", relname)));
	if (key->parttypid[0] == NUMERICOID && key->parttypmod[0] < 0)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: partitioned table \"%s\" needs a key of type numeric with a precision and scale, such as numeric(12, 4); an unconstrained numeric becomes DECIMAL(18,3) in DuckDB, which rounds the bounds", relname)));
	if (!OidIsValid(coll))
		return;
	if (!get_collation_isdeterministic(coll))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: partitioned table \"%s\" cannot use the nondeterministic collation \"%s\" on its key; duck compares key values byte by byte", relname, get_collation_name(coll))));
	if (key->strategy == PARTITION_STRATEGY_RANGE && !collation_is_c(coll))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: RANGE partitioning of \"%s\" by a text key needs COLLATE \"C\" or \"POSIX\" on the key column; duck compares bounds byte by byte, and collation \"%s\" orders text differently", relname, get_collation_name(coll))));
}

static void check_partitioned_table(Oid relid)
{
	Relation rel = table_open(relid, AccessShareLock);

	check_partition_key(RelationGetPartitionKey(rel), RelationGetRelationName(rel));
	table_close(rel, AccessShareLock);
}

static void desc_parent(StringInfo s, DescParent *dp)
{
	Relation rel = table_open(dp->parent, AccessShareLock);
	PartitionKey key = RelationGetPartitionKey(rel);
	PartitionDesc pd = RelationGetPartitionDesc(rel, true);
	const char *relname = RelationGetRelationName(rel);
	int i;

	if (key->partnatts != 1 || key->partattrs[0] == 0)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: partitioned table \"%s\" must be partitioned by one plain column", relname)));
	check_partition_key(key, relname);
	appendStringInfo(s, "T%c%u%c", DUCK_DESC_FLD, dp->parent, DUCK_DESC_FLD);
	desc_text(s, relname);
	appendStringInfo(s, "%c%c%c", DUCK_DESC_FLD, (char) key->strategy, DUCK_DESC_FLD);
	desc_text(s, get_attname(dp->parent, key->partattrs[0], false));
	appendStringInfoChar(s, DUCK_DESC_FLD);
	desc_text(s, format_type_be(key->parttypid[0]));
	appendStringInfoChar(s, DUCK_DESC_REC);
	for (i = 0; i < pd->nparts; i++)
	{
		Oid leaf = pd->oids[i];
		char *name = get_rel_name(leaf);
		PartitionBoundSpec *spec;
		ListCell *lc;

		if (!pd->is_leaf[i])
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: multi-level partitioning is not supported (partition \"%s\" of \"%s\" is partitioned)", name, relname)));
		if (!file_key_name(name))
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: partition name \"%s\" cannot be used as a file name; use letters, digits, '_' or '-' and at most 64 characters", name)));
		spec = leaf_bound(leaf);
		appendStringInfo(s, "P%c%u%c%s%c%c", DUCK_DESC_FLD, leaf, DUCK_DESC_FLD, name, DUCK_DESC_FLD, list_member_oid(dp->scan, leaf) ? '1' : '0');
		if (spec->is_default)
			appendStringInfo(s, "%cD", DUCK_DESC_FLD);
		else if (spec->strategy == PARTITION_STRATEGY_LIST)
		{
			appendStringInfo(s, "%cL", DUCK_DESC_FLD);
			foreach (lc, spec->listdatums)
				desc_const(s, lfirst(lc));
		}
		else if (spec->strategy == PARTITION_STRATEGY_RANGE)
		{
			appendStringInfo(s, "%cR", DUCK_DESC_FLD);
			desc_range_datum(s, linitial(spec->lowerdatums));
			desc_range_datum(s, linitial(spec->upperdatums));
		}
		else
			appendStringInfo(s, "%cH%c%d%c%d", DUCK_DESC_FLD, DUCK_DESC_FLD, spec->modulus, DUCK_DESC_FLD, spec->remainder);
		appendStringInfoChar(s, DUCK_DESC_REC);
	}
	table_close(rel, AccessShareLock);
}

static List *plan_partition_parents(PlannedStmt *ps)
{
	ListCell *lc;
	List *parents = NIL;

	foreach (lc, ps->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		Oid parent;

		if (rte->rtekind != RTE_RELATION)
			continue;
		if (native_parent(rte->relid))
			parents = desc_note(parents, rte->relid, InvalidOid);
		else if (OidIsValid(parent = native_leaf_parent(rte->relid)))
			parents = desc_note(parents, parent, rte->relid);
	}
	return parents;
}

static void append_partition_desc(StringInfo s, List *parents)
{
	ListCell *lc;
	int nest = NewGUCNestLevel();

	(void) set_config_option("datestyle", "ISO, YMD", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
	(void) set_config_option("intervalstyle", "postgres", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
	(void) set_config_option("bytea_output", "hex", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
	(void) set_config_option("extra_float_digits", "3", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
	appendStringInfoChar(s, DUCK_DESC_MARK);
	foreach (lc, parents)
		desc_parent(s, (DescParent *) lfirst(lc));
	appendStringInfoChar(s, DUCK_DESC_MARK);
	AtEOXact_GUC(true, nest);
}

static char *with_partition_desc(List *parents, const char *sql)
{
	StringInfoData s;

	if (parents == NIL)
		return (char *) sql;
	initStringInfo(&s);
	append_partition_desc(&s, parents);
	appendStringInfoString(&s, sql);
	return s.data;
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
	exec_write(with_partition_desc(plan_partition_parents(qd->plannedstmt), bound_text(qd)), &res, partition ? "write to a partition table" : "write to DuckDB", partition);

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
			bool db_only = wtdo_active();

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
#define COPY_STREAM_CHUNK_BYTES (1024 * 1024)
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

static int copy_next_message(StringInfo msg)
{
	int mtype;

	pq_startmsgread();
	mtype = pq_getbyte();
	if (mtype == EOF)
		ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("duck: lost connection during COPY into DuckDB")));
	if (pq_getmessage(msg, PQ_LARGE_MESSAGE_LIMIT))
		ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("duck: lost connection during COPY into DuckDB")));
	if (mtype == 'f')
		ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("duck: COPY was cancelled by the client: %s", msg->data)));
	if (mtype != 'd' && mtype != 'c')
		ereport(ERROR, (errcode(ERRCODE_PROTOCOL_VIOLATION), errmsg("duck: invalid message in COPY: '%c'", mtype)));
	return mtype;
}

typedef struct CopyBinIn
{
	StringInfoData buf;
	StringInfoData msg;
	size_t pos;
	bool done;
} CopyBinIn;

static void copy_need(CopyBinIn *in, size_t n)
{
	while ((size_t) in->buf.len - in->pos < n)
	{
		if (in->done || copy_next_message(&in->msg) != 'd')
		{
			in->done = true;
			ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY data is truncated")));
		}
		if (in->pos > 0)
		{
			memmove(in->buf.data, in->buf.data + in->pos, in->buf.len - in->pos);
			in->buf.len -= (int) in->pos;
			in->buf.data[in->buf.len] = '\0';
			in->pos = 0;
		}
		appendBinaryStringInfo(&in->buf, in->msg.data, in->msg.len);
	}
}

static const char *copy_take(CopyBinIn *in, size_t n)
{
	const char *p;

	copy_need(in, n);
	p = in->buf.data + in->pos;
	in->pos += n;
	return p;
}

static void copy_drain(CopyBinIn *in)
{
	while (!in->done && copy_next_message(&in->msg) == 'd')
		;
	in->done = true;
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

static void copy_put_u16(StringInfo s, uint16 v)
{
	uint16 be = pg_hton16(v);

	appendBinaryStringInfo(s, (const char *) &be, 2);
}

static void copy_put_u32(StringInfo s, uint32 v)
{
	uint32 be = pg_hton32(v);

	appendBinaryStringInfo(s, (const char *) &be, 4);
}

static void copy_stream_send(StringInfo chunk)
{
	if (chunk->len > 0 && !send_frame(sess_fd, 'D', chunk->data, (uint32) chunk->len))
	{
		note_io_failure("send");
		ereport(ERROR, (errmsg("duck: cannot send COPY data to the SQL endpoint (%s)", endpoint_fail)));
	}
	resetStringInfo(chunk);
}

static void copy_check(int rc, const char *err, const char *what)
{
	if (rc == -1)
		ereport(ERROR, (errmsg("duck: cannot connect to the SQL endpoint while running %s (%s)", what, endpoint_fail)));
	if (rc == 1)
	{
		report_pg_error(err);
		ereport(ERROR, (errmsg("duck: %s was rejected by DuckDB: %s", what, err)));
	}
}

static void copy_stream(CopyStmt *stmt, Oid relid, const CopyCsvOpts *csv, bool partition, QueryCompletion *qc)
{
	StringInfoData req;
	StringInfoData chunk;
	StringInfoData msg;
	char *relname = get_rel_name(relid);
	const char *what = partition ? "COPY into a partition table" : (csv != NULL ? "COPY CSV into DuckDB" : "COPY into DuckDB");
	ListCell *lc;
	DuckResult res;
	char err[1024] = "";
	volatile int rc = -1;
	const char *p;

	initStringInfo(&req);
	if (partition && native_parent(relid))
		append_partition_desc(&req, desc_note(NIL, relid, InvalidOid));
	copy_put_u16(&req, (uint16) strlen(relname));
	appendStringInfoString(&req, relname);
	copy_put_u16(&req, (uint16) list_length(stmt->attlist));
	foreach (lc, stmt->attlist)
	{
		char *cname = strVal(lfirst(lc));
		AttrNumber attnum = get_attnum(relid, cname);

		if (attnum == InvalidAttrNumber)
			ereport(ERROR, (errcode(ERRCODE_UNDEFINED_COLUMN), errmsg("column \"%s\" does not exist", cname)));
		copy_put_u16(&req, (uint16) strlen(cname));
		appendStringInfoString(&req, cname);
		copy_put_u32(&req, (uint32) get_atttype(relid, attnum));
	}
	appendStringInfoChar(&req, partition ? 'p' : 't');
	appendStringInfoChar(&req, csv != NULL ? 'c' : 'b');
	if (csv != NULL)
	{
		appendStringInfoChar(&req, csv->delimiter);
		appendStringInfoChar(&req, csv->quote);
		appendStringInfoChar(&req, csv->escape);
		appendStringInfoChar(&req, csv->header ? 1 : 0);
		copy_put_u16(&req, (uint16) strlen(csv->null_str));
		appendStringInfoString(&req, csv->null_str);
	}
	if (!partition || txn_open || IsTransactionBlock())
	{
		txn_begin_if_needed();
		txn_wrote = true;
	}
	copy_check(endpoint_request('P', req.data, (uint32) req.len, &res, err, sizeof err), err, what);

	copy_send_in_response(list_length(stmt->attlist), csv != NULL ? 0 : 1);
	initStringInfo(&chunk);
	initStringInfo(&msg);
	PG_TRY();
	{
		while (copy_next_message(&msg) == 'd')
		{
			appendBinaryStringInfo(&chunk, msg.data, msg.len);
			if (chunk.len >= COPY_STREAM_CHUNK_BYTES)
				copy_stream_send(&chunk);
		}
		copy_stream_send(&chunk);
		rc = endpoint_request('F', NULL, 0, &res, err, sizeof err);
	}
	PG_CATCH();
	{
		session_close();
		PG_RE_THROW();
	}
	PG_END_TRY();
	copy_check(rc, err, what);
	p = strrchr(res.tag, ' ');
	if (qc != NULL)
		SetQueryCompletion(qc, CMDTAG_COPY, p != NULL ? strtoull(p + 1, NULL, 10) : 0);
}

static void copy_values_start(StringInfo sql, const char *relname, List *attlist)
{
	ListCell *lc;

	resetStringInfo(sql);
	appendStringInfoString(sql, "INSERT INTO ");
	copy_append_ident(sql, relname);
	appendStringInfoString(sql, " (");
	foreach (lc, attlist)
	{
		if (lc != list_head(attlist))
			appendStringInfoString(sql, ", ");
		copy_append_ident(sql, strVal(lfirst(lc)));
	}
	appendStringInfoString(sql, ") VALUES ");
}

static void copy_from_duckdb(CopyStmt *stmt, QueryCompletion *qc)
{
	StringInfoData sql;
	CopyBinIn in;
	Oid relid;
	char *relname;
	ListCell *lc;
	Oid *types;
	int ncols = list_length(stmt->attlist);
	int col = 0;
	int32 extlen;
	int64 total = 0;
	int batch = 0;
	DuckResult res;
	CopyCsvOpts csv;
	bool is_csv;
	const char *hdr;

	if (ncols == 0)
		ereport(ERROR, (errmsg("duck: COPY into DuckDB must list the column names")));
	is_csv = !copy_stmt_binary(stmt) && copy_csv_options(stmt, &csv);
	if (is_csv && (GetDatabaseEncoding() != PG_UTF8 || pg_get_client_encoding() != PG_UTF8))
		ereport(ERROR, (errmsg("duck: COPY CSV into DuckDB requires client_encoding and the database encoding to be UTF8")));
	relid = RangeVarGetRelid(stmt->relation, AccessShareLock, false);
	if (!relation_routable(relid))
		ereport(ERROR, (errmsg("duck: COPY into a table that is not in DuckDB")));
	if (is_csv || relation_partitioned(relid))
	{
		copy_stream(stmt, relid, is_csv ? &csv : NULL, relation_partitioned(relid), qc);
		return;
	}
	relname = get_rel_name(relid);
	types = palloc(sizeof(Oid) * ncols);
	foreach (lc, stmt->attlist)
	{
		char *cname = strVal(lfirst(lc));
		AttrNumber attnum = get_attnum(relid, cname);

		if (attnum == InvalidAttrNumber)
			ereport(ERROR, (errcode(ERRCODE_UNDEFINED_COLUMN), errmsg("column \"%s\" does not exist", cname)));
		types[col++] = get_atttype(relid, attnum);
	}
	initStringInfo(&sql);
	copy_values_start(&sql, relname, stmt->attlist);

	copy_send_in_response(ncols, 1);
	memset(&in, 0, sizeof in);
	initStringInfo(&in.buf);
	initStringInfo(&in.msg);

	hdr = copy_take(&in, 11 + 4 + 4);
	if (memcmp(hdr, "PGCOPY\n\377\r\n\0", 11) != 0)
		ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY is missing the PGCOPY header")));
	memcpy(&extlen, hdr + 15, 4);
	extlen = (int32) pg_ntoh32((uint32) extlen);
	if (extlen < 0)
		ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY has a negative header extension length")));
	copy_take(&in, (size_t) extlen);

	for (;;)
	{
		uint16 nf;
		int i;

		memcpy(&nf, copy_take(&in, 2), 2);
		if ((int16) pg_ntoh16(nf) == -1)
			break;
		if ((int) pg_ntoh16(nf) != ncols)
			ereport(ERROR, (errcode(ERRCODE_BAD_COPY_FILE_FORMAT), errmsg("duck: binary COPY has %d fields, expected %d", (int) pg_ntoh16(nf), ncols)));

		if (batch > 0)
			appendStringInfoString(&sql, ", ");
		appendStringInfoChar(&sql, '(');
		for (i = 0; i < ncols; i++)
		{
			int32 flen;

			memcpy(&flen, copy_take(&in, 4), 4);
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
			copy_append_value(&sql, types[i], copy_take(&in, (size_t) flen), flen);
		}
		appendStringInfoChar(&sql, ')');
		batch++;
		total++;
		if (batch == COPY_BATCH_ROWS)
		{
			exec_write(sql.data, &res, "COPY into DuckDB", false);
			copy_values_start(&sql, relname, stmt->attlist);
			batch = 0;
		}
	}
	copy_drain(&in);
	if (batch > 0)
		exec_write(sql.data, &res, "COPY into DuckDB", false);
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

typedef struct FileDrop
{
	char *item;
	SubTransactionId subid;
} FileDrop;

static List *pending_file_drops = NIL;

static void schedule_file_drop(Oid parent, Oid leaf)
{
	MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);
	FileDrop *fd = palloc(sizeof(FileDrop));

	fd->item = psprintf("%s%c%s", get_rel_name(parent), DUCK_DESC_FLD, get_rel_name(leaf));
	fd->subid = GetCurrentSubTransactionId();
	pending_file_drops = lappend(pending_file_drops, fd);
	MemoryContextSwitchTo(old);
}

static void subxact_file_drops(bool commit, SubTransactionId sub, SubTransactionId parent)
{
	ListCell *lc;

	foreach (lc, pending_file_drops)
	{
		FileDrop *fd = (FileDrop *) lfirst(lc);

		if (fd->subid != sub)
			continue;
		if (commit)
		{
			fd->subid = parent;
			continue;
		}
		pending_file_drops = foreach_delete_current(pending_file_drops, lc);
		pfree(fd->item);
		pfree(fd);
	}
}

static object_access_hook_type prev_object_access = NULL;

static void duck_object_access(ObjectAccessType access, Oid classId, Oid objectId, int subId, void *arg)
{
	Oid parent;

	if (prev_object_access)
		prev_object_access(access, classId, objectId, subId, arg);
	if (access != OAT_DROP || classId != RelationRelationId || subId != 0)
		return;
	parent = native_leaf_parent(objectId);
	if (OidIsValid(parent))
		schedule_file_drop(parent, objectId);
}

static void check_partition_name(Oid leaf)
{
	char *name = get_rel_name(leaf);
	CatCList *list = SearchSysCacheList1(RELNAMENSP, CStringGetDatum(name));
	int i;

	for (i = 0; i < list->n_members; i++)
	{
		Form_pg_class rc = (Form_pg_class) GETSTRUCT(&list->members[i]->tuple);
		char *nsp;

		if (rc->oid == leaf || !OidIsValid(native_leaf_parent(rc->oid)))
			continue;
		nsp = get_namespace_name(rc->relnamespace);
		ReleaseSysCacheList(list);
		ereport(ERROR, (errcode(ERRCODE_DUPLICATE_TABLE), errmsg("duck: a partition named \"%s\" already exists in schema \"%s\"; each partition file is named after its partition, so partition names must be unique across schemas", name, nsp)));
	}
	ReleaseSysCacheList(list);
}

static void clear_leftover_file(Oid parent, Oid leaf)
{
	char *item = psprintf("%s%c%s", get_rel_name(parent), DUCK_DESC_FLD, get_rel_name(leaf));
	ListCell *lc;
	DuckResult res;
	char err[1024] = "";

	foreach (lc, pending_file_drops)
		if (strcmp(((FileDrop *) lfirst(lc))->item, item) == 0)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: partition \"%s\" was dropped earlier in this transaction; commit the DROP before creating a partition with the same name", get_rel_name(leaf))));
	if (endpoint_request('K', item, (uint32) strlen(item), &res, err, sizeof err) != 0)
		ereport(ERROR, (errmsg("duck: cannot remove the leftover DuckDB file of partition \"%s\": %s", get_rel_name(leaf), err[0] != '\0' ? err : endpoint_fail)));
	pfree(item);
}

static void flush_file_drops(bool commit)
{
	ListCell *lc;
	List *drops = pending_file_drops;

	pending_file_drops = NIL;
	foreach (lc, drops)
	{
		FileDrop *fd = (FileDrop *) lfirst(lc);
		char *item = fd->item;
		DuckResult res;
		char err[1024] = "";

		if (commit && endpoint_request('K', item, (uint32) strlen(item), &res, err, sizeof err) != 0)
			ereport(WARNING, (errmsg("duck: cannot remove the DuckDB file of dropped partition \"%s\": %s", strchr(item, DUCK_DESC_FLD) + 1, err[0] != '\0' ? err : endpoint_fail)));
		pfree(item);
		pfree(fd);
	}
	list_free(drops);
}

static void check_partition_spec(CreateStmt *cs, const char *key)
{
	PartitionElem *pe;

	if (list_length(cs->partspec->partParams) != 1)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: table \"%s\" must be partitioned by exactly one column", cs->relation->relname)));
	pe = linitial_node(PartitionElem, cs->partspec->partParams);
	if (pe->name == NULL)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: table \"%s\" cannot be partitioned by an expression", cs->relation->relname)));
	if (key == NULL || pg_strcasecmp(pe->name, key) != 0)
		ereport(ERROR, (errcode(ERRCODE_INVALID_OBJECT_DEFINITION), errmsg("duck: table \"%s\" must be partitioned by column \"%s\", the key of its duck partition", cs->relation->relname, key != NULL ? key : "")));
}

#define DUCK_DECLARED_TABLE "_duck_pg_partitioned"

static List *declared_marks = NIL;

static void note_declared(const char *name, bool declared)
{
	if (declared)
		declared_marks = lappend(declared_marks, psprintf("INSERT OR REPLACE INTO " DUCK_DECLARED_TABLE " VALUES (%s)", quote_literal_cstr(name)));
	else
		declared_marks = lappend(declared_marks, psprintf("DELETE FROM " DUCK_DECLARED_TABLE " WHERE name = %s", quote_literal_cstr(name)));
}

static void apply_declared_marks(void)
{
	List *marks = declared_marks;
	ListCell *lc;
	DuckResult res;

	declared_marks = NIL;
	if (marks == NIL)
		return;
	duck_exec_or_error("CREATE TABLE IF NOT EXISTS " DUCK_DECLARED_TABLE "(name VARCHAR PRIMARY KEY)", &res, "record the partitioned tables in DuckDB");
	foreach (lc, marks)
		duck_exec_or_error((char *) lfirst(lc), &res, "record the partitioned tables in DuckDB");
}

static char *native_partition_ddl(PlannedStmt *pstmt, const char *src, bool *skip_duck)
{
	Node *stmt = pstmt->utilityStmt;
	const DuckDbCfg *d = current_cfg();
	const char *db = d != NULL ? d->name : "";
	ListCell *lc;

	*skip_duck = false;
	if (IsA(stmt, CreateStmt))
	{
		CreateStmt *cs = (CreateStmt *) stmt;

		if (cs->partbound != NULL)
		{
			Oid parent = RangeVarGetRelid(linitial_node(RangeVar, cs->inhRelations), NoLock, true);

			if (!OidIsValid(parent) || !relation_partitioned(parent))
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: CREATE TABLE \"%s\" PARTITION OF needs a parent table bound to a duck partition", cs->relation->relname)));
			if (cs->partspec != NULL)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: multi-level partitioning is not supported (partition \"%s\" cannot be partitioned)", cs->relation->relname)));
			if (!file_key_name(cs->relation->relname))
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: partition name \"%s\" cannot be used as a file name; use letters, digits, '_' or '-' and at most 64 characters", cs->relation->relname)));
			*skip_duck = true;
			return NULL;
		}
		if (cs->partspec != NULL)
		{
			int off = cs->partspec->location - pstmt->stmt_location;

			if (!duck_partition_table(db, cs->relation->relname))
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: PARTITION BY on table \"%s\" needs a table line with write=partition:... in duck.databases_file", cs->relation->relname)));
			check_partition_spec(cs, duck_partition_key(db, cs->relation->relname));
			if (pstmt->stmt_location < 0 || off <= 0 || (size_t) off > strlen(src))
				ereport(ERROR, (errmsg("duck: cannot locate the PARTITION BY clause of table \"%s\"", cs->relation->relname)));
			note_declared(cs->relation->relname, true);
			return pnstrdup(src, off);
		}
		return NULL;
	}
	if (IsA(stmt, DropStmt) && ((DropStmt *) stmt)->removeType == OBJECT_TABLE)
	{
		int leaves = 0;
		int others = 0;

		foreach (lc, ((DropStmt *) stmt)->objects)
		{
			Oid relid = RangeVarGetRelid(makeRangeVarFromNameList((List *) lfirst(lc)), NoLock, true);
			Oid parent = native_leaf_parent(relid);

			if (OidIsValid(parent))
			{
				leaves++;
				continue;
			}
			others++;
			if (native_parent(relid))
				note_declared(get_rel_name(relid), false);
		}
		if (leaves > 0 && others > 0)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: drop partitions in a DROP TABLE statement of their own")));
		*skip_duck = leaves > 0;
		return NULL;
	}
	if (IsA(stmt, AlterTableStmt) || IsA(stmt, RenameStmt))
	{
		RangeVar *rv = IsA(stmt, AlterTableStmt) ? ((AlterTableStmt *) stmt)->relation : ((RenameStmt *) stmt)->relation;
		Oid relid = rv != NULL ? RangeVarGetRelid(rv, NoLock, true) : InvalidOid;

		if (OidIsValid(native_leaf_parent(relid)))
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: ALTER TABLE and RENAME are not supported on partition \"%s\"; its rows live in a DuckDB file named after it", rv->relname)));
		if (IsA(stmt, AlterTableStmt) && native_parent(relid))
			foreach (lc, ((AlterTableStmt *) stmt)->cmds)
			{
				AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

				if (cmd->subtype == AT_AttachPartition || cmd->subtype == AT_DetachPartition || cmd->subtype == AT_DetachPartitionFinalize)
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: ATTACH PARTITION and DETACH PARTITION are not supported on \"%s\"; use CREATE TABLE ... PARTITION OF and DROP TABLE", rv->relname)));
			}
	}
	return NULL;
}

static void check_default_partition(Oid parent)
{
	StringInfoData s;
	DuckResult res;
	char err[1024] = "";
	int rc;

	CommandCounterIncrement();
	if (!OidIsValid(get_default_partition_oid(parent)))
		return;
	initStringInfo(&s);
	append_partition_desc(&s, desc_note(NIL, parent, InvalidOid));
	rc = endpoint_request('V', s.data, (uint32) s.len, &res, err, sizeof err);
	if (rc == -1)
		ereport(ERROR, (errmsg("duck: cannot connect to the SQL endpoint while checking the default partition (%s)", endpoint_fail)));
	if (rc == 1)
	{
		report_pg_error(err);
		ereport(ERROR, (errmsg("duck: checking the default partition failed: %s", err)));
	}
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
	bool db_only = wtdo_active();
	bool schema_ddl = ddl_statement(stmt) && !replica_identity_stmt(stmt);
	bool table_ddl = false;
	bool ddl;
	char *repl_sql = NULL;
	List *repl_seqs = NIL;
	bool skip_duck = false;
	char *duck_src = NULL;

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
		ereport(ERROR, (errmsg("duck: this statement writes data but duck.wtdo = on only allows INSERT/UPDATE/DELETE and DDL")));

	declared_marks = NIL;
	if (ddl && db_only)
	{
		char *src = stmt_slice(queryString, pstmt->stmt_location, pstmt->stmt_len);

		duck_src = native_partition_ddl(pstmt, src, &skip_duck);
		if (duck_src == NULL)
			duck_src = src;
	}
	else if (schema_ddl && IsA(stmt, CreateStmt) && ((CreateStmt *) stmt)->partspec != NULL && ddl_targets_replicated(stmt))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duck: PARTITION BY on a replicated table needs duck.wtdo = on")));
	if (ddl && !skip_duck)
	{
		DuckResult res;
		List *seqs;
		char *sql = duck_ddl_text(duck_src != NULL ? duck_src : stmt_slice(queryString, pstmt->stmt_location, pstmt->stmt_len), pstmt->utilityStmt, pstmt->stmt_location, &seqs);
		ListCell *sc;

		txn_begin_if_needed();
		txn_wrote = true;
		foreach (sc, seqs)
			duck_exec_or_error((char *) lfirst(sc), &res, "create a sequence in DuckDB");
		duck_exec_or_error(sql, &res, "apply DDL to DuckDB");
		apply_declared_marks();
	}
	if (!db_only && !table_ddl && schema_ddl && ddl_targets_replicated(stmt))
		repl_sql = duck_ddl_text(stmt_slice(queryString, pstmt->stmt_location, pstmt->stmt_len), pstmt->utilityStmt, pstmt->stmt_location, &repl_seqs);
	run_utility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	if (ddl && db_only && IsA(stmt, CreateStmt) && ((CreateStmt *) stmt)->partspec != NULL && ((CreateStmt *) stmt)->partbound == NULL)
	{
		CommandCounterIncrement();
		check_partitioned_table(RangeVarGetRelid(((CreateStmt *) stmt)->relation, NoLock, false));
	}
	if (skip_duck && IsA(stmt, CreateStmt))
	{
		CreateStmt *cs = (CreateStmt *) stmt;
		Oid parent = RangeVarGetRelid(linitial_node(RangeVar, cs->inhRelations), NoLock, false);
		Oid leaf;

		CommandCounterIncrement();
		leaf = RangeVarGetRelid(cs->relation, NoLock, false);
		check_partition_name(leaf);
		clear_leftover_file(parent, leaf);
		if (!cs->partbound->is_default)
			check_default_partition(parent);
	}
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
	char err[1024] = "";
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
		case XACT_EVENT_COMMIT:
			flush_file_drops(true);
			break;
		case XACT_EVENT_ABORT:
			flush_file_drops(false);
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
	if (event == SUBXACT_EVENT_ABORT_SUB || event == SUBXACT_EVENT_COMMIT_SUB)
		subxact_file_drops(event == SUBXACT_EVENT_COMMIT_SUB, mySubid, parentSubid);
}

void duck_route_init(void)
{
	prev_ExecutorRun = ExecutorRun_hook;
	ExecutorRun_hook = duck_ExecutorRun;
	prev_ProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = duck_ProcessUtility;
	RegisterXactCallback(duck_xact_cb, NULL);
	RegisterSubXactCallback(duck_subxact_cb, NULL);
	prev_object_access = object_access_hook;
	object_access_hook = duck_object_access;
}

/*
 * Replication functions (duck.log = on). Each opens its own connection to the SQL endpoint,
 * so they never touch the session's DuckDB transaction. The worker creates them in the
 * database at start; log_read and snapshot_* are revoked from PUBLIC.
 */
static void rpc_put_u16(StringInfo b, uint16 v)
{
	appendBinaryStringInfo(b, (char *) &v, 2);
}

static void rpc_put_u32(StringInfo b, uint32 v)
{
	appendBinaryStringInfo(b, (char *) &v, 4);
}

static void rpc_put_u64(StringInfo b, uint64 v)
{
	appendBinaryStringInfo(b, (char *) &v, 8);
}

static void rpc_put_str(StringInfo b, const char *s, size_t n)
{
	if (n > 65535)
		n = 65535;
	rpc_put_u16(b, (uint16) n);
	appendBinaryStringInfo(b, s, (int) n);
}

/* Sends one replication request; returns the payload of the 'B' or 'C' answer. */
static char *duck_rpc(char request, StringInfo req, uint32 *out_len)
{
	char kind;
	char *pl = NULL;
	uint32 len;
	int fd;

	fd = endpoint_connect();
	if (fd < 0)
		ereport(ERROR, (errmsg("duck: cannot reach the SQL endpoint: %s", endpoint_fail)));
	if (!recv_frame(fd, &kind, &pl, &len) || kind != 'O')
	{
		endpoint_close(fd);
		ereport(ERROR, (errmsg("duck: the SQL endpoint did not accept the connection")));
	}
	if (!send_frame(fd, request, req->data, (uint32) req->len) || !recv_frame(fd, &kind, &pl, &len))
	{
		endpoint_close(fd);
		ereport(ERROR, (errmsg("duck: the SQL endpoint closed the connection")));
	}
	(void) send_frame(fd, 'X', "", 0);
	endpoint_close(fd);
	if (kind == 'E')
		ereport(ERROR, (errmsg("duck: %s", pl)));
	if (kind != 'B' && kind != 'C')
		ereport(ERROR, (errmsg("duck: unexpected answer '%c' from the SQL endpoint", kind)));
	*out_len = len;
	return pl;
}

static bytea *duck_rpc_bytea(char request, StringInfo req)
{
	uint32 len;
	char *pl = duck_rpc(request, req, &len);
	bytea *out = (bytea *) palloc(VARHDRSZ + len);

	SET_VARSIZE(out, VARHDRSZ + len);
	memcpy(VARDATA(out), pl, len);
	return out;
}

PG_FUNCTION_INFO_V1(duck_log_read);
Datum duck_log_read(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	text *name = PG_GETARG_TEXT_PP(6);

	initStringInfo(&b);
	rpc_put_u64(&b, (uint64) PG_GETARG_INT64(0));
	rpc_put_u32(&b, (uint32) PG_GETARG_INT32(1));
	rpc_put_u32(&b, (uint32) PG_GETARG_INT32(2));
	rpc_put_u64(&b, (uint64) PG_GETARG_INT64(3));
	rpc_put_u64(&b, (uint64) PG_GETARG_INT64(4));
	rpc_put_u64(&b, (uint64) PG_GETARG_INT64(5));
	rpc_put_str(&b, VARDATA_ANY(name), VARSIZE_ANY_EXHDR(name));
	PG_RETURN_BYTEA_P(duck_rpc_bytea('L', &b));
}

PG_FUNCTION_INFO_V1(duck_snapshot_begin);
Datum duck_snapshot_begin(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	uint32 len;
	char *pl;

	initStringInfo(&b);
	pl = duck_rpc('S', &b, &len);
	PG_RETURN_TEXT_P(cstring_to_text_with_len(pl, (int) len));
}

PG_FUNCTION_INFO_V1(duck_snapshot_read);
Datum duck_snapshot_read(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	text *id = PG_GETARG_TEXT_PP(0);

	initStringInfo(&b);
	rpc_put_str(&b, VARDATA_ANY(id), VARSIZE_ANY_EXHDR(id));
	rpc_put_u32(&b, (uint32) PG_GETARG_INT32(1));
	rpc_put_u64(&b, (uint64) PG_GETARG_INT64(2));
	rpc_put_u32(&b, (uint32) PG_GETARG_INT32(3));
	PG_RETURN_BYTEA_P(duck_rpc_bytea('T', &b));
}

PG_FUNCTION_INFO_V1(duck_snapshot_end);
Datum duck_snapshot_end(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	text *id = PG_GETARG_TEXT_PP(0);
	uint32 len;

	initStringInfo(&b);
	rpc_put_str(&b, VARDATA_ANY(id), VARSIZE_ANY_EXHDR(id));
	(void) duck_rpc('U', &b, &len);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(duck_replication_status);
Datum duck_replication_status(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	uint32 len;
	char *pl;

	initStringInfo(&b);
	pl = duck_rpc('Z', &b, &len);
	PG_RETURN_TEXT_P(cstring_to_text_with_len(pl, (int) len));
}

/*
 * Read-your-writes across servers: duck.last_commit_seq() on the primary gives the log position
 * just after the newest commit; duck.wait_seq(seq, timeout_ms) on a replica waits until it has
 * applied the log that far (true) or the timeout passes (false). On the primary wait_seq is true
 * once the position is on disk.
 */
PG_FUNCTION_INFO_V1(duck_last_commit_seq);
Datum duck_last_commit_seq(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	uint32 len;
	char *pl;
	uint64 v;

	initStringInfo(&b);
	pl = duck_rpc('G', &b, &len);
	if (len < 8)
		ereport(ERROR, (errmsg("duck: short answer from the SQL endpoint")));
	memcpy(&v, pl, 8);
	PG_RETURN_INT64((int64) v);
}

PG_FUNCTION_INFO_V1(duck_wait_seq);
Datum duck_wait_seq(PG_FUNCTION_ARGS)
{
	StringInfoData b;
	uint32 len;
	char *pl;
	int64 seq = PG_GETARG_INT64(0);
	int32 ms = PG_GETARG_INT32(1);

	if (seq < 0)
		ereport(ERROR, (errmsg("duck: the position must not be negative")));
	if (ms < 0)
		ms = 0;
	if (ms > 300000)
		ereport(ERROR, (errmsg("duck: wait at most 300000 ms")));
	initStringInfo(&b);
	rpc_put_u64(&b, (uint64) seq);
	rpc_put_u32(&b, (uint32) ms);
	pl = duck_rpc('W', &b, &len);
	PG_RETURN_BOOL(len >= 1 && pl[0] == 1);
}
