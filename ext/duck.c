/* Shim C mỏng: phần Postgres buộc phải là C (macro fmgr, ereport, GUC, bgworker, hook executor).
 * Logic nằm ở Zig (src/ext.zig). Zig không gọi ereport: lỗi đi qua mã trả về, C ném. */
#include "postgres.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/parallel.h"
#include "access/relation.h"
#include "catalog/pg_publication.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "nodes/nodeFuncs.h"
#include "parser/parsetree.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/lock.h"
#include "commands/publicationcmds.h"
#include "storage/latch.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/pg_lsn.h"
#include "utils/rel.h"
#include "utils/tuplestore.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"
#include "varatt.h"
#include <signal.h>

PG_MODULE_MAGIC;

/* ---- phía Zig ---- */
extern int duck_zig_parse_lsn(const char *s, size_t len, uint64_t *out);
extern void duck_zig_relay_main(void);
extern void duck_zig_dispatcher_main(void);
extern void *duck_zig_query(const char *node, const char *sql, int as_json, char *err, size_t errlen);
extern size_t duck_zig_rows(void *h);
extern size_t duck_zig_cols(void *h);
extern const char *duck_zig_cell(void *h, size_t row, size_t col);
extern void duck_zig_free(void *h);
extern int duck_zig_wait_lsn(const char *node, uint64_t lsn, int timeout_ms, char *err, size_t errlen);
extern int duck_zig_route(const char *sql, uint64_t min_lsn, void **out, char *err, size_t errlen);

extern void duck_zig_shutdown(void);
extern int duck_zig_routing_ready(void);

/* Đóng DuckDB khi tiến trình thoát (đăng ký một lần mỗi tiến trình). */
static bool exit_cb_registered = false;
static void duck_exit_cb(int code, Datum arg) { duck_zig_shutdown(); }
static void ensure_exit_cb(void)
{
	if (!exit_cb_registered)
	{
		on_proc_exit(duck_exit_cb, 0);
		exit_cb_registered = true;
	}
}

/* ---- GUC ---- */
static char *g_redis_host = NULL;
static char *g_conninfo = NULL;
static char *g_slot = NULL;
static char *g_nodes = NULL;
static char *g_ext_dir = NULL;
static char *g_publication = NULL;
static char *g_config_file = NULL;
static int g_config_gen = 0;
static bool g_enabled = true;
static bool g_autostart = true;
static int g_redis_port = 6379;
static int g_node_timeout_s = 30;
static int g_wait_ms = 5000;
static int g_redis_db = 0;
static bool g_route_reads = true;

const char *duck_c_guc_str(int id)
{
	switch (id) {
	case 0: return g_redis_host;
	case 1: return g_conninfo;
	case 2: return g_slot;
	case 3: return g_nodes;
	case 4: return g_ext_dir;
	case 5: return g_publication;
	case 6: return g_config_file;
	}
	return NULL;
}

int duck_c_guc_int(int id)
{
	switch (id) {
	case 0: return g_redis_port;
	case 1: return g_node_timeout_s;
	case 2: return g_wait_ms;
	case 3: return g_redis_db;
	case 4: return g_config_gen;
	case 5: return g_enabled ? 1 : 0;
	}
	return 0;
}

/* ---- tiện ích cho Zig ---- */
void duck_c_log(int level, const char *msg) { elog(level == 0 ? LOG : WARNING, "%s", msg); }

void duck_c_sleep_ms(long ms) { pg_usleep(ms * 1000L); }
int duck_c_interrupted(void) { return InterruptPending ? 1 : 0; }

/* Chờ latch hoặc socket, xử lý SIGTERM/SIGHUP. Gọi từ vòng lặp bgworker. */
int duck_c_wait(int sock, long timeout_ms)
{
	int ev = WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH;
	int rc;
	if (sock >= 0)
		ev |= WL_SOCKET_READABLE;
	rc = WaitLatchOrSocket(MyLatch, ev, sock >= 0 ? sock : PGINVALID_SOCKET, timeout_ms, PG_WAIT_EXTENSION);
	ResetLatch(MyLatch);
	CHECK_FOR_INTERRUPTS();
	if (ConfigReloadPending) {
		ConfigReloadPending = false;
		ProcessConfigFile(PGC_SIGHUP);
	}
	return rc;
}

/* ---- hàm SQL ---- */
PG_FUNCTION_INFO_V1(duck_lsn_to_int);
Datum duck_lsn_to_int(PG_FUNCTION_ARGS)
{
	text *t = PG_GETARG_TEXT_PP(0);
	uint64_t out;
	if (duck_zig_parse_lsn(VARDATA_ANY(t), VARSIZE_ANY_EXHDR(t), &out) != 0)
		ereport(ERROR, (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION), errmsg("LSN không hợp lệ")));
	PG_RETURN_INT64((int64) out);
}

/* LSN commit gần nhất của session này (token read-after-write). */
PG_FUNCTION_INFO_V1(duck_last_commit_lsn);
Datum duck_last_commit_lsn(PG_FUNCTION_ARGS)
{
	PG_RETURN_LSN(XactLastCommitEnd);
}

PG_FUNCTION_INFO_V1(duck_wait_lsn);
Datum duck_wait_lsn(PG_FUNCTION_ARGS)
{
	char *node = text_to_cstring(PG_GETARG_TEXT_PP(0));
	XLogRecPtr lsn = PG_GETARG_LSN(1);
	int timeout = PG_GETARG_INT32(2);
	char err[256] = "";
	int rc;
	ensure_exit_cb();
	rc = duck_zig_wait_lsn(node, lsn, timeout, err, sizeof err);
	if (rc == 2)
		ereport(ERROR, (errmsg("duck_wait_lsn: %s", err)));
	if (rc == 3)
		CHECK_FOR_INTERRUPTS();
	PG_RETURN_BOOL(rc == 0);
}

/* duck_query(node, sql): mỗi dòng kết quả của node là một jsonb. */
PG_FUNCTION_INFO_V1(duck_query);
Datum duck_query(PG_FUNCTION_ARGS)
{
	char *node = text_to_cstring(PG_GETARG_TEXT_PP(0));
	char *sql = text_to_cstring(PG_GETARG_TEXT_PP(1));
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	char err[512] = "";
	void *h;
	size_t i, n;

	{	/* SRF trả scalar jsonb: tự dựng tuplestore một cột */
		MemoryContext old = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
		TupleDesc td = CreateTemplateTupleDesc(1);
		TupleDescInitEntry(td, (AttrNumber) 1, "duck_query", JSONBOID, -1, 0);
		rsinfo->returnMode = SFRM_Materialize;
		rsinfo->setResult = tuplestore_begin_heap(true, false, work_mem);
		rsinfo->setDesc = td;
		MemoryContextSwitchTo(old);
	}
	ensure_exit_cb();
	h = duck_zig_query(node, sql, 1, err, sizeof err);
	if (h == NULL)
		ereport(ERROR, (errmsg("duck_query: %s", err)));
	n = duck_zig_rows(h);
	PG_TRY();
	{
		for (i = 0; i < n; i++)
		{
			const char *cell = duck_zig_cell(h, i, 0);
			Datum v;
			bool isnull = (cell == NULL);
			v = isnull ? (Datum) 0 : DirectFunctionCall1(jsonb_in, CStringGetDatum(cell));
			tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, &v, &isnull);
		}
	}
	PG_CATCH();
	{
		duck_zig_free(h);
		PG_RE_THROW();
	}
	PG_END_TRY();
	duck_zig_free(h);
	return (Datum) 0;
}

/* ---- định tuyến SELECT tới node (ExecutorRun hook) ---- */
static ExecutorRun_hook_type prev_ExecutorRun = NULL;

static bool type_routable(Oid t)
{
	switch (t) {
	case BOOLOID: case INT2OID: case INT4OID: case INT8OID: case FLOAT4OID: case FLOAT8OID:
	case NUMERICOID: case TEXTOID: case VARCHAROID: case BPCHAROID: case DATEOID:
	case TIMESTAMPOID: case TIMESTAMPTZOID: case TIMEOID: case UUIDOID: case JSONOID: case JSONBOID:
		return true;
	}
	return false;
}

/* Bảng nằm trong phạm vi replicate: thuộc publication (cả schema hoặc liệt kê từng bảng), trừ bảng nội bộ. */
static bool rel_in_scope(Relation rel)
{
	Oid pubid = get_publication_oid("duck_pub", true);
	Oid relid = RelationGetRelid(rel);
	Publication *pub;
	bool ok;

	if (!OidIsValid(pubid) || !is_publishable_relation(rel))
		return false;
	if (strcmp(RelationGetRelationName(rel), "_ddl_log") == 0)
		return false;
	pub = GetPublication(pubid);
	ok = pub->alltables
		|| list_member_oid(GetRelationPublications(relid), pubid)
		|| list_member_oid(GetSchemaPublications(rel->rd_rel->relnamespace), pubid);
	pfree(pub);
	return ok;
}

static bool route_eligible(QueryDesc *qd)
{
	PlannedStmt *ps = qd->plannedstmt;
	ListCell *lc;
	int i, base = 0;

	if (!g_route_reads || !g_enabled || !duck_zig_routing_ready())
		return false;
	if (qd->operation != CMD_SELECT || ps->commandType != CMD_SELECT || ps->utilityStmt != NULL)
		return false;
	if (qd->params != NULL || ps->rowMarks != NIL || ps->hasModifyingCTE)
		return false;
	/* chỉ truy vấn từ client, không phải từ hàm/SPI */
	if (qd->dest->mydest != DestRemote && qd->dest->mydest != DestRemoteExecute)
		return false;
	if (IsParallelWorker() || IsInParallelMode() || !IsTransactionState())
		return false;
	/* transaction đã ghi (có xid): đọc của chính nó chỉ thấy trên Postgres */
	if (TransactionIdIsValid(GetTopTransactionIdIfAny()))
		return false;
	if (qd->sourceText == NULL)
		return false;
	for (i = 0; i < qd->tupDesc->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(qd->tupDesc, i);
		if (a->attisdropped || !type_routable(a->atttypid))
			return false;
	}
	foreach(lc, ps->rtable)
	{
		RangeTblEntry *rte = (RangeTblEntry *) lfirst(lc);
		if (rte->rtekind == RTE_RELATION)
		{
			Relation rel = relation_open(rte->relid, NoLock);
			bool ok = (rel->rd_rel->relkind == RELKIND_RELATION || rel->rd_rel->relkind == RELKIND_PARTITIONED_TABLE)
				&& rel_in_scope(rel);
			relation_close(rel, NoLock);
			if (!ok)
				return false;
			base++;
		}
		else if (rte->rtekind != RTE_SUBQUERY && rte->rtekind != RTE_JOIN && rte->rtekind != RTE_CTE
				 && rte->rtekind != RTE_VALUES && rte->rtekind != RTE_RESULT)
			return false; /* hàm trong FROM, tablefunc, ...: để Postgres làm */
	}
	return base > 0;
}

/* Chuyển toàn bộ kết quả sang Datum trước khi gửi: nếu có dòng không đọc được thì rơi về Postgres
 * khi chưa trả dòng nào cho client. Trả true nếu đã gửi xong. */
static bool route_send(QueryDesc *qd, void *h)
{
	TupleDesc td = qd->tupDesc;
	int natts = td->natts;
	size_t nrows = duck_zig_rows(h), r;
	int c;
	FmgrInfo *finfo;
	Oid *ioparam;
	Datum *vals;
	bool *nulls;
	MemoryContext cxt, old;
	TupleTableSlot *slot;
	ErrorSaveContext esc = {T_ErrorSaveContext};
	bool ok = true;

	if (duck_zig_cols(h) != (size_t) natts)
		return false;

	cxt = AllocSetContextCreate(CurrentMemoryContext, "duck route", ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(cxt);
	finfo = palloc(sizeof(FmgrInfo) * natts);
	ioparam = palloc(sizeof(Oid) * natts);
	for (c = 0; c < natts; c++)
	{
		Oid inp;
		getTypeInputInfo(TupleDescAttr(td, c)->atttypid, &inp, &ioparam[c]);
		fmgr_info(inp, &finfo[c]);
	}
	vals = palloc(sizeof(Datum) * natts * (nrows ? nrows : 1));
	nulls = palloc(sizeof(bool) * natts * (nrows ? nrows : 1));
	for (r = 0; r < nrows && ok; r++)
		for (c = 0; c < natts; c++)
		{
			const char *cell = duck_zig_cell(h, r, c);
			size_t k = r * natts + c;
			if (cell == NULL)
			{
				vals[k] = (Datum) 0;
				nulls[k] = true;
				continue;
			}
			nulls[k] = false;
			esc.error_occurred = false;
			if (!InputFunctionCallSafe(&finfo[c], (char *) cell, ioparam[c], TupleDescAttr(td, c)->atttypmod,
									   (Node *) &esc, &vals[k]))
			{
				ok = false;
				break;
			}
		}
	if (!ok)
	{
		MemoryContextSwitchTo(old);
		MemoryContextDelete(cxt);
		return false;
	}

	qd->dest->rStartup(qd->dest, CMD_SELECT, td);
	slot = MakeSingleTupleTableSlot(td, &TTSOpsVirtual);
	for (r = 0; r < nrows; r++)
	{
		ExecClearTuple(slot);
		memcpy(slot->tts_values, &vals[r * natts], sizeof(Datum) * natts);
		memcpy(slot->tts_isnull, &nulls[r * natts], sizeof(bool) * natts);
		ExecStoreVirtualTuple(slot);
		qd->dest->receiveSlot(slot, qd->dest);
	}
	qd->dest->rShutdown(qd->dest);
	ExecDropSingleTupleTableSlot(slot);
	qd->estate->es_processed = nrows;
	MemoryContextSwitchTo(old);
	MemoryContextDelete(cxt);
	return true;
}

static void duck_ExecutorRun(QueryDesc *qd, ScanDirection direction, uint64 count)
{
	if (direction == ForwardScanDirection && count == 0 && route_eligible(qd))
	{
		char err[512] = "";
		void *h = NULL;
		int rc;
		ensure_exit_cb();
		rc = duck_zig_route(qd->sourceText, (uint64_t) XactLastCommitEnd, &h, err, sizeof err);
		if (rc == 0)
		{
			bool sent;
			PG_TRY();
			{
				sent = route_send(qd, h);
			}
			PG_CATCH();
			{
				duck_zig_free(h);
				PG_RE_THROW();
			}
			PG_END_TRY();
			duck_zig_free(h);
			if (sent)
				return;
		}
		else if (rc == 2 || rc == 3)
			ereport(ERROR, (errmsg("duck: %s", err)));
		else if (rc == 4)
			CHECK_FOR_INTERRUPTS();
		/* rc == 1 hoặc không gửi được: chạy trên Postgres */
	}
	if (prev_ExecutorRun)
		prev_ExecutorRun(qd, direction, count);
	else
		standard_ExecutorRun(qd, direction, count);
}

/* ---- background worker ---- */
PGDLLEXPORT void duck_relay_main(Datum arg);
PGDLLEXPORT void duck_dispatcher_main(Datum arg);

static void bgw_setup(void)
{
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();
}

/* Mỗi loại worker chỉ chạy một bản: khóa advisory mức session (tự nhả khi tiến trình thoát).
 * Chặn bản trùng khi duck_start() gọi lúc worker tĩnh đang chờ khởi động lại. */
/* Worker không qua InitPostgres nên không ai nhả khóa session khi thoát: tự nhả trước khi rời shmem. */
static LOCKTAG g_worker_tag;
static bool g_worker_locked = false;

static void worker_unlock(void)
{
	if (g_worker_locked)
	{
		g_worker_locked = false;
		LockRelease(&g_worker_tag, ExclusiveLock, true);
	}
}

static void worker_unlock_cb(int code, Datum arg)
{
	worker_unlock();
}

static bool worker_lock(int which)
{
	SET_LOCKTAG_ADVISORY(g_worker_tag, InvalidOid, 0x6475636b, which, 1);
	if (LockAcquire(&g_worker_tag, ExclusiveLock, true, true) == LOCKACQUIRE_NOT_AVAIL)
		return false;
	g_worker_locked = true;
	before_shmem_exit(worker_unlock_cb, 0);
	return true;
}

void duck_relay_main(Datum arg)
{
	bgw_setup();
	if (!worker_lock(1))
	{
		elog(LOG, "duck: relay đã chạy ở tiến trình khác, thoát");
		return;
	}
	elog(LOG, "duck: relay khởi động");
	duck_zig_relay_main();
	worker_unlock();
	elog(LOG, "duck: relay dừng");
}

void duck_dispatcher_main(Datum arg)
{
	bgw_setup();
	if (!worker_lock(2))
	{
		elog(LOG, "duck: dispatcher đã chạy ở tiến trình khác, thoát");
		return;
	}
	ensure_exit_cb();
	elog(LOG, "duck: dispatcher khởi động");
	duck_zig_dispatcher_main();
	worker_unlock();
	elog(LOG, "duck: dispatcher dừng");
}

/* duck_spawn(name): đăng ký động một worker ('duck relay' hoặc 'duck dispatcher'). */
PG_FUNCTION_INFO_V1(duck_spawn);
Datum duck_spawn(PG_FUNCTION_ARGS)
{
	char *name = text_to_cstring(PG_GETARG_TEXT_PP(0));
	const char *fn;
	BackgroundWorker w;
	BackgroundWorkerHandle *h;

	if (strcmp(name, "duck relay") == 0)
		fn = "duck_relay_main";
	else if (strcmp(name, "duck dispatcher") == 0)
		fn = "duck_dispatcher_main";
	else
		ereport(ERROR, (errmsg("duck_spawn: worker không hợp lệ: %s", name)));
	memset(&w, 0, sizeof w);
	snprintf(w.bgw_name, BGW_MAXLEN, "%s", name);
	snprintf(w.bgw_type, BGW_MAXLEN, "%s", name);
	w.bgw_flags = BGWORKER_SHMEM_ACCESS;
	w.bgw_start_time = BgWorkerStart_RecoveryFinished;
	w.bgw_restart_time = 5;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "duck");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "%s", fn);
	w.bgw_notify_pid = MyProcPid;
	if (!RegisterDynamicBackgroundWorker(&w, &h))
		ereport(ERROR, (errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
						errmsg("duck_spawn: hết chỗ cho background worker"),
						errhint("Tăng max_worker_processes.")));
	PG_RETURN_VOID();
}

static void register_worker(const char *name, const char *fn)
{
	BackgroundWorker w;
	memset(&w, 0, sizeof w);
	snprintf(w.bgw_name, BGW_MAXLEN, "%s", name);
	snprintf(w.bgw_type, BGW_MAXLEN, "%s", name);
	w.bgw_flags = BGWORKER_SHMEM_ACCESS;
	w.bgw_start_time = BgWorkerStart_RecoveryFinished;
	w.bgw_restart_time = 5;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "duck");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "%s", fn);
	RegisterBackgroundWorker(&w);
}

void _PG_init(void)
{
	DefineCustomStringVariable("duck.redis_host", "Host Redis", NULL, &g_redis_host, "127.0.0.1", PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.redis_port", "Cổng Redis", NULL, &g_redis_port, 6379, 1, 65535, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.redis_db", "Database logic của Redis", NULL, &g_redis_db, 0, 0, 15, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.conninfo", "conninfo tới database đồng bộ", NULL, &g_conninfo, "dbname=postgres", PGC_SIGHUP, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.slot", "Tên replication slot", NULL, &g_slot, "duck_slot", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.publication", "Tên publication", NULL, &g_publication, "duck_pub", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.nodes", "Danh sách node: name=uri#token,...", NULL, &g_nodes, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.extension_dir", "Thư mục extension DuckDB (có quack)", NULL, &g_ext_dir, "", PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.node_timeout_s", "Giây không báo cáo trước khi loại node", NULL, &g_node_timeout_s, 30, 1, 86400, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.wait_timeout_ms", "Thời hạn chờ node đạt LSN (read-after-write)", NULL, &g_wait_ms, 5000, 0, 600000, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.config_file", "Đường dẫn file cấu hình YAML (rỗng: dùng các GUC duck.*)", NULL, &g_config_file, "", PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.config_generation", "Tăng khi nạp lại cấu hình (duckctl reload)", NULL, &g_config_gen, 0, 0, INT_MAX, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("duck.enabled", "Bật/tắt relay, dispatcher và định tuyến đọc (duckctl start/stop)", NULL, &g_enabled, true, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("duck.autostart", "Tự đăng ký worker khi Postgres khởi động", NULL, &g_autostart, true, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("duck.route_reads", "Định tuyến SELECT tới node DuckDB", NULL, &g_route_reads, true, PGC_USERSET, 0, NULL, NULL, NULL);

	/* hook chạy được cả khi không preload; bgworker chỉ đăng ký khi preload */
	prev_ExecutorRun = ExecutorRun_hook;
	ExecutorRun_hook = duck_ExecutorRun;

	if (!process_shared_preload_libraries_in_progress || !g_autostart)
		return;
	register_worker("duck relay", "duck_relay_main");
	register_worker("duck dispatcher", "duck_dispatcher_main");
}
