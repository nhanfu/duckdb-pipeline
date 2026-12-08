#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "utils/guc.h"
#include "duck.h"
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

PG_MODULE_MAGIC;

static char *duck_conninfo = NULL;
static char *duck_slot = NULL;
static char *duck_publication = NULL;
char *duck_tables = NULL;
static char *duck_database_file = NULL;
char *duck_sql_listen = NULL;
char *duck_token_file = NULL;
bool duck_route_reads = true;
bool duck_duckdb_only = false;
char *duck_database = NULL;
static int duck_group_rows = 1000000;

static volatile sig_atomic_t duck_stop = 0;

extern int duck_replicator_run(const char *conninfo, const char *slot, const char *publication, const char *tables, const char *db_path, const char *sql_listen, const char *token, int group_rows);

int duck_stop_requested(void)
{
	return duck_stop;
}

static void duck_on_term(SIGNAL_ARGS)
{
	duck_stop = 1;
}

char *duck_read_token(const char *path)
{
	FILE *f = fopen(path, "r");
	char *buf;
	size_t n;

	if (f == NULL)
		return NULL;
	buf = palloc(4096);
	n = fread(buf, 1, 4095, f);
	fclose(f);
	buf[n] = '\0';
	while (n > 0 && (buf[n - 1] == '\n' || buf[n - 1] == '\r'))
		buf[--n] = '\0';
	return buf;
}

PGDLLEXPORT void duck_worker_main(Datum arg);

void duck_worker_main(Datum arg)
{
	char *token = NULL;
	int rc;
	const char *listen = (duck_sql_listen != NULL && *duck_sql_listen != '\0') ? duck_sql_listen : NULL;

	BackgroundWorkerUnblockSignals();
	pqsignal(SIGTERM, duck_on_term);

	if (listen != NULL) {
		token = duck_read_token(duck_token_file ? duck_token_file : "");
		if (token == NULL) {
			elog(LOG, "duck: không đọc được duck.token_file, endpoint SQL không bật");
			listen = NULL;
		}
	}

	elog(LOG, "duck: replicator khởi động");
	rc = duck_replicator_run(duck_conninfo, duck_slot, duck_publication, duck_tables, duck_database_file, listen, token, duck_group_rows);
	elog(LOG, "duck: replicator dừng, mã %d", rc);
	proc_exit(rc == 0 ? 0 : 1);
}

static void duck_register_worker(void)
{
	BackgroundWorker w;

	memset(&w, 0, sizeof w);
	snprintf(w.bgw_name, BGW_MAXLEN, "duck replicator");
	snprintf(w.bgw_type, BGW_MAXLEN, "duck replicator");
	w.bgw_flags = BGWORKER_SHMEM_ACCESS;
	w.bgw_start_time = BgWorkerStart_RecoveryFinished;
	w.bgw_restart_time = 5;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "duck");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "duck_worker_main");
	RegisterBackgroundWorker(&w);
}

void _PG_init(void)
{
	DefineCustomStringVariable("duck.conninfo", "Chuỗi kết nối libpq tới database nguồn", NULL, &duck_conninfo, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.slot", "Tên replication slot", NULL, &duck_slot, "duck_slot", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.publication", "Tên publication", NULL, &duck_publication, "duck_pub", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.tables", "Các bảng và writer, dạng tên:writer,... (writer: appender hoặc sql)", NULL, &duck_tables, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.database_file", "File DuckDB cục bộ (đường dẫn tuyệt đối)", NULL, &duck_database_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.sql_listen", "host:port của endpoint SQL, rỗng thì tắt", NULL, &duck_sql_listen, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.token_file", "File chứa token của endpoint SQL", NULL, &duck_token_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.group_rows", "Số thay đổi tối đa mỗi transaction DuckDB khi stream", NULL, &duck_group_rows, 1000000, 1, INT_MAX, PGC_POSTMASTER, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("duck.route_reads", "Đọc qua DuckDB, chỉ chuyển về Postgres khi DuckDB không xử lý được", NULL, &duck_route_reads, true, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("duck.duckdb_only", "Mọi ghi chỉ vào DuckDB, Postgres không nhận ghi (ảnh hưởng database trong duck.database, hoặc mọi database nếu duck.database rỗng)", NULL, &duck_duckdb_only, false, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.database", "Database mà duck phục vụ đọc và duck.duckdb_only ghi, rỗng nghĩa là mọi database", NULL, &duck_database, "", PGC_SIGHUP, 0, NULL, NULL, NULL);

	duck_route_init();

	if (!process_shared_preload_libraries_in_progress)
		return;
	if (duck_conninfo == NULL || *duck_conninfo == '\0' || duck_tables == NULL || *duck_tables == '\0' || duck_database_file == NULL || *duck_database_file == '\0') {
		ereport(WARNING, (errmsg("duck: thiếu duck.conninfo, duck.tables hoặc duck.database_file, không đăng ký replicator")));
		return;
	}
	duck_register_worker();
}
