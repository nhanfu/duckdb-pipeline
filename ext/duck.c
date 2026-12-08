#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "utils/guc.h"
#include "duck.h"
#include <ctype.h>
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
static char *duck_databases_file = NULL;
static char *duck_data_dir = NULL;

static DuckDbCfg duck_dbs[DUCK_MAX_DBS];
static int duck_ndbs = 0;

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

bool duck_multi_db(void)
{
	return duck_ndbs > 0;
}

const DuckDbCfg *duck_db_config(const char *dbname)
{
	int i;

	for (i = 0; i < duck_ndbs; i++)
		if (strcmp(duck_dbs[i].name, dbname) == 0)
			return &duck_dbs[i];
	return NULL;
}

static void make_slug(char *dst, const char *src, size_t n)
{
	size_t i;

	for (i = 0; src[i] != '\0' && i + 1 < n; i++)
	{
		unsigned char c = (unsigned char) src[i];

		dst[i] = isalnum(c) ? (char) tolower(c) : '_';
	}
	dst[i] = '\0';
}

static bool parse_db_line(char *line, DuckDbCfg *d)
{
	char *tok;
	char *save = NULL;
	char *name = NULL;
	char *tables = NULL;
	char *listen = NULL;
	char *only = NULL;
	char *slot = NULL;
	char *pub = NULL;
	char slug[NAMEDATALEN];
	char buf[NAMEDATALEN * 2 + 64];

	for (tok = strtok_r(line, " \t\r\n", &save); tok != NULL; tok = strtok_r(NULL, " \t\r\n", &save))
	{
		if (strncmp(tok, "db=", 3) == 0)
			name = tok + 3;
		else if (strncmp(tok, "tables=", 7) == 0)
			tables = tok + 7;
		else if (strncmp(tok, "listen=", 7) == 0)
			listen = tok + 7;
		else if (strncmp(tok, "only=", 5) == 0)
			only = tok + 5;
		else if (strncmp(tok, "slot=", 5) == 0)
			slot = tok + 5;
		else if (strncmp(tok, "pub=", 4) == 0)
			pub = tok + 4;
		else
			return false;
	}
	if (name == NULL || *name == '\0' || strlen(name) >= NAMEDATALEN || tables == NULL || *tables == '\0' || listen == NULL || *listen == '\0')
		return false;
	if (only != NULL && strcmp(only, "on") != 0 && strcmp(only, "off") != 0)
		return false;
	strlcpy(d->name, name, sizeof d->name);
	d->tables = strdup(tables);
	d->listen = strdup(listen);
	d->only = only != NULL && strcmp(only, "on") == 0;
	make_slug(slug, name, sizeof slug);
	snprintf(buf, sizeof buf, "duck_%s", slug);
	d->slot = strdup(slot != NULL ? slot : buf);
	snprintf(buf, sizeof buf, "duck_%s_pub", slug);
	d->publication = strdup(pub != NULL ? pub : buf);
	snprintf(buf, sizeof buf, "%s dbname=%s", duck_conninfo, name);
	d->conninfo = strdup(buf);
	snprintf(buf, sizeof buf, "%s/%s.duckdb", duck_data_dir, name);
	d->db_file = strdup(buf);
	return true;
}

static void load_db_configs(void)
{
	FILE *f;
	char line[4096];
	int lineno = 0;

	if (duck_databases_file == NULL || *duck_databases_file == '\0')
		return;
	if (duck_data_dir == NULL || *duck_data_dir == '\0' || duck_conninfo == NULL || *duck_conninfo == '\0')
	{
		ereport(WARNING, (errmsg("duck: duck.databases_file cần duck.data_dir và duck.conninfo")));
		return;
	}
	f = fopen(duck_databases_file, "r");
	if (f == NULL)
	{
		ereport(WARNING, (errmsg("duck: không mở được duck.databases_file")));
		return;
	}
	while (fgets(line, sizeof line, f) != NULL)
	{
		char *p = line;

		lineno++;
		while (*p == ' ' || *p == '\t')
			p++;
		if (*p == '#' || *p == '\n' || *p == '\r' || *p == '\0')
			continue;
		if (duck_ndbs >= DUCK_MAX_DBS)
		{
			ereport(WARNING, (errmsg("duck: vượt quá %d database trong duck.databases_file", DUCK_MAX_DBS)));
			break;
		}
		if (!parse_db_line(p, &duck_dbs[duck_ndbs]))
		{
			ereport(WARNING, (errmsg("duck: dòng %d của duck.databases_file không hợp lệ, bỏ qua", lineno)));
			continue;
		}
		duck_ndbs++;
	}
	fclose(f);
}

PGDLLEXPORT void duck_worker_main(Datum arg);

void duck_worker_main(Datum arg)
{
	int idx = DatumGetInt32(arg);
	const DuckDbCfg *d = idx >= 0 ? &duck_dbs[idx] : NULL;
	const char *conninfo = d != NULL ? d->conninfo : duck_conninfo;
	const char *slot = d != NULL ? d->slot : duck_slot;
	const char *publication = d != NULL ? d->publication : duck_publication;
	const char *tables = d != NULL ? d->tables : duck_tables;
	const char *db_file = d != NULL ? d->db_file : duck_database_file;
	const char *listen = d != NULL ? d->listen : ((duck_sql_listen != NULL && *duck_sql_listen != '\0') ? duck_sql_listen : NULL);
	char *token = NULL;
	int rc;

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
	rc = duck_replicator_run(conninfo, slot, publication, tables, db_file, listen, token, duck_group_rows);
	elog(LOG, "duck: replicator dừng, mã %d", rc);
	proc_exit(rc == 0 ? 0 : 1);
}

static void duck_register_worker(Datum arg, const char *label)
{
	BackgroundWorker w;

	memset(&w, 0, sizeof w);
	snprintf(w.bgw_name, BGW_MAXLEN, "duck replicator %s", label);
	snprintf(w.bgw_type, BGW_MAXLEN, "duck replicator");
	w.bgw_flags = BGWORKER_SHMEM_ACCESS;
	w.bgw_start_time = BgWorkerStart_RecoveryFinished;
	w.bgw_restart_time = 5;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "duck");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "duck_worker_main");
	w.bgw_main_arg = arg;
	RegisterBackgroundWorker(&w);
}

void _PG_init(void)
{
	int i;

	DefineCustomStringVariable("duck.conninfo", "Chuỗi kết nối libpq tới database nguồn", NULL, &duck_conninfo, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.slot", "Tên replication slot", NULL, &duck_slot, "duck_slot", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.publication", "Tên publication", NULL, &duck_publication, "duck_pub", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.tables", "Các bảng và writer, dạng tên:writer,... (writer: appender hoặc sql)", NULL, &duck_tables, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.database_file", "File DuckDB cục bộ (đường dẫn tuyệt đối)", NULL, &duck_database_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.sql_listen", "host:port của endpoint SQL, rỗng thì tắt", NULL, &duck_sql_listen, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.token_file", "File chứa token của endpoint SQL", NULL, &duck_token_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.group_rows", "Số thay đổi tối đa mỗi transaction DuckDB khi stream", NULL, &duck_group_rows, 1000000, 1, INT_MAX, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.databases_file", "File cấu hình nhiều database, mỗi dòng: db=<tên> tables=<bảng:writer,...> only=on|off listen=host:port", NULL, &duck_databases_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.data_dir", "Thư mục chứa file DuckDB của từng database (duck.databases_file)", NULL, &duck_data_dir, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("duck.route_reads", "Đọc qua DuckDB, chỉ chuyển về Postgres khi DuckDB không xử lý được", NULL, &duck_route_reads, true, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("duck.duckdb_only", "Mọi ghi chỉ vào DuckDB, Postgres không nhận ghi (ảnh hưởng database trong duck.database, hoặc mọi database nếu duck.database rỗng)", NULL, &duck_duckdb_only, false, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.database", "Database mà duck phục vụ đọc và duck.duckdb_only ghi, rỗng nghĩa là mọi database", NULL, &duck_database, "", PGC_SIGHUP, 0, NULL, NULL, NULL);

	duck_route_init();

	if (!process_shared_preload_libraries_in_progress)
		return;
	load_db_configs();
	if (duck_ndbs > 0)
	{
		for (i = 0; i < duck_ndbs; i++)
			duck_register_worker(Int32GetDatum(i), duck_dbs[i].name);
		return;
	}
	if (duck_conninfo == NULL || *duck_conninfo == '\0' || duck_tables == NULL || *duck_tables == '\0' || duck_database_file == NULL || *duck_database_file == '\0') {
		ereport(WARNING, (errmsg("duck: thiếu duck.conninfo, duck.tables hoặc duck.database_file, không đăng ký replicator")));
		return;
	}
	duck_register_worker(Int32GetDatum(-1), "");
}
