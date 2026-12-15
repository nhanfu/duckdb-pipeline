#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "access/xlog.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "utils/wait_event.h"
#include "lib/stringinfo.h"
#include "utils/guc.h"
#include "postmaster/interrupt.h"
#include "port/atomics.h"
#include "duck.h"
#include "libpq-fe.h"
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
char *duck_database_file = NULL;
bool duck_route_reads = true;
bool duck_wtdo = false;
static bool duck_deprecated_duckdb_only = false;
char *duck_database = NULL;
static int duck_group_rows = 1000000;
static char *duck_databases_file = NULL;
static char *duck_removed_sql_listen = NULL;
static char *duck_removed_token_file = NULL;
static char *duck_memory_limit = NULL;

#ifdef WIN32
#include <windows.h>
#else
#include <unistd.h>
#include <pthread.h>
#endif

static int duck_sync_replicas = 0;

/*
 * duck.sync_replicas as the worker last read it. The worker's own thread rereads the
 * configuration after a SIGHUP (duck_stop_requested); commits that wait for their standbys
 * on the endpoint's threads read it from here.
 */
static pg_atomic_uint32 duck_sync_now;
#ifdef WIN32
static DWORD duck_main_thread;
#define DUCK_ON_MAIN_THREAD() (GetCurrentThreadId() == duck_main_thread)
#else
static pthread_t duck_main_thread;
#define DUCK_ON_MAIN_THREAD() pthread_equal(pthread_self(), duck_main_thread)
#endif

/*
 * wtdo (write to DuckDB only) is on while duck.wtdo or the deprecated
 * duck.duckdb_only is on.
 */
bool duck_wtdo_on(void)
{
	return duck_wtdo || duck_deprecated_duckdb_only;
}

static const char *show_wtdo(void)
{
	return duck_wtdo_on() ? "on" : "off";
}

/*
 * Warn once per startup and once per reload: the postmaster is the only
 * process that is not under the postmaster, and it applies the setting at
 * both points. Backends apply it too but stay quiet.
 */
static void assign_deprecated_duckdb_only(bool newval, void *extra)
{
	if (newval && !IsUnderPostmaster)
		ereport(WARNING, (errmsg("duck.duckdb_only is deprecated; use duck.wtdo"),
						  errdetail("wtdo is on while duck.wtdo or duck.duckdb_only is on; to turn it off, set duck.wtdo = off and remove duck.duckdb_only.")));
}

/*
 * wtdo= in duck.databases_file, with only= as its older name. Returns NULL
 * and sets *on, or the reason the line is invalid.
 */
static const char *parse_wtdo_option(const char *wtdo, const char *only, bool *on)
{
	if (wtdo != NULL && strcmp(wtdo, "on") != 0 && strcmp(wtdo, "off") != 0)
		return "wtdo= must be on or off";
	if (only != NULL && strcmp(only, "on") != 0 && strcmp(only, "off") != 0)
		return "only= must be on or off";
	if (wtdo != NULL && only != NULL && strcmp(wtdo, only) != 0)
		return "wtdo= and its older name only= disagree";
	*on = (wtdo != NULL ? strcmp(wtdo, "on") == 0 : only != NULL && strcmp(only, "on") == 0);
	return NULL;
}

static bool duck_physical_memory(uint64 *out)
{
#ifdef WIN32
	MEMORYSTATUSEX ms;

	ms.dwLength = sizeof ms;
	if (!GlobalMemoryStatusEx(&ms))
		return false;
	*out = (uint64) ms.ullTotalPhys;
	return true;
#else
	long pages = sysconf(_SC_PHYS_PAGES);
	long size = sysconf(_SC_PAGESIZE);

	if (pages <= 0 || size <= 0)
		return false;
	*out = (uint64) pages * (uint64) size;
	return true;
#endif
}

static bool duck_memory_bytes(const char *s, uint64 *out)
{
	char *end;
	unsigned long long n;
	uint64 mul;
	uint64 total;

	if (s == NULL || *s == '\0')
		return false;
	n = strtoull(s, &end, 10);
	if (end == s || n == 0)
		return false;
	if (strcmp(end, "%") == 0)
	{
		if (n > 100)
			return false;
		if (!duck_physical_memory(&total))
			return false;
		*out = total / 100 * n;
		return true;
	}
	if (pg_strcasecmp(end, "KB") == 0)
		mul = 1024ULL;
	else if (pg_strcasecmp(end, "MB") == 0)
		mul = 1024ULL * 1024;
	else if (pg_strcasecmp(end, "GB") == 0)
		mul = 1024ULL * 1024 * 1024;
	else if (pg_strcasecmp(end, "TB") == 0)
		mul = 1024ULL * 1024 * 1024 * 1024;
	else
		return false;
	if (n > UINT64_MAX / mul)
		return false;
	*out = (uint64) n * mul;
	return true;
}

static bool check_memory_limit(char **newval, void **extra, GucSource source)
{
	uint64 bytes;

	if (!duck_memory_bytes(*newval, &bytes))
	{
		GUC_check_errdetail("duck.memory_limit must be N%% (1-100) of server memory, or N followed by KB, MB, GB or TB");
		return false;
	}
	return true;
}

static char *duck_data_dir = NULL;

static DuckDbCfg duck_dbs[DUCK_MAX_DBS];
static int duck_ndbs = 0;
static DuckPartitionCfg duck_partitions[DUCK_MAX_PARTITIONS];
static int duck_npartitions = 0;
static DuckBindingCfg duck_bindings[DUCK_MAX_BINDINGS];
static int duck_nbindings = 0;

static volatile sig_atomic_t duck_stop = 0;

extern int duck_replicator_run(const char *conninfo, const char *slot, const char *publication, const char *tables, const char *partitions, const char *bindings, const char *db_path, int group_rows, int wtdo, const char *enc_key, int delay_stream, uint64 memory_budget);

static char *duck_partition_spec(const char *db)
{
	StringInfoData s;
	int i;

	initStringInfo(&s);
	for (i = 0; i < duck_npartitions; i++)
	{
		if (strcmp(duck_partitions[i].db, db) != 0)
			continue;
		appendStringInfo(&s, "%s%s|%s|%s|%d|%s", s.len > 0 ? ";" : "", duck_partitions[i].name, duck_partitions[i].key, duck_partitions[i].file, duck_partitions[i].max_open_files, duck_partitions[i].writer);
	}
	return s.data;
}

static char *duck_binding_spec(const char *db)
{
	StringInfoData s;
	int i;

	initStringInfo(&s);
	for (i = 0; i < duck_nbindings; i++)
	{
		if (strcmp(duck_bindings[i].db, db) != 0 || (duck_bindings[i].write_partition[0] == '\0' && !duck_bindings[i].only))
			continue;
		appendStringInfo(&s, "%s%s|%s|%s|%d", s.len > 0 ? ";" : "", duck_bindings[i].table, duck_bindings[i].write_partition, duck_bindings[i].read_partition, duck_bindings[i].only ? 1 : 0);
	}
	return s.data;
}

/* Called often by the worker's main loop, and by the endpoint's threads while a commit waits. */
int duck_stop_requested(void)
{
	if (ConfigReloadPending && DUCK_ON_MAIN_THREAD())
	{
		ConfigReloadPending = false;
		ProcessConfigFile(PGC_SIGHUP);
		pg_atomic_write_u32(&duck_sync_now, (uint32) duck_sync_replicas);
	}
	return duck_stop;
}

static int duck_sync_replicas_now(void)
{
	return (int) pg_atomic_read_u32(&duck_sync_now);
}

static void duck_on_term(SIGNAL_ARGS)
{
	int save_errno = errno;

	duck_stop = 1;
	SetLatch(MyLatch);
	errno = save_errno;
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
	char *wtdo = NULL;
	char *only = NULL;
	char *slot = NULL;
	char *pub = NULL;
	bool on;
	char slug[NAMEDATALEN];
	char buf[NAMEDATALEN * 2 + 64];

	for (tok = strtok_r(line, " \t\r\n", &save); tok != NULL; tok = strtok_r(NULL, " \t\r\n", &save))
	{
		if (strncmp(tok, "db=", 3) == 0)
			name = tok + 3;
		else if (strncmp(tok, "tables=", 7) == 0)
			tables = tok + 7;
		else if (strncmp(tok, "listen=", 7) == 0)
			ereport(WARNING, (errmsg("duck: listen= in duck.databases_file is no longer used; the SQL endpoint listens on the socket <database file>.sock")));
		else if (strncmp(tok, "wtdo=", 5) == 0)
			wtdo = tok + 5;
		else if (strncmp(tok, "only=", 5) == 0)
			only = tok + 5;
		else if (strncmp(tok, "slot=", 5) == 0)
			slot = tok + 5;
		else if (strncmp(tok, "pub=", 4) == 0)
			pub = tok + 4;
		else
			return false;
	}
	if (name == NULL || *name == '\0' || strlen(name) >= NAMEDATALEN || tables == NULL || *tables == '\0')
		return false;
	if (parse_wtdo_option(wtdo, only, &on) != NULL)
		return false;
	strlcpy(d->name, name, sizeof d->name);
	d->tables = strdup(tables);
	d->only = on;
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

static bool keyword_is(const char *p, const char *kw)
{
	size_t n = strlen(kw);

	return strncmp(p, kw, n) == 0 && (p[n] == ' ' || p[n] == '\t');
}

static bool valid_ident(const char *s)
{
	const char *c;

	if (*s == '\0' || strlen(s) >= NAMEDATALEN)
		return false;
	for (c = s; *c != '\0'; c++)
		if (!(isalnum((unsigned char) *c) || *c == '_'))
			return false;
	return true;
}

static bool parse_partition_line(char *line)
{
	char *tok;
	char *save = NULL;
	char *db = NULL;
	char *name = NULL;
	char *key = NULL;
	char *file = NULL;
	char *max_open_files = NULL;
	char *writer = NULL;
	long n = 32;
	char *end = NULL;
	DuckPartitionCfg *p;
	int i;

	strtok_r(line, " \t\r\n", &save);
	for (tok = strtok_r(NULL, " \t\r\n", &save); tok != NULL; tok = strtok_r(NULL, " \t\r\n", &save))
	{
		if (strncmp(tok, "db=", 3) == 0)
			db = tok + 3;
		else if (strncmp(tok, "name=", 5) == 0)
			name = tok + 5;
		else if (strncmp(tok, "key=", 4) == 0)
			key = tok + 4;
		else if (strncmp(tok, "file=", 5) == 0)
			file = tok + 5;
		else if (strncmp(tok, "max-open-files=", 15) == 0)
			max_open_files = tok + 15;
		else if (strncmp(tok, "writer=", 7) == 0)
			writer = tok + 7;
		else
			return false;
	}
	if (db == NULL || name == NULL || key == NULL || file == NULL)
		return false;
	if (writer != NULL && strcmp(writer, "insert") != 0 && strcmp(writer, "appender") != 0)
		return false;
	if (max_open_files != NULL)
	{
		n = strtol(max_open_files, &end, 10);
		if (*max_open_files == '\0' || *end != '\0' || n < 1 || n > DUCK_MAX_OPEN_PARTITIONS)
			return false;
	}
	if (!valid_ident(db) || !valid_ident(name) || !valid_ident(key))
		return false;
	if (strlen(file) >= MAXPGPATH || strstr(file, "{key}") == NULL || file[0] == '/' || strstr(file, "..") != NULL)
		return false;
	for (i = 0; i < duck_npartitions; i++)
		if (strcmp(duck_partitions[i].name, name) == 0)
			return false;
	if (duck_npartitions >= DUCK_MAX_PARTITIONS)
	{
		ereport(WARNING, (errmsg("duck: more than %d partitions in duck.databases_file", DUCK_MAX_PARTITIONS)));
		return false;
	}
	p = &duck_partitions[duck_npartitions++];
	strlcpy(p->db, db, sizeof p->db);
	strlcpy(p->name, name, sizeof p->name);
	strlcpy(p->key, key, sizeof p->key);
	strlcpy(p->file, file, sizeof p->file);
	p->max_open_files = (int) n;
	strlcpy(p->writer, writer != NULL ? writer : "appender", sizeof p->writer);
	return true;
}

bool duck_partition_table(const char *db, const char *table)
{
	int i;

	for (i = 0; i < duck_nbindings; i++)
		if (duck_bindings[i].write_partition[0] != '\0' && strcmp(duck_bindings[i].db, db) == 0 && strcmp(duck_bindings[i].table, table) == 0)
			return true;
	return false;
}

static const DuckPartitionCfg *find_partition(const char *db, const char *name);

const char *duck_partition_key(const char *db, const char *table)
{
	const DuckPartitionCfg *p;
	int i;

	for (i = 0; i < duck_nbindings; i++)
		if (duck_bindings[i].write_partition[0] != '\0' && strcmp(duck_bindings[i].db, db) == 0 && strcmp(duck_bindings[i].table, table) == 0)
		{
			p = find_partition(db, duck_bindings[i].write_partition);
			return p != NULL ? p->key : NULL;
		}
	return NULL;
}

bool duck_table_only(const char *db, const char *table)
{
	int i;

	for (i = 0; i < duck_nbindings; i++)
		if (duck_bindings[i].only && strcmp(duck_bindings[i].db, db) == 0 && strcmp(duck_bindings[i].table, table) == 0)
			return true;
	return false;
}

static bool parse_write_pipeline(const char *write, DuckBindingCfg *b)
{
	const char *part;
	const char *suffix;
	size_t len;

	if (strcmp(write, "appender") == 0)
		return true;
	if (strncmp(write, "partition:", 10) != 0)
		return false;
	part = write + 10;
	suffix = strstr(part, ">appender");
	if (suffix == NULL || suffix[9] != '\0')
		return false;
	len = (size_t) (suffix - part);
	if (len == 0 || len >= NAMEDATALEN)
		return false;
	memcpy(b->write_partition, part, len);
	b->write_partition[len] = '\0';
	return valid_ident(b->write_partition);
}

static const char *parse_binding_line(char *line)
{
	char *tok;
	char *save = NULL;
	char *db = NULL;
	char *name = NULL;
	char *write = NULL;
	char *read = NULL;
	char *wtdo = NULL;
	char *only = NULL;
	const char *why;
	bool on;
	DuckBindingCfg *b;

	strtok_r(line, " \t\r\n", &save);
	for (tok = strtok_r(NULL, " \t\r\n", &save); tok != NULL; tok = strtok_r(NULL, " \t\r\n", &save))
	{
		if (strncmp(tok, "db=", 3) == 0)
			db = tok + 3;
		else if (strncmp(tok, "name=", 5) == 0)
			name = tok + 5;
		else if (strncmp(tok, "write=", 6) == 0)
			write = tok + 6;
		else if (strncmp(tok, "read=", 5) == 0)
			read = tok + 5;
		else if (strncmp(tok, "wtdo=", 5) == 0)
			wtdo = tok + 5;
		else if (strncmp(tok, "only=", 5) == 0)
			only = tok + 5;
		else
			return "unknown option";
	}
	if (db == NULL || name == NULL)
		return "db= and name= are required";
	if (write == NULL && wtdo == NULL && only == NULL)
		return "write= or wtdo= is required";
	why = parse_wtdo_option(wtdo, only, &on);
	if (why != NULL)
		return why;
	if (!valid_ident(db) || !valid_ident(name))
		return "db= and name= must be plain identifiers";
	if (duck_nbindings >= DUCK_MAX_BINDINGS)
		return "too many table lines";
	b = &duck_bindings[duck_nbindings];
	memset(b, 0, sizeof *b);
	strlcpy(b->db, db, sizeof b->db);
	strlcpy(b->table, name, sizeof b->table);
	b->only = on;
	if (write != NULL && !parse_write_pipeline(write, b))
		return "write= must be appender or partition:<name>>appender";
	if (read != NULL && strcmp(read, "default") != 0)
	{
		if (strncmp(read, "partition:", 10) != 0 || !valid_ident(read + 10))
			return "read= must be default or partition:<name>";
		strlcpy(b->read_partition, read + 10, sizeof b->read_partition);
	}
	duck_nbindings++;
	return NULL;
}

static bool table_listed(const char *tables, const char *name)
{
	char *copy = pstrdup(tables);
	char *save = NULL;
	char *item;
	bool found = false;

	for (item = strtok_r(copy, ",", &save); item != NULL && !found; item = strtok_r(NULL, ",", &save))
	{
		char *colon = strchr(item, ':');

		if (colon != NULL)
			*colon = '\0';
		found = strcmp(item, name) == 0;
	}
	pfree(copy);
	return found;
}

static const DuckPartitionCfg *find_partition(const char *db, const char *name)
{
	int i;

	for (i = 0; i < duck_npartitions; i++)
		if (strcmp(duck_partitions[i].db, db) == 0 && strcmp(duck_partitions[i].name, name) == 0)
			return &duck_partitions[i];
	return NULL;
}

static const char *binding_invalid(const DuckBindingCfg *b, int kept)
{
	const DuckDbCfg *d = duck_db_config(b->db);
	int j;

	if (d == NULL)
		return "the db is not in duck.databases_file";
	if (!table_listed(d->tables, b->table))
		return "the table is not in tables= of its db";
	for (j = 0; j < kept; j++)
		if (strcmp(duck_bindings[j].db, b->db) == 0 && strcmp(duck_bindings[j].table, b->table) == 0)
			return "the table already has a table line";
	if (b->write_partition[0] != '\0')
	{
		if (find_partition(b->db, b->write_partition) == NULL)
			return "the write partition does not exist";
		if (strcmp(b->read_partition, b->write_partition) != 0)
			return "the read partition must match the write partition";
		return NULL;
	}
	if (b->read_partition[0] != '\0')
		return "read=partition requires write=partition";
	return NULL;
}

static void validate_partitioning(void)
{
	int i;
	int n;

	for (i = 0, n = 0; i < duck_npartitions; i++)
	{
		if (duck_db_config(duck_partitions[i].db) != NULL)
			duck_partitions[n++] = duck_partitions[i];
		else
			ereport(WARNING, (errmsg("duck: partition %s references db %s which is not in duck.databases_file; skipping", duck_partitions[i].name, duck_partitions[i].db)));
	}
	duck_npartitions = n;
	for (i = 0, n = 0; i < duck_nbindings; i++)
	{
		const char *why = binding_invalid(&duck_bindings[i], n);

		if (why == NULL)
			duck_bindings[n++] = duck_bindings[i];
		else
			ereport(WARNING, (errmsg("duck: table %s of db %s has an invalid configuration (%s); skipping", duck_bindings[i].table, duck_bindings[i].db, why)));
	}
	duck_nbindings = n;
	if (duck_npartitions > 0 || duck_nbindings > 0)
		ereport(LOG, (errmsg("duck: %d partitions, %d table bindings", duck_npartitions, duck_nbindings)));
	for (i = 0; i < duck_nbindings; i++)
		if (duck_bindings[i].only)
			ereport(LOG, (errmsg("duck: table %s of db %s is wtdo (wtdo=on)", duck_bindings[i].table, duck_bindings[i].db)));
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
		ereport(WARNING, (errmsg("duck: duck.databases_file requires duck.data_dir and duck.conninfo")));
		return;
	}
	f = fopen(duck_databases_file, "r");
	if (f == NULL)
	{
		ereport(WARNING, (errmsg("duck: cannot open duck.databases_file")));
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
		if (keyword_is(p, "partition"))
		{
			if (!parse_partition_line(p))
				ereport(WARNING, (errmsg("duck: line %d of duck.databases_file (partition) is invalid; skipping", lineno)));
			continue;
		}
		if (keyword_is(p, "table"))
		{
			const char *why = parse_binding_line(p);

			if (why != NULL)
				ereport(WARNING, (errmsg("duck: line %d of duck.databases_file (table) is invalid: %s; skipping", lineno, why)));
			continue;
		}
		if (duck_ndbs >= DUCK_MAX_DBS)
		{
			ereport(WARNING, (errmsg("duck: more than %d databases in duck.databases_file", DUCK_MAX_DBS)));
			break;
		}
		if (!parse_db_line(p, &duck_dbs[duck_ndbs]))
		{
			ereport(WARNING, (errmsg("duck: line %d of duck.databases_file is invalid; skipping", lineno)));
			continue;
		}
		duck_ndbs++;
	}
	fclose(f);
	validate_partitioning();
}

static bool duck_conninfo_in_scope(const char *conninfo)
{
	PQconninfoOption *opts;
	PQconninfoOption *o;
	bool match = false;

	if (duck_database == NULL || *duck_database == '\0')
		return true;
	opts = PQconninfoParse(conninfo, NULL);
	if (opts == NULL)
		return false;
	for (o = opts; o->keyword != NULL; o++)
		if (strcmp(o->keyword, "dbname") == 0 && o->val != NULL && strcmp(o->val, duck_database) == 0)
			match = true;
	PQconninfoFree(opts);
	return match;
}

static bool key_exec(PGconn *conn, const char *sql)
{
	PGresult *res = PQexec(conn, sql);
	bool ok = res != NULL && PQresultStatus(res) == PGRES_COMMAND_OK;

	if (!ok)
		ereport(LOG, (errmsg("duck: encryption key setup failed: %s", PQerrorMessage(conn))));
	PQclear(res);
	return ok;
}

static bool key_valid(const char *k)
{
	int i;

	for (i = 0; k[i] != '\0'; i++)
		if (!isxdigit((unsigned char) k[i]))
			return false;
	return i == 64;
}

static void key_clear_result(PGresult *res)
{
	int r;
	int f;

	if (res == NULL)
		return;
	for (r = 0; r < PQntuples(res); r++)
		for (f = 0; f < PQnfields(res); f++)
			explicit_bzero(PQgetvalue(res, r, f), PQgetlength(res, r, f));
	PQclear(res);
}

static const char *const key_quiet_settings[] = {
	"SET search_path = pg_catalog",
	"SET log_statement = 'none'",
	"SET log_min_duration_statement = -1",
	"SET log_min_duration_sample = -1",
	"SET log_duration = off",
	"SET log_transaction_sample_rate = 0",
	"SET log_parameter_max_length = 0",
	"SET log_parameter_max_length_on_error = 0",
	"SET log_min_error_statement = 'panic'",
	"SET debug_print_parse = off",
	"SET debug_print_rewritten = off",
	"SET debug_print_plan = off",
	NULL
};

static const char key_owner_check[] =
	"SELECT 1 FROM pg_namespace n JOIN pg_class c ON c.relnamespace = n.oid "
	"WHERE n.nspname = 'duck' AND c.relname = 'encryption_key' "
	"AND n.nspowner = (SELECT oid FROM pg_roles WHERE rolname = current_user) "
	"AND c.relowner = n.nspowner AND c.relkind = 'r' "
	"AND NOT c.relhastriggers AND NOT c.relhasrules AND NOT c.relrowsecurity";

static char *duck_load_key(const char *conninfo, bool *unreachable, bool quiet)
{
	const char *keys[] = {"dbname", "application_name", NULL};
	const char *vals[] = {conninfo, "duck_replicator", NULL};
	static const char hexd[] = "0123456789abcdef";
	static const char insert_head[] = "INSERT INTO duck.encryption_key(k) SELECT '";
	static const char insert_tail[] = "' WHERE NOT EXISTS (SELECT 1 FROM duck.encryption_key)";
	unsigned char raw[32];
	char insert_sql[sizeof insert_head + 64 + sizeof insert_tail];
	PGconn *conn;
	PGresult *res;
	char *key = NULL;
	bool ready;
	int i;

	*unreachable = false;
	conn = PQconnectdbParams(keys, vals, 1);
	if (conn == NULL || PQstatus(conn) != CONNECTION_OK)
	{
		*unreachable = true;
		if (!quiet)
			ereport(LOG, (errmsg("duck: cannot connect to read the encryption key, retrying: %s", conn != NULL ? PQerrorMessage(conn) : "out of memory")));
		PQfinish(conn);
		return NULL;
	}

	ready = true;
	for (i = 0; ready && key_quiet_settings[i] != NULL; i++)
		ready = key_exec(conn, key_quiet_settings[i]);
	ready = ready &&
		key_exec(conn, "BEGIN") &&
		key_exec(conn, "CREATE SCHEMA IF NOT EXISTS duck") &&
		key_exec(conn, "CREATE TABLE IF NOT EXISTS duck.encryption_key(k text NOT NULL)") &&
		key_exec(conn, "REVOKE ALL ON duck.encryption_key FROM PUBLIC") &&
		key_exec(conn, "LOCK TABLE duck.encryption_key IN EXCLUSIVE MODE");
	if (!ready)
	{
		PQfinish(conn);
		return NULL;
	}

	res = PQexec(conn, key_owner_check);
	if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		ereport(LOG, (errmsg("duck: cannot check the owner of duck.encryption_key: %s", PQerrorMessage(conn))));
		PQclear(res);
		PQfinish(conn);
		return NULL;
	}
	if (PQntuples(res) != 1)
	{
		ereport(LOG, (errmsg("duck: schema duck or table duck.encryption_key is not owned by the replicator role, is not a plain table, or has triggers, rules or row security; refusing to store or read the encryption key")));
		PQclear(res);
		PQfinish(conn);
		return NULL;
	}
	PQclear(res);

	if (!pg_strong_random(raw, sizeof raw))
	{
		ereport(LOG, (errmsg("duck: cannot generate an encryption key")));
		PQfinish(conn);
		return NULL;
	}
	memcpy(insert_sql, insert_head, sizeof insert_head - 1);
	for (i = 0; i < 32; i++)
	{
		insert_sql[sizeof insert_head - 1 + i * 2] = hexd[raw[i] >> 4];
		insert_sql[sizeof insert_head - 1 + i * 2 + 1] = hexd[raw[i] & 15];
	}
	memcpy(insert_sql + sizeof insert_head - 1 + 64, insert_tail, sizeof insert_tail);
	explicit_bzero(raw, sizeof raw);

	res = PQexec(conn, insert_sql);
	explicit_bzero(insert_sql, sizeof insert_sql);
	if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
	{
		ereport(LOG, (errmsg("duck: cannot store the encryption key (SQLSTATE %s)", res != NULL && PQresultErrorField(res, PG_DIAG_SQLSTATE) != NULL ? PQresultErrorField(res, PG_DIAG_SQLSTATE) : "unknown")));
		PQclear(res);
		PQfinish(conn);
		return NULL;
	}
	PQclear(res);

	res = PQexec(conn, "SELECT k FROM duck.encryption_key");
	if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK)
		ereport(LOG, (errmsg("duck: cannot read the encryption key: %s", PQerrorMessage(conn))));
	else if (PQntuples(res) != 1)
		ereport(LOG, (errmsg("duck: duck.encryption_key must hold exactly one row, found %d", PQntuples(res))));
	else if (!key_valid(PQgetvalue(res, 0, 0)))
		ereport(LOG, (errmsg("duck: the key in duck.encryption_key is not 64 hex characters")));
	else if (key_exec(conn, "COMMIT"))
		key = pstrdup(PQgetvalue(res, 0, 0));
	key_clear_result(res);
	PQfinish(conn);
	return key;
}

static bool duck_log = false;
static int duck_log_keep_size = 51200;
static int duck_write_lock_timeout = 60000;
static int duck_sync_timeout = 0;
static char *duck_primary_conninfo = NULL;
static char *duck_log_source_conninfo = NULL;
static char *duck_upstream = NULL;
static int duck_max_replicas = 32;

extern void duck_repl_configure(int log, uint64 keep_mb, int lock_timeout_ms, int sync_replicas, int sync_timeout_ms, int standby, const char *primary_conninfo, const char *log_source_conninfo, int max_replicas);
extern void duck_repl_set_sync_source(int (*sync_replicas_now)(void), int (*should_stop)(void));

/* On a hot standby the key table is read only: read the key, never create it. */
static char *duck_load_key_readonly(const char *conninfo, bool *unreachable, bool quiet)
{
	const char *keys[] = {"dbname", "application_name", NULL};
	const char *vals[] = {conninfo, "duck_replicator", NULL};
	PGconn *conn;
	PGresult *res;
	char *key = NULL;
	int i;

	*unreachable = false;
	conn = PQconnectdbParams(keys, vals, 1);
	if (conn == NULL || PQstatus(conn) != CONNECTION_OK)
	{
		*unreachable = true;
		if (!quiet)
			ereport(LOG, (errmsg("duck: cannot connect to read the encryption key, retrying: %s", conn != NULL ? PQerrorMessage(conn) : "out of memory")));
		PQfinish(conn);
		return NULL;
	}
	for (i = 0; key_quiet_settings[i] != NULL; i++)
		(void) key_exec(conn, key_quiet_settings[i]);
	res = PQexec(conn, "SELECT k FROM duck.encryption_key");
	if (res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 && key_valid(PQgetvalue(res, 0, 0)))
		key = pstrdup(PQgetvalue(res, 0, 0));
	else
	{
		/* The primary has not created the key yet, or it has not reached this standby. */
		*unreachable = true;
		if (!quiet)
			ereport(LOG, (errmsg("duck: the encryption key is not on this standby yet, retrying")));
	}
	key_clear_result(res);
	PQfinish(conn);
	return key;
}

static const char *const repl_function_sql[] = {
	"CREATE OR REPLACE FUNCTION duck.log_read(bigint, integer, integer, bigint, bigint, bigint, text) RETURNS bytea LANGUAGE C STRICT VOLATILE AS 'duck', 'duck_log_read'",
	"CREATE OR REPLACE FUNCTION duck.snapshot_begin() RETURNS text LANGUAGE C STRICT VOLATILE AS 'duck', 'duck_snapshot_begin'",
	"CREATE OR REPLACE FUNCTION duck.snapshot_read(text, integer, bigint, integer) RETURNS bytea LANGUAGE C STRICT VOLATILE AS 'duck', 'duck_snapshot_read'",
	"CREATE OR REPLACE FUNCTION duck.snapshot_end(text) RETURNS void LANGUAGE C STRICT VOLATILE AS 'duck', 'duck_snapshot_end'",
	"CREATE OR REPLACE FUNCTION duck.replication_status() RETURNS json LANGUAGE C STRICT VOLATILE AS 'duck', 'duck_replication_status'",
	"CREATE OR REPLACE FUNCTION duck.last_commit_seq() RETURNS bigint LANGUAGE C STRICT VOLATILE AS 'duck', 'duck_last_commit_seq'",
	"CREATE OR REPLACE FUNCTION duck.wait_seq(bigint, integer DEFAULT 5000) RETURNS boolean LANGUAGE C STRICT VOLATILE AS 'duck', 'duck_wait_seq'",
	"REVOKE ALL ON FUNCTION duck.log_read(bigint, integer, integer, bigint, bigint, bigint, text), duck.snapshot_begin(), duck.snapshot_read(text, integer, bigint, integer), duck.snapshot_end(text) FROM PUBLIC",
	NULL
};

/* Creates the SQL functions replicas call on the primary (duck.log = on). */
static void duck_create_repl_functions(const char *conninfo)
{
	const char *keys[] = {"dbname", "application_name", NULL};
	const char *vals[] = {conninfo, "duck_replicator", NULL};
	PGconn *conn = PQconnectdbParams(keys, vals, 1);
	int i;

	if (conn == NULL || PQstatus(conn) != CONNECTION_OK)
	{
		ereport(LOG, (errmsg("duck: cannot connect to create the replication functions: %s", conn != NULL ? PQerrorMessage(conn) : "out of memory")));
		PQfinish(conn);
		return;
	}
	for (i = 0; repl_function_sql[i] != NULL; i++)
	{
		PGresult *res = PQexec(conn, repl_function_sql[i]);

		if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
			ereport(LOG, (errmsg("duck: cannot create the replication functions: %s", PQerrorMessage(conn))));
		PQclear(res);
	}
	PQfinish(conn);
}

extern void duck_repl_set_recovery_check(int (*f)(void));

/* Called by the replica's apply loop: 0 once this server has been promoted. */
static int duck_in_recovery(void)
{
	return RecoveryInProgress() ? 1 : 0;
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
	char *enc_key;
	bool unreachable;
	int tries;
	int rc;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	BackgroundWorkerUnblockSignals();
	pqsignal(SIGTERM, duck_on_term);
#ifdef WIN32
	duck_main_thread = GetCurrentThreadId();
#else
	duck_main_thread = pthread_self();
#endif
	pg_atomic_init_u32(&duck_sync_now, (uint32) duck_sync_replicas);


	if (RecoveryInProgress() && (duck_primary_conninfo == NULL || *duck_primary_conninfo == '\0'))
	{
		/* A standby without duck.primary_conninfo keeps no copy; wait to be promoted. */
		ereport(LOG, (errmsg("duck: hot standby without duck.primary_conninfo; the DuckDB file is not replicated here, waiting for promotion")));
		while (RecoveryInProgress())
		{
			(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000L, PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
			if (duck_stop)
				proc_exit(0);
		}
	}

	for (tries = 0;; tries++)
	{
		enc_key = RecoveryInProgress() ? duck_load_key_readonly(conninfo, &unreachable, tries % 100 != 0) : duck_load_key(conninfo, &unreachable, tries % 100 != 0);
		if (enc_key != NULL || !unreachable)
			break;
		if (duck_stop)
			proc_exit(0);
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 100L, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		if (duck_stop)
			proc_exit(0);
	}
	if (enc_key == NULL)
	{
		ereport(LOG, (errmsg("duck: no encryption key for the DuckDB files; replicator not started")));
		proc_exit(1);
	}

	uint64 budget = 0;

	elog(LOG, "duck: replicator starting");

	if (!duck_memory_bytes(duck_memory_limit, &budget))
		elog(ERROR, "duck: cannot determine the memory budget from duck.memory_limit");
	if (duck_ndbs > 1)
		budget /= (uint64) duck_ndbs;
	if (duck_log && !RecoveryInProgress())
		duck_create_repl_functions(conninfo);
	duck_repl_set_recovery_check(duck_in_recovery);
	duck_repl_set_sync_source(duck_sync_replicas_now, duck_stop_requested);
	duck_repl_configure(duck_log ? 1 : 0, (uint64) duck_log_keep_size, duck_write_lock_timeout, duck_sync_replicas, duck_sync_timeout, RecoveryInProgress() ? 1 : 0, duck_primary_conninfo, (duck_upstream && duck_upstream[0]) ? duck_upstream : duck_log_source_conninfo, duck_max_replicas);
	rc = duck_replicator_run(conninfo, slot, publication, tables, duck_partition_spec(d != NULL ? d->name : ""), duck_binding_spec(d != NULL ? d->name : ""), db_file, duck_group_rows, (d != NULL ? d->only : (duck_wtdo_on() && duck_conninfo_in_scope(conninfo))) ? 1 : 0, enc_key, tries > 0 ? 1 : 0, budget);
	elog(LOG, "duck: replicator stopped, code %d", rc);
	proc_exit(rc == 0 ? 0 : 1);
}

static void duck_register_worker(Datum arg, const char *label)
{
	BackgroundWorker w;

	memset(&w, 0, sizeof w);
	snprintf(w.bgw_name, BGW_MAXLEN, "duck replicator %s", label);
	snprintf(w.bgw_type, BGW_MAXLEN, "duck replicator");
	w.bgw_flags = BGWORKER_SHMEM_ACCESS;
	/* With the duck log on, the worker also runs on a hot standby, where it replays the log. */
	w.bgw_start_time = duck_log ? BgWorkerStart_ConsistentState : BgWorkerStart_RecoveryFinished;
	w.bgw_restart_time = 5;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "duck");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "duck_worker_main");
	w.bgw_main_arg = arg;
	RegisterBackgroundWorker(&w);
}

void _PG_init(void)
{
	int i;

	DefineCustomStringVariable("duck.sql_listen", "Removed; ignored with a warning", NULL, &duck_removed_sql_listen, "", PGC_POSTMASTER, GUC_NO_SHOW_ALL, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.token_file", "Removed; ignored with a warning", NULL, &duck_removed_token_file, "", PGC_POSTMASTER, GUC_NO_SHOW_ALL, NULL, NULL, NULL);
	if (process_shared_preload_libraries_in_progress)
	{
		if (duck_removed_sql_listen != NULL && *duck_removed_sql_listen != '\0')
			ereport(WARNING, (errmsg("duck.sql_listen was removed and is ignored; the SQL endpoint listens on the Unix socket <database file>.sock")));
		if (duck_removed_token_file != NULL && *duck_removed_token_file != '\0')
			ereport(WARNING, (errmsg("duck.token_file was removed and is ignored; the SQL endpoint no longer uses a token")));
	}
	DefineCustomStringVariable("duck.conninfo", "libpq connection string to the source database", NULL, &duck_conninfo, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.slot", "Replication slot name", NULL, &duck_slot, "duck_slot", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.publication", "Publication name", NULL, &duck_publication, "duck_pub", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.tables", "Tables and writers, as name:writer,... (writer: appender; sql when duck.wtdo = on)", NULL, &duck_tables, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.database_file", "Local DuckDB file (absolute path)", NULL, &duck_database_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.group_rows", "Maximum changes per DuckDB transaction while streaming", NULL, &duck_group_rows, 1000000, 1, INT_MAX, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.memory_limit", "DuckDB memory: N% of server memory (default 20%), or N with KB, MB, GB or TB; divided among the DuckDB files a worker opens", NULL, &duck_memory_limit, "20%", PGC_POSTMASTER, 0, check_memory_limit, NULL, NULL);
	DefineCustomStringVariable("duck.databases_file", "Configuration file for several databases, one per line: db=<name> tables=<table:writer,...> wtdo=on|off; table db=<name> name=<table> wtdo=on makes one table wtdo (only= is the older name of wtdo=)", NULL, &duck_databases_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.data_dir", "Directory holding the DuckDB file of each database (duck.databases_file)", NULL, &duck_data_dir, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("duck.route_reads", "Read through DuckDB; fall back to Postgres only when DuckDB cannot handle the query", NULL, &duck_route_reads, true, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("duck.wtdo", "wtdo (write to DuckDB only): all writes go to DuckDB only and Postgres accepts no writes (applies to the database in duck.database, or to every database when duck.database is empty)", NULL, &duck_wtdo, false, PGC_SIGHUP, 0, NULL, NULL, show_wtdo);
	DefineCustomBoolVariable("duck.duckdb_only", "Deprecated older name of duck.wtdo; wtdo is on while either is on", NULL, &duck_deprecated_duckdb_only, false, PGC_SIGHUP, GUC_NO_SHOW_ALL, NULL, assign_deprecated_duckdb_only, NULL);
	DefineCustomStringVariable("duck.database", "Database that duck serves reads and duck.wtdo writes for; empty means every database", NULL, &duck_database, "", PGC_SIGHUP, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("duck.log", "Write every change made through the SQL endpoint to the duck log (<database file>.dlog), so read replicas can replay it", NULL, &duck_log, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.log_keep_size", "Size the duck log is kept at; a replica that falls further behind copies a new snapshot", NULL, &duck_log_keep_size, 51200, 64, INT_MAX, PGC_POSTMASTER, GUC_UNIT_MB, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.write_lock_timeout", "How long a logged write transaction waits for the one before it to finish", NULL, &duck_write_lock_timeout, 60000, 0, INT_MAX, PGC_POSTMASTER, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.sync_replicas", "Replicas that must have a commit in their own log before the commit is answered (0: answer at once); like synchronous_standby_names, a commit waits for them until they have it, or this is lowered and the configuration reloaded", NULL, &duck_sync_replicas, 0, 0, 64, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.sync_timeout", "How long a commit waits for duck.sync_replicas before it answers with a warning (0: until they have it, as Postgres does)", NULL, &duck_sync_timeout, 0, 0, INT_MAX, PGC_POSTMASTER, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.log_source_conninfo", "On a hot standby: libpq connection string to the node that serves the duck log (a relay); empty reads the log from the primary", NULL, &duck_log_source_conninfo, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.upstream", "On a hot standby: libpq connection strings of the nodes it reads its log from, separated by ';' (a relay, then the next one to use when it fails); overrides duck.log_source_conninfo", NULL, &duck_upstream, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.max_replicas", "Most replicas that can read from this server at the same time (its replica table size); a server reads them all in one table", NULL, &duck_max_replicas, 32, 1, 4096, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.primary_conninfo", "On a hot standby: libpq connection string to the primary, used to copy its duck log", NULL, &duck_primary_conninfo, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);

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
		ereport(WARNING, (errmsg("duck: duck.conninfo, duck.tables or duck.database_file is missing; replicator not registered")));
		return;
	}
	duck_register_worker(Int32GetDatum(-1), "");
}
