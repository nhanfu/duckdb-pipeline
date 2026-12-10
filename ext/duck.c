#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "lib/stringinfo.h"
#include "utils/guc.h"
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
static DuckPartitionCfg duck_partitions[DUCK_MAX_PARTITIONS];
static int duck_npartitions = 0;
static DuckBindingCfg duck_bindings[DUCK_MAX_BINDINGS];
static int duck_nbindings = 0;

static volatile sig_atomic_t duck_stop = 0;

extern int duck_replicator_run(const char *conninfo, const char *slot, const char *publication, const char *tables, const char *partitions, const char *bindings, const char *db_path, const char *sql_listen, const char *token, int group_rows, int duckdb_only);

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
	char *only = NULL;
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
		else if (strncmp(tok, "only=", 5) == 0)
			only = tok + 5;
		else
			return "unknown option";
	}
	if (db == NULL || name == NULL)
		return "db= and name= are required";
	if (write == NULL && only == NULL)
		return "write= or only= is required";
	if (only != NULL && strcmp(only, "on") != 0 && strcmp(only, "off") != 0)
		return "only= must be on or off";
	if (!valid_ident(db) || !valid_ident(name))
		return "db= and name= must be plain identifiers";
	if (duck_nbindings >= DUCK_MAX_BINDINGS)
		return "too many table lines";
	b = &duck_bindings[duck_nbindings];
	memset(b, 0, sizeof *b);
	strlcpy(b->db, db, sizeof b->db);
	strlcpy(b->table, name, sizeof b->table);
	b->only = only != NULL && strcmp(only, "on") == 0;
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
			ereport(LOG, (errmsg("duck: table %s of db %s is DuckDB-only (only=on)", duck_bindings[i].table, duck_bindings[i].db)));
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
			elog(LOG, "duck: cannot read duck.token_file; SQL endpoint disabled");
			listen = NULL;
		}
	}

	elog(LOG, "duck: replicator starting");
	rc = duck_replicator_run(conninfo, slot, publication, tables, duck_partition_spec(d != NULL ? d->name : ""), duck_binding_spec(d != NULL ? d->name : ""), db_file, listen, token, duck_group_rows, (d != NULL ? d->only : (duck_duckdb_only && duck_conninfo_in_scope(conninfo))) ? 1 : 0);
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

	DefineCustomStringVariable("duck.conninfo", "libpq connection string to the source database", NULL, &duck_conninfo, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.slot", "Replication slot name", NULL, &duck_slot, "duck_slot", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.publication", "Publication name", NULL, &duck_publication, "duck_pub", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.tables", "Tables and writers, as name:writer,... (writer: appender; sql when duck.duckdb_only = on)", NULL, &duck_tables, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.database_file", "Local DuckDB file (absolute path)", NULL, &duck_database_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.sql_listen", "host:port of the SQL endpoint; empty disables it", NULL, &duck_sql_listen, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.token_file", "File containing the SQL endpoint token", NULL, &duck_token_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duck.group_rows", "Maximum changes per DuckDB transaction while streaming", NULL, &duck_group_rows, 1000000, 1, INT_MAX, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.databases_file", "Configuration file for several databases, one per line: db=<name> tables=<table:writer,...> only=on|off listen=host:port; table db=<name> name=<table> only=on makes one table DuckDB-only", NULL, &duck_databases_file, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.data_dir", "Directory holding the DuckDB file of each database (duck.databases_file)", NULL, &duck_data_dir, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("duck.route_reads", "Read through DuckDB; fall back to Postgres only when DuckDB cannot handle the query", NULL, &duck_route_reads, true, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("duck.duckdb_only", "All writes go to DuckDB only and Postgres accepts no writes (applies to the database in duck.database, or to every database when duck.database is empty)", NULL, &duck_duckdb_only, false, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duck.database", "Database that duck serves reads and duck.duckdb_only writes for; empty means every database", NULL, &duck_database, "", PGC_SIGHUP, 0, NULL, NULL, NULL);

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
