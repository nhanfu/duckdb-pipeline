#ifndef DUCK_H
#define DUCK_H

#include "postgres.h"

#define DUCK_MAX_DBS 16

typedef struct DuckDbCfg
{
	char name[NAMEDATALEN];
	char *tables;
	bool only;
	char *listen;
	char *slot;
	char *publication;
	char *conninfo;
	char *db_file;
} DuckDbCfg;

extern char *duck_sql_listen;
extern char *duck_token_file;
extern bool duck_route_reads;
extern bool duck_duckdb_only;
extern char *duck_database;
extern char *duck_tables;

char *duck_read_token(const char *path);
void duck_route_init(void);
bool duck_multi_db(void);
const DuckDbCfg *duck_db_config(const char *dbname);

#endif
