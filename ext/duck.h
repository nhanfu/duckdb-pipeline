#ifndef DUCK_H
#define DUCK_H

#include "postgres.h"

#define DUCK_MAX_DBS 16
#define DUCK_MAX_PARTITIONS 8
#define DUCK_MAX_BINDINGS 64
#define DUCK_MAX_OPEN_PARTITIONS 1024

typedef struct DuckDbCfg
{
	char name[NAMEDATALEN];
	char *tables;
	bool only;
	char *slot;
	char *publication;
	char *conninfo;
	char *db_file;
} DuckDbCfg;

typedef struct DuckPartitionCfg
{
	char db[NAMEDATALEN];
	char name[NAMEDATALEN];
	char key[NAMEDATALEN];
	char file[MAXPGPATH];
	int max_open_files;
	char writer[16];
} DuckPartitionCfg;

typedef struct DuckBindingCfg
{
	char db[NAMEDATALEN];
	char table[NAMEDATALEN];
	char write_partition[NAMEDATALEN];
	char read_partition[NAMEDATALEN];
	bool only;
} DuckBindingCfg;

extern bool duck_route_reads;
extern bool duck_wtdo;
extern char *duck_database;
extern char *duck_database_file;
extern char *duck_tables;

void duck_route_init(void);
bool duck_multi_db(void);
const DuckDbCfg *duck_db_config(const char *dbname);
bool duck_partition_table(const char *db, const char *table);
const char *duck_partition_key(const char *db, const char *table);
bool duck_table_only(const char *db, const char *table);
bool duck_wtdo_on(void);

#endif
