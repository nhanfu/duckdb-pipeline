#ifndef DUCK_H
#define DUCK_H

#include "postgres.h"

extern char *duck_sql_listen;
extern char *duck_token_file;
extern bool duck_route_reads;
extern bool duck_duckdb_only;

char *duck_read_token(const char *path);
void duck_route_init(void);

#endif
