#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <duckdb.h>
#include <libpq-fe.h>
#include <poll.h>
#include <time.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/file.h>
#include <dirent.h>
