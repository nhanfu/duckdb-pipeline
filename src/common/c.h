#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <sddl.h>
#include <duckdb.h>
#include <libpq-fe.h>
#include <time.h>
#include <pthread.h>
#ifdef _MSC_VER
typedef int sigset_t;
#define SIG_BLOCK 0
#define SIG_SETMASK 2
static inline int sigfillset(sigset_t *set)
{
	(void) set;
	return 0;
}
static inline int pthread_sigmask(int how, const sigset_t *set, sigset_t *old)
{
	(void) how;
	(void) set;
	(void) old;
	return 0;
}
#endif
#include <sys/stat.h>
#include <io.h>
#include <process.h>
#include <direct.h>
#include <fcntl.h>
#include <dirent.h>
#else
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
#include <stdlib.h>
#endif
